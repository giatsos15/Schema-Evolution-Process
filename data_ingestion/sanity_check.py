import logging
import random
import pandas as pd

from sqlalchemy import text

from reverse_decode_utils import (
    get_decoded_mapping,
    get_target_db_engine,
    fetch_target_df,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def check_purchase_requisition_roundtrip(
    sample_size=20,
    debug_encoded_id=None,
    write_missing_file=True
):
    """
    Validate that encoded IDs in ct_purchase_requisition (via parquet)
    correctly decode back to PR_ID values in dbo.PURCHASE_REQUISITION.

    Also:
      • If debug_encoded_id is provided, show mapping & join behavior for that ID.
      • Print ALL decoded PR IDs from parquet that do NOT exist in SQL.
      • Print ALL PR_IDs in SQL that do NOT have a mapping in parquet.
    """

    logging.info("🚀 STARTING PURCHASE REQUISITION ID ROUNDTRIP CHECK")
    logging.info("=" * 80)

    # -------------------------------------------------------------------------
    # STEP 1: Load decoded mapping from ct_purchase_requisition parquet
    # -------------------------------------------------------------------------
    logging.info("📦 STEP 1: Loading decoded mapping from ct_purchase_requisition parquet...")
    pr_mapping = get_decoded_mapping('purchase_requisition')
    logging.info(f"📊 PR mapping shape: {pr_mapping.shape}")
    logging.info(f"📊 PR mapping columns: {list(pr_mapping.columns)}")

    # Expect at least: id (encoded), id_decoded (original PR_ID string)
    required_cols = {'id', 'id_decoded'}
    if not required_cols.issubset(pr_mapping.columns):
        logging.error(f"❌ Mapping is missing required columns {required_cols}. Aborting.")
        return

    # Normalize mapping keys
    pr_mapping['decoded_pr_id_str'] = pr_mapping['id_decoded'].astype(str).str.strip()
    pr_mapping['encoded_id'] = pr_mapping['id']  # rename for clarity

    # Optional debug for a specific encoded id
    debug_decoded_str = None
    if debug_encoded_id is not None:
        dbg_row = pr_mapping[pr_mapping['encoded_id'] == debug_encoded_id].copy()
        if dbg_row.empty:
            logging.info(f"🔍 DEBUG: No row in pr_mapping with encoded id = {debug_encoded_id}")
        else:
            logging.info(f"🔍 DEBUG: Mapping row for encoded id = {debug_encoded_id}:")
            logging.info("\n" + dbg_row.to_string(index=False))

            debug_decoded_str = dbg_row['decoded_pr_id_str'].iloc[0]
            logging.info(f"   -> decoded_pr_id_str candidate = '{debug_decoded_str}'")

    # -------------------------------------------------------------------------
    # STEP 2: Fetch PR_IDs from target PURCHASE_REQUISITION
    # -------------------------------------------------------------------------
    logging.info("🏛️ STEP 2: Fetching PR_IDs from dbo.PURCHASE_REQUISITION...")
    engine = get_target_db_engine()
    with engine.connect() as conn:
        df_target = fetch_target_df(conn, """
            SELECT PR_ID, PR_Description, Business_Process
            FROM dbo.PURCHASE_REQUISITION
        """)

    logging.info(f"📊 Target PR rows: {len(df_target)}")
    logging.info("Sample target PR_IDs:")
    logging.info("\n" + df_target[['PR_ID']].head(10).to_string(index=False))

    # Normalize PR_IDs for string join
    df_target['PR_ID_str'] = df_target['PR_ID'].astype(str).str.strip()

    # Debug: does the decoded value exist as PR_ID?
    if debug_decoded_str is not None:
        dbg_target = df_target[df_target['PR_ID_str'] == debug_decoded_str].copy()
        if dbg_target.empty:
            logging.info(
                f"🔍 DEBUG: No PR_ID in dbo.PURCHASE_REQUISITION equals "
                f"decoded_pr_id_str = '{debug_decoded_str}'"
            )
        else:
            logging.info(
                f"🔍 DEBUG: Matching PR_ID rows in target for decoded_pr_id_str = "
                f"'{debug_decoded_str}':"
            )
            logging.info("\n" + dbg_target.to_string(index=False))

    # -------------------------------------------------------------------------
    # STEP 3: Join decoded IDs with target PR_IDs (direction: SQL → parquet)
    # -------------------------------------------------------------------------
    logging.info("🤝 STEP 3: Joining decoded PR IDs with target PR_IDs...")
    df_join = pd.merge(
        df_target,
        pr_mapping[['encoded_id', 'decoded_pr_id_str']],
        left_on='PR_ID_str',
        right_on='decoded_pr_id_str',
        how='left'
    )

    total_target = len(df_join)
    matched = df_join['encoded_id'].notna().sum()
    unmatched = total_target - matched

    logging.info("📊 Join results:")
    logging.info(f"   Total PRs in dbo.PURCHASE_REQUISITION (SQL): {total_target}")
    logging.info(f"   Matched with decoded ct_purchase_requisition IDs: {matched}")
    logging.info(f"   Unmatched (SQL-side without mapping): {unmatched}")

    # Extra debug: show the join row for the debug_decoded_str (if any)
    if debug_decoded_str is not None:
        dbg_join = df_join[df_join['PR_ID_str'] == debug_decoded_str].copy()
        if dbg_join.empty:
            logging.info(
                f"🔍 DEBUG: No joined row in df_join for PR_ID_str = '{debug_decoded_str}'"
            )
        else:
            logging.info(
                f"🔍 DEBUG: Joined row(s) for PR_ID_str = '{debug_decoded_str}':"
            )
            logging.info("\n" + dbg_join.head(5).to_string(index=False))

    # -------------------------------------------------------------------------
    # STEP X₁: Decoded PR IDs from parquet that are NOT in SQL table
    # -------------------------------------------------------------------------
    logging.info("🔍 STEP X₁: Checking decoded PR IDs that do NOT exist in PURCHASE_REQUISITION (parquet ➜ SQL)...")

    decoded_set = set(pr_mapping['decoded_pr_id_str'].unique())
    target_set = set(df_target['PR_ID_str'].unique())

    missing_ids = decoded_set - target_set  # parquet-only decoded IDs

    logging.info(f"❗ Total decoded PR_IDs present in parquet but NOT found in SQL: {len(missing_ids)}")

    if missing_ids:
        missing_df = pr_mapping[pr_mapping['decoded_pr_id_str'].isin(missing_ids)].copy()
        logging.info("🔍 Sample of decoded IDs NOT in SQL (from parquet mapping):")
        logging.info("\n" + missing_df.head(20).to_string(index=False))

        if write_missing_file:
            out_file = "missing_pr_ids_from_parquet_not_in_sql.txt"
            with open(out_file, "w", encoding="utf-8") as f:
                for m in sorted(missing_ids):
                    f.write(f"{m}\n")
            logging.info(f"📄 Full list of missing decoded PR_IDs written to {out_file}")
    else:
        logging.info("🎉 All decoded PR_IDs from parquet exist in SQL table.")

    # -------------------------------------------------------------------------
    # STEP X₂: PR_IDs in SQL that do NOT have any mapping (SQL ➜ parquet)
    # -------------------------------------------------------------------------
    logging.info("🔍 STEP X₂: Checking PR_IDs in SQL that do NOT have a decoded mapping (SQL ➜ parquet)...")

    df_unmapped_sql = df_join[df_join['encoded_id'].isna()].copy()
    total_unmapped_sql = len(df_unmapped_sql)

    logging.info(f"❗ Total PR_IDs in SQL without any mapping: {total_unmapped_sql}")

    if total_unmapped_sql > 0:
        logging.info("🔍 Sample of SQL PR_IDs with NO mapping:")
        logging.info("\n" + df_unmapped_sql[['PR_ID']].head(20).to_string(index=False))

        if write_missing_file:
            out_sql_file = "unmapped_pr_ids_in_sql.txt"
            with open(out_sql_file, "w", encoding="utf-8") as f:
                for pr in df_unmapped_sql['PR_ID_str'].unique():
                    f.write(f"{pr}\n")
            logging.info(f"📄 Full list of SQL PR_IDs without mapping written to {out_sql_file}")
    else:
        logging.info("🎉 Every PR_ID in SQL has a corresponding decoded mapping entry.")

    # -------------------------------------------------------------------------
    # STEP 4: Show a random sample of matches (roundtrip demonstration)
    # -------------------------------------------------------------------------
    df_matched = df_join[df_join['encoded_id'].notna()].copy()

    if df_matched.empty:
        logging.warning(
            "⚠️ No matches found at all. Something is wrong with the decoding or join keys."
        )
        logging.info("✅ PURCHASE REQUISITION roundtrip check completed (with issues).")
        logging.info("=" * 80)
        return

    logging.info(
        "🔍 STEP 4: Random sample of roundtrip checks (encoded -> decoded -> PR_ID)..."
    )

    sample_n = min(sample_size, len(df_matched))
    sample_rows = df_matched.sample(sample_n, random_state=42)

    sample_view = sample_rows[[
        'encoded_id',        # from ct_purchase_requisition.id (encoded)
        'decoded_pr_id_str', # decoded value from parquet
        'PR_ID',             # actual PR_ID in SQL
        'PR_Description',
        'Business_Process'
    ]]

    logging.info("\nRoundtrip sample (encoded_id → decoded_pr_id_str ↔ PR_ID):")
    logging.info("\n" + sample_view.to_string(index=False))

    logging.info("✅ PURCHASE REQUISITION roundtrip check completed.")
    logging.info("=" * 80)


if __name__ == "__main__":
    # Change this if you want to inspect a specific encoded id,
    # or set to None to disable the focused debug.
    DEBUG_ENCODED_ID = 927482709

    check_purchase_requisition_roundtrip(
        sample_size=20,
        debug_encoded_id=DEBUG_ENCODED_ID,
        write_missing_file=True
    )
