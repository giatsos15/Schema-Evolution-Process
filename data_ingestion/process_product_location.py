import pandas as pd
import os
import logging
from datetime import datetime
import time
import io
from sqlalchemy import text
from io import BytesIO
import numpy as np
from collections import defaultdict

from utils import *

# Constants
BLOB_PREFIX = 'product_location'
TABLE_NAME = 'ct_product_location'
container_name = "productlocation"
SCHEMA = "control_tower"  

def fast_bulk_upsert(new_rows, updated_rows_df, current_user, engine, chunk_size=50000):
    """
    Bulk insert and update PostgreSQL tables using chunked COPY to avoid connection issues.
    """
    with engine.begin() as conn:
        conn.execute(text(f"""
            DROP TABLE IF EXISTS temp_new_rows;
            CREATE TEMP TABLE temp_new_rows (
                id BIGINT,
                product_id BIGINT,
                location_id BIGINT,
                safety_stock FLOAT,
                holding_cost FLOAT,
                location_processing_time INT,
                unit_of_measure TEXT,
                created_on TIMESTAMP,
                modified_on TIMESTAMP,
                created_by TEXT,
                modified_by TEXT
            );
            DROP TABLE IF EXISTS temp_updated_rows;
            CREATE TEMP TABLE temp_updated_rows (
                id BIGINT,
                product_id BIGINT,
                location_id BIGINT,
                safety_stock FLOAT,
                holding_cost FLOAT,
                location_processing_time INT,
                unit_of_measure TEXT,
                modified_on TIMESTAMP,
                modified_by TEXT
            );
        """))

    def copy_dataframe_in_chunks(df, table_name, columns, chunk_size=chunk_size):
        for start in range(0, len(df), chunk_size):
            chunk = df.iloc[start:start+chunk_size]
            output = safe_dataframe_to_csv(chunk[columns], sep='\t')
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                cursor.copy_from(io.StringIO(output), table_name, sep='\t', null='\\\\N')
                raw_conn.commit()
                cursor.close()
            finally:
                raw_conn.close()

    if not new_rows.empty:
        new_cols = ['id','product_id','location_id','safety_stock','holding_cost',
                    'location_processing_time','unit_of_measure','created_on','modified_on',
                    'created_by','modified_by']
        copy_dataframe_in_chunks(new_rows, 'temp_new_rows', new_cols)
        logging.info("COPY new rows completed")

    if not updated_rows_df.empty:
        updated_cols = ['id','product_id','location_id','safety_stock','holding_cost',
                        'location_processing_time','unit_of_measure','modified_on','modified_by']
        copy_dataframe_in_chunks(updated_rows_df, 'temp_updated_rows', updated_cols)
        logging.info("COPY updated rows completed")

    if not new_rows.empty:
        with engine.begin() as conn:
            conn.execute(text(f"""
                INSERT INTO {SCHEMA}.{TABLE_NAME}
                (id, product_id, location_id, safety_stock, holding_cost,
                 location_processing_time, unit_of_measure, created_on, modified_on,
                 created_by, modified_by)
                SELECT id, product_id, location_id, safety_stock, holding_cost,
                       location_processing_time, unit_of_measure, created_on, modified_on,
                       created_by, modified_by
                FROM temp_new_rows;
            """))
        logging.info("Bulk INSERT completed")

    if not updated_rows_df.empty:
        with engine.begin() as conn:
            result = conn.execute(text(f"""
                UPDATE {SCHEMA}.{TABLE_NAME} AS dst
                SET product_id = t.product_id,
                    location_id = t.location_id,
                    safety_stock = t.safety_stock,
                    holding_cost = t.holding_cost,
                    location_processing_time = t.location_processing_time,
                    unit_of_measure = t.unit_of_measure,
                    modified_on = t.modified_on,
                    modified_by = t.modified_by
                FROM temp_updated_rows t
                WHERE dst.id = t.id;
            """))
        logging.info(f"Bulk UPDATE completed")


def norm_plant_id(x):
    if pd.isna(x) or x is None:
        return ''
    s = str(x).strip()
    try:
        if '.' in s and float(s).is_integer():
            s = str(int(float(s)))
    except Exception:
        pass
    return pad4(s)

def process_product_location():
    logging.info("Starting CT_PRODUCT_LOCATION processing...")

    product_location_mapping = {
        'Product_Location_ID': 'id',
        'Product_ID': 'product_id',
        'Location_ID': 'location_id',
        'Safety_Stock': 'safety_stock'
    }

    start_time = time.time()
    
    engine = get_db_engine()
    blob_service_client = get_blob_service_client()
    
    with engine.connect() as conn:
        current_user = conn.execute(text("SELECT current_user")).scalar()
    logging.info(f"Current user: {current_user}")

    container_client = blob_service_client.get_container_client(container_name)

    # Collect all parquet blobs and group by day
    blobs_by_day = defaultdict(list)
    for blob in container_client.list_blobs():
        if blob.name.endswith(".parquet") and BLOB_PREFIX in blob.name:
            day = blob.last_modified.date()
            blobs_by_day[day].append(blob)

    if not blobs_by_day:
        raise FileNotFoundError("No parquet files found in the container.")

    latest_day = max(blobs_by_day.keys())
    latest_blobs = blobs_by_day[latest_day]

    logging.info(f"Found {len(latest_blobs)} parquet files for latest day: {latest_day}")

    # Read and combine all latest blobs
    all_dfs = []
    for blob in latest_blobs:
        logging.info(f"Reading blob: {blob.name}")
        blob_client = container_client.get_blob_client(blob.name)
        stream = BytesIO(blob_client.download_blob().readall())
        df_blob = pd.read_parquet(stream)
        existing_cols = [c for c in product_location_mapping.keys() if c in df_blob.columns]
        df_blob = df_blob[existing_cols].rename(
            columns={k: v for k, v in product_location_mapping.items() if k in existing_cols}
        )
        all_dfs.append(df_blob)

    df = pd.concat(all_dfs, ignore_index=True)
    logging.info(f"Total rows read from latest day parquet files: {len(df)}")

    # Normalize and encode IDs
    df['product_id'] = df['product_id'].fillna('').astype(str).str.strip()
    df['location_id'] = df['location_id'].fillna('').astype(str).str.strip()
    df = encode_decode_text_id(df, source_col='product_id', pad_len=3)
    df = encode_decode_text_id(df, source_col='location_id', pad_len=4)
    encoding_report(df)

    df['concat_str'] = df['encoded_product_id'].map(str) + df['encoded_location_id'].map(str)
    df['id'] = pd.to_numeric(df['concat_str'], errors='coerce').astype('int64')

    before = len(df)
    df = df[df['product_id'].notna() & df['location_id'].notna()].copy()
    after = len(df)
    if before - after > 0:
        logging.warning(f"Dropped {before - after} rows with missing encoded product_id/location_id")

    # Metadata
    now = datetime.now()
    df['created_on'] = now
    df['modified_on'] = now
    df['modified_by'] = current_user

    # Safety stock
    df['safety_stock'] = pd.to_numeric(df['safety_stock'], errors='coerce')
    df['safety_stock'] = df['safety_stock'].apply(lambda v: None if pd.isna(v) else v)

    # ---- Holding cost logic ----
    holding_cost_path = os.path.join(FORMS_FOLDER, 'Form_Holding_Cost.parquet')
    if os.path.exists(holding_cost_path):
        try:
            form_hc = pd.read_parquet(holding_cost_path)
            form_hc['Plant_ID'] = form_hc['Plant_ID'].apply(norm_plant_id)
            default_hc = 0.15
            default_row = form_hc[form_hc['Plant_ID'] == pad4('*')]
            if not default_row.empty:
                default_hc = float(default_row['Holding_Cost'].iloc[0])
            df['holding_cost'] = np.float64(default_hc)

            specific_hc = form_hc[form_hc['Plant_ID'] != pad4('*')]
            mapping = {pid: float(hc) for pid, hc in zip(specific_hc['Plant_ID'], specific_hc['Holding_Cost']) if pid}
            df['location_id_text_pad'] = df['location_id'].map(pad4)
            for pid, hc in mapping.items():
                mask = df['location_id_text_pad'] == pid
                if mask.any():
                    df.loc[mask, 'holding_cost'] = np.float64(hc)
            df['holding_cost'] = df['holding_cost'].astype('float64')
        except Exception as e:
            logging.error(f"Failed to load Holding Cost form: {e}")
            df['holding_cost'] = np.float64(0.15)
    else:
        logging.warning("Form_Holding_Cost not found - using default 0.15")
        df['holding_cost'] = np.float64(0.15)

    # ---- Location processing time logic ----
    processing_time_path = os.path.join(FORMS_FOLDER, 'Form_Location_Processing_Time.parquet')
    if os.path.exists(processing_time_path):
        try:
            form_pt = pd.read_parquet(processing_time_path)
            form_pt['Plant_ID'] = form_pt['Plant_ID'].apply(lambda x: pad4(str(x).strip()) if pd.notna(x) else '')
            default_pt, default_unit = 1, 'HOURS'
            default_row = form_pt[form_pt['Plant_ID'] == pad4('*')]
            if not default_row.empty:
                default_pt = int(default_row['Location_Processing_Time'].iloc[0])
                du = default_row['Unit_of_Measure'].iloc[0]
                default_unit = du if pd.notna(du) and str(du).strip() else 'HOURS'
            df['location_processing_time'] = default_pt
            df['unit_of_measure'] = default_unit

            specific_pt = form_pt[form_pt['Plant_ID'] != pad4('*')]
            proc_map = {pid: int(val) for pid, val in zip(specific_pt['Plant_ID'], specific_pt['Location_Processing_Time']) if pid}
            unit_map = {pid: val for pid, val in zip(specific_pt['Plant_ID'], specific_pt['Unit_of_Measure']) if pid}
            for pid, val in proc_map.items():
                mask = df['location_id_text_pad'] == pid
                if mask.any() and pd.notna(val):
                    df.loc[mask, 'location_processing_time'] = val
            for pid, val in unit_map.items():
                mask = df['location_id_text_pad'] == pid
                if mask.any() and pd.notna(val):
                    df.loc[mask, 'unit_of_measure'] = str(val).strip()
        except Exception as e:
            logging.error(f"Failed to load Processing Time form: {e}")
            df['location_processing_time'] = 1
            df['unit_of_measure'] = 'HOURS'
    else:
        logging.warning("Form_Location_Processing_Time not found - using defaults")
        df['location_processing_time'] = 1
        df['unit_of_measure'] = 'HOURS'

    # ---- Final upload ----
    final_columns = ['id','product_id','location_id','safety_stock','holding_cost',
                     'location_processing_time','unit_of_measure','created_on','modified_on','modified_by']
    df = df[final_columns]

    with engine.connect() as conn:
        existing_df = fetch_df(conn, f"SELECT id FROM {SCHEMA}.{TABLE_NAME}")
    existing_df['id'] = pd.to_numeric(existing_df['id'], errors='coerce').astype('Int64')

    new_rows = df[~df['id'].isin(existing_df['id'])].copy()
    new_rows['created_by'] = current_user

    updated_rows_df = df[df['id'].isin(existing_df['id'])].copy()
    updated_rows_df['created_by'] = current_user

    for col in ['safety_stock','holding_cost']:
        if col in new_rows.columns:
            new_rows[col] = pd.to_numeric(new_rows[col], errors='coerce')
        if col in updated_rows_df.columns:
            updated_rows_df[col] = pd.to_numeric(updated_rows_df[col], errors='coerce')

    fast_bulk_upsert(new_rows, updated_rows_df, current_user, engine)

    total_time = time.time() - start_time
    logging.info(f"Process completed in {total_time:.2f}s ({total_time/60:.2f} minutes)")

if __name__ == "__main__":
    process_product_location()
