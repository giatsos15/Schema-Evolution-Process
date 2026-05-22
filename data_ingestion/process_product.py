# process_product.py
import pandas as pd
import os
import logging
from datetime import datetime
import time
import io
from sqlalchemy import text
from io import BytesIO
import re

from utils import *

# Constants
BLOB_PREFIX = 'product'
TABLE_NAME = 'ct_product'
container_name = "product"

def normalize_code(code, target='string'):
    if pd.isna(code) or code is None:
        return None
    s = str(code).strip()
    if s == '':
        return None
    digits = re.sub(r'\D', '', s)
    if digits == '':
        return None
    if target == 'string':
        return digits.zfill(3)
    elif target == 'numeric':
        return str(int(digits))
    return s

def build_product_group_lookup(engine):
    logging.info("Building product group lookup from database...")
    with engine.connect() as conn:
        df_pg = fetch_df(conn, "SELECT id FROM control_tower.ct_product_group")

    def try_decode(id_val):
        try:
            iv = int(id_val)
        except Exception:
            return None
        # Try base
        try:
            s = base_encoder.decode(iv)
            s_digits = re.sub(r'\D', '', s)
            if s_digits:
                return s_digits.zfill(3)
        except Exception:
            pass
        # Try XOR
        try:
            s = xor_encoder.decode(iv)
            s_digits = re.sub(r'\D', '', s)
            if s_digits:
                return s_digits.zfill(3)
        except Exception:
            pass
        # Fallback: plain numeric code
        s_plain = str(iv)
        if s_plain.isdigit():
            return str(int(s_plain)).zfill(3)
        return None

    df_pg['code3'] = df_pg['id'].apply(try_decode)
    lookup = {c: int(i) for c, i in zip(df_pg['code3'], df_pg['id']) if c is not None}
    logging.info(f"Product group lookup built for {len(lookup)} codes")
    return lookup

def map_product_group_codes(df, engine):
    logging.info("Mapping product group codes to DB IDs...")
    lookup = build_product_group_lookup(engine)
    # Normalize original codes to 3-digit strings
    df['product_group_id_original'] = df['product_group_id'].apply(lambda x: normalize_code(x, 'string'))
    # Map to DB ids and enforce Int64 (nullable int)
    df['product_group_id'] = df['product_group_id_original'].map(lookup).astype('Int64')
    mapped_count = df['product_group_id'].notna().sum()
    unmapped_count = df['product_group_id'].isna().sum()
    logging.info(f"Product group mapping: {mapped_count} mapped, {unmapped_count} unmapped")
    if unmapped_count > 0:
        sample_unmapped = df[df['product_group_id'].isna()]['product_group_id_original'].dropna().unique()
        logging.warning(f"Sample unmapped product group codes: {list(sample_unmapped[:10])}")
    return df

def fast_bulk_upsert_product(new_rows, updated_rows_df, current_user, engine):
    with engine.begin() as conn:
        conn.execute(text(f"""
            DROP TABLE IF EXISTS temp_new_rows;
            CREATE TEMP TABLE temp_new_rows (
                id BIGINT,
                name TEXT,
                product_group_id BIGINT,
                criticality TEXT,
                product_type_id TEXT,
                product_type_name TEXT,
                product_subgroup_id TEXT,
                product_subgroup_name TEXT,
                active_status TEXT,
                created_on TIMESTAMP,
                modified_on TIMESTAMP,
                created_by TEXT,
                modified_by TEXT
            );

            DROP TABLE IF EXISTS temp_updated_rows;
            CREATE TEMP TABLE temp_updated_rows (
                id BIGINT,
                name TEXT,
                product_group_id BIGINT,
                criticality TEXT,
                product_type_id TEXT,
                product_type_name TEXT,
                product_subgroup_id TEXT,
                product_subgroup_name TEXT,
                active_status TEXT,
                created_on TIMESTAMP,
                modified_on TIMESTAMP,
                created_by TEXT,
                modified_by TEXT
            );
        """))

    if not new_rows.empty:
        logging.info(f"Loading {len(new_rows)} new product rows via COPY...")
        start_time = time.time()
        try:
            csv_data = safe_dataframe_to_csv(new_rows, sep='\t')
            output_text = io.StringIO(csv_data)
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                cursor.copy_from(output_text, 'temp_new_rows', sep='\t', null='\\N')
                raw_conn.commit()
                cursor.close()
                logging.info(f"COPY for new rows completed in {time.time() - start_time:.2f}s")
            except Exception as e:
                logging.error(f"COPY failed for new rows: {e}")
                raw_conn.rollback()
                alternative_bulk_insert_product(new_rows, 'new', current_user, engine)
            finally:
                raw_conn.close()
        except Exception as e:
            logging.error(f"Failed to prepare data for new rows: {e}")
            alternative_bulk_insert_product(new_rows, 'new', current_user, engine)

    if not updated_rows_df.empty:
        logging.info(f"Loading {len(updated_rows_df)} updated product rows via COPY...")
        start_time = time.time()
        try:
            csv_data = safe_dataframe_to_csv(updated_rows_df, sep='\t')
            output_text = io.StringIO(csv_data)
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                cursor.copy_from(output_text, 'temp_updated_rows', sep='\t', null='\\N')
                raw_conn.commit()
                cursor.close()
                logging.info(f"COPY for updated rows completed in {time.time() - start_time:.2f}s")
            except Exception as e:
                logging.error(f"COPY failed for updated rows: {e}")
                raw_conn.rollback()
                alternative_bulk_insert_product(updated_rows_df, 'updated', current_user, engine)
            finally:
                raw_conn.close()
        except Exception as e:
            logging.error(f"Failed to prepare data for updated rows: {e}")
            alternative_bulk_insert_product(updated_rows_df, 'updated', current_user, engine)

    if not new_rows.empty:
        logging.info("Performing bulk INSERT for products...")
        start_time = time.time()
        with engine.begin() as conn:
            conn.execute(text(f"""
                INSERT INTO {SCHEMA}.{TABLE_NAME} 
                (id, name, product_group_id, criticality, product_type_id, 
                 product_type_name, product_subgroup_id, product_subgroup_name, 
                 active_status, created_on, modified_on, created_by, modified_by)
                SELECT id, name, product_group_id, criticality, product_type_id,
                       product_type_name, product_subgroup_id, product_subgroup_name,
                       active_status, created_on, modified_on, created_by, modified_by
                FROM temp_new_rows;
            """))
            logging.info(f"Bulk INSERT completed in {time.time() - start_time:.2f}s")

    if not updated_rows_df.empty:
        logging.info("Performing bulk UPDATE for products...")
        start_time = time.time()
        with engine.begin() as conn:
            conn.execute(text(f"""
                UPDATE {SCHEMA}.{TABLE_NAME} 
                SET name = t.name,
                    product_group_id = t.product_group_id,
                    criticality = t.criticality,
                    product_type_id = t.product_type_id,
                    product_type_name = t.product_type_name,
                    product_subgroup_id = t.product_subgroup_id,
                    product_subgroup_name = t.product_subgroup_name,
                    active_status = t.active_status,
                    modified_on = t.modified_on,
                    modified_by = t.modified_by
                FROM temp_updated_rows t
                WHERE {SCHEMA}.{TABLE_NAME}.id = t.id;
            """))
            logging.info(f"Bulk UPDATE completed in {time.time() - start_time:.2f}s")

def alternative_bulk_insert_product(df, row_type, current_user, engine):
    logging.info(f"Using alternative bulk insert for {len(df)} {row_type} rows")
    required_columns = ['id', 'name', 'product_group_id', 'criticality',
                        'product_type_id', 'product_type_name', 'product_subgroup_id',
                        'product_subgroup_name', 'active_status', 'created_on',
                        'modified_on', 'created_by', 'modified_by']

    df_clean = df[required_columns].copy()
    # Only clean text columns, not numeric ones
    for col in df_clean.columns:
        if df_clean[col].dtype == 'object':
            df_clean[col] = df_clean[col].apply(clean_text_for_postgres)

    # Convert pandas missing to None for executemany
    df_clean = df_clean.replace({pd.NA: None})
    rows = df_clean.where(pd.notnull(df_clean), None).to_dict(orient='records')

    with engine.begin() as conn:
        if row_type == 'new':
            insert_stmt = text(f"""
                INSERT INTO {SCHEMA}.{TABLE_NAME} 
                (id, name, product_group_id, criticality, product_type_id, 
                 product_type_name, product_subgroup_id, product_subgroup_name, 
                 active_status, created_on, modified_on, created_by, modified_by)
                VALUES (:id, :name, :product_group_id, :criticality, :product_type_id,
                       :product_type_name, :product_subgroup_id, :product_subgroup_name,
                       :active_status, :created_on, :modified_on, :created_by, :modified_by)
            """)
            conn.execute(insert_stmt, rows)
        else:
            update_stmt = text(f"""
                UPDATE {SCHEMA}.{TABLE_NAME} 
                SET name = :name,
                    product_group_id = :product_group_id,
                    criticality = :criticality,
                    product_type_id = :product_type_id,
                    product_type_name = :product_type_name,
                    product_subgroup_id = :product_subgroup_id,
                    product_subgroup_name = :product_subgroup_name,
                    active_status = :active_status,
                    modified_on = :modified_on,
                    modified_by = :modified_by
                WHERE id = :id
            """)
            conn.execute(update_stmt, rows)

    logging.info(f"Alternative insert completed for {len(rows)} {row_type} rows")

def process_product():
    logging.info("Starting CT_PRODUCT processing...")
    
    product_mapping = {
        'Product_ID': 'id',
        'Product_Name': 'name',
        'Product_Group_ID': 'product_group_id',
        'Product_Type_ID': 'product_type_id',
        'Product_Type_Name': 'product_type_name',
        'Product_Subgroup_ID': 'product_subgroup_id',
        'Product_Subgroup_Name': 'product_subgroup_name',
        'Active_Status': 'active_status'
    }

    # Main processing logic
    start_time = time.time()
    
    engine = get_db_engine()
    blob_service_client = get_blob_service_client()
    
    with engine.connect() as conn:
        current_user = conn.execute(text("SELECT current_user")).scalar()
    logging.info(f"Current user: {current_user}")

    container_client = blob_service_client.get_container_client(container_name)

    # List blobs with the prefix
    blob_list = [
        blob for blob in container_client.list_blobs(name_starts_with=BLOB_PREFIX)
        if blob.name.endswith(".parquet") and blob.name.startswith("product") and not blob.name.startswith("product_location")
    ]

    if not blob_list:
        logging.error(f"No parquet files found in container '{container_name}' with prefix '{BLOB_PREFIX}'.")
        raise FileNotFoundError(f"No parquet files found in container '{container_name}' with prefix '{BLOB_PREFIX}'.")

    # Find the latest blob by last modified date
    latest_blob = max(blob_list, key=lambda b: b.last_modified)
    logging.info(f"Using parquet blob: {latest_blob.name}")

    # Download and read the Parquet file
    blob_client = container_client.get_blob_client(latest_blob.name)
    stream = BytesIO(blob_client.download_blob().readall())

    logging.info("Reading product parquet file...")
    try:
        df = pd.read_parquet(stream, columns=list(product_mapping.keys()))
        df = df.rename(columns=product_mapping)
        df.drop_duplicates(subset=['id'], keep='first', inplace=True)
        logging.info(f"Read {len(df)} product rows in {time.time() - start_time:.2f}s")
    except Exception as e:
        logging.error(f"Failed to read parquet file: {e}")
        raise

    # Map product group codes -> DB ids; keep Int64 (nullable integer)
    df = map_product_group_codes(df, engine)
    df['product_group_id'] = pd.to_numeric(df['product_group_id'], errors='coerce').astype('Int64')

    # Merge criticality form
    form_criticality_path = os.path.join(FORMS_FOLDER, 'Form_Criticality.parquet')
    if os.path.exists(form_criticality_path):
        try:
            form_criticality_df = pd.read_parquet(form_criticality_path)
            logging.info(f"Form_Criticality loaded: {form_criticality_df.shape[0]} rows")
            if 'Hierarchy' in form_criticality_df.columns:
                form_criticality_df['Hierarchy_Code3'] = form_criticality_df['Hierarchy'].apply(
                    lambda x: normalize_code(x, 'string')
                )
            # Only clean text columns that need it
            text_columns = ['Hierarchy', 'Hierarchy Description', 'hierarchy Description 2',
                            'Wide Category', 'Hierarchy_Description', 'Criticality']
            for col in text_columns:
                if col in form_criticality_df.columns:
                    form_criticality_df[col] = form_criticality_df[col].apply(clean_text_for_postgres)
            df = df.merge(
                form_criticality_df[['Hierarchy_Code3', 'Criticality']].drop_duplicates(),
                how='left',
                left_on='product_group_id_original',
                right_on='Hierarchy_Code3'
            )
            matched_count = df['Criticality'].notna().sum()
            logging.info(f"Criticality merge: {matched_count} rows matched out of {len(df)}")
            df['criticality'] = df['Criticality'].replace('UNKNOWN', None)
            df = df.drop(['Criticality', 'Hierarchy_Code3'], axis=1, errors='ignore')
        except Exception as e:
            logging.error(f"Failed to load or merge Form_Criticality: {e}")
            df['criticality'] = None
    else:
        df['criticality'] = None
        logging.warning("Form_Criticality not found, using default criticality")

    logging.info("Encoding product IDs...")
    df = encode_decode_id_columns(df)
    print("Product ID encoding validation:")
    print(df[['id', 'encoded_id', 'decoded_id', 'match']].head(10))
    # Make id a nullable integer (Int64)
    df['id'] = pd.to_numeric(df['encoded_id'], errors='coerce').astype('Int64')

    # Clean text columns
    text_columns = ['name', 'criticality', 'product_type_id', 'product_type_name',
                    'product_subgroup_id', 'product_subgroup_name', 'active_status']
    for col in text_columns:
        if col in df.columns:
            df[col] = df[col].apply(clean_text_for_postgres)
            df[col] = df[col].apply(lambda v: v.strip() if isinstance(v, str) else v)
            df[col] = df[col].where(df[col].notna(), None)

    now = datetime.now()
    df['created_on'] = now
    df['modified_on'] = now
    df['modified_by'] = current_user

    logging.info(f"Processed product dataframe shape: {df.shape}")

    logging.info("Fetching existing product data...")
    with engine.connect() as conn:
        existing_df = fetch_df(conn, f"SELECT id FROM {SCHEMA}.{TABLE_NAME}")
    existing_df['id'] = pd.to_numeric(existing_df['id'], errors='coerce').astype('Int64')

    new_rows = df[~df['id'].isin(existing_df['id'])].copy()
    new_rows['created_by'] = current_user

    updated_rows_df = df[df['id'].isin(existing_df['id'])].copy()
    updated_rows_df['created_by'] = current_user

    logging.info(f"New product rows: {len(new_rows)}")
    logging.info(f"Updated product rows: {len(updated_rows_df)}")

    required_columns = ['id', 'name', 'product_group_id', 'criticality',
                        'product_type_id', 'product_type_name', 'product_subgroup_id',
                        'product_subgroup_name', 'active_status', 'created_on',
                        'modified_on', 'created_by', 'modified_by']

    for df_temp in [new_rows, updated_rows_df]:
        for col in required_columns:
            if col not in df_temp.columns:
                if col in ['created_by', 'modified_by']:
                    df_temp[col] = current_user
                elif col in ['created_on', 'modified_on']:
                    df_temp[col] = now
                elif col == 'product_group_id':
                    # Keep as pd.NA so COPY writes \N -> NULL
                    df_temp[col] = pd.NA
                else:
                    df_temp[col] = None
        # Enforce nullable integer dtypes
        df_temp['id'] = pd.to_numeric(df_temp['id'], errors='coerce').astype('Int64')
        df_temp['product_group_id'] = pd.to_numeric(df_temp['product_group_id'], errors='coerce').astype('Int64')

    # IMPORTANT: Preserve pd.NA; do NOT convert to None before COPY
    new_rows = new_rows[required_columns]
    updated_rows_df = updated_rows_df[required_columns]

    print("New rows sample:")
    print(new_rows[['id', 'name', 'product_group_id', 'criticality']].head())
    print("Updated rows sample:")
    print(updated_rows_df[['id', 'name', 'product_group_id', 'criticality']].head())

    # Execute DB updates via COPY (NULLs written for product_group_id)
    fast_bulk_upsert_product(new_rows, updated_rows_df, current_user, engine)

    total_time = time.time() - start_time
    logging.info(f"Product process completed in {total_time:.2f}s ({total_time/60:.2f} minutes)")

if __name__ == "__main__":
    process_product()