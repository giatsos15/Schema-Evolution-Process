import pandas as pd
import os
import logging
from datetime import datetime
import time
import io
from sqlalchemy import text
from io import BytesIO

from utils import *

BLOB_PREFIX = 'demand'
TABLE_NAME = 'ct_demand'
container_name = "demand"

def fast_bulk_upsert_demand(new_rows, updated_rows_df, current_user, engine):
    with engine.begin() as conn:
        conn.execute(text(f"""
            DROP TABLE IF EXISTS temp_new_rows;
            CREATE TEMP TABLE temp_new_rows (
                id BIGINT,
                product_id BIGINT,
                location_id BIGINT,
                demand_date TIMESTAMP,
                quantity FLOAT,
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
                demand_date TIMESTAMP,
                quantity FLOAT,
                modified_on TIMESTAMP,
                modified_by TEXT
            );
        """))

    if not new_rows.empty:
        logging.info(f"Loading {len(new_rows)} new demand rows via COPY...")
        start_time = time.time()
        try:
            csv_data = safe_dataframe_to_csv(new_rows, sep='\t')
            output_text = io.StringIO(csv_data)
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                cursor.copy_from(output_text, 'temp_new_rows', sep='\t', null='\\\\N')
                raw_conn.commit()
                cursor.close()
                logging.info(f"COPY for new rows completed in {time.time() - start_time:.2f}s")
            except Exception as e:
                logging.error(f"COPY failed for new rows: {e}")
                raw_conn.rollback()
                alternative_bulk_insert_demand(new_rows, 'new', current_user, engine)
            finally:
                raw_conn.close()
        except Exception as e:
            logging.error(f"Failed to prepare data for new rows: {e}")
            alternative_bulk_insert_demand(new_rows, 'new', current_user, engine)

    if not updated_rows_df.empty:
        logging.info(f"Loading {len(updated_rows_df)} updated demand rows via COPY...")
        start_time = time.time()
        try:
            csv_data = safe_dataframe_to_csv(updated_rows_df, sep='\t')
            output_text = io.StringIO(csv_data)
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                cursor.copy_from(output_text, 'temp_updated_rows', sep='\t', null='\\\\N')
                raw_conn.commit()
                cursor.close()
                logging.info(f"COPY for updated rows completed in {time.time() - start_time:.2f}s")
            except Exception as e:
                logging.error(f"COPY failed for updated rows: {e}")
                raw_conn.rollback()
                alternative_bulk_insert_demand(updated_rows_df, 'updated', current_user, engine)
            finally:
                raw_conn.close()
        except Exception as e:
            logging.error(f"Failed to prepare data for updated rows: {e}")
            alternative_bulk_insert_demand(updated_rows_df, 'updated', current_user, engine)

    if not new_rows.empty:
        logging.info("Performing bulk INSERT for demand...")
        start_time = time.time()
        with engine.begin() as conn:
            conn.execute(text(f"""
                INSERT INTO {SCHEMA}.{TABLE_NAME} 
                (id, product_id, location_id, demand_date, quantity, 
                 created_on, modified_on, created_by, modified_by)
                SELECT id, product_id, location_id, demand_date, quantity,
                       created_on, modified_on, created_by, modified_by
                FROM temp_new_rows;
            """))
            logging.info(f"Bulk INSERT completed in {time.time() - start_time:.2f}s")

    if not updated_rows_df.empty:
        logging.info("Performing bulk UPDATE for demand...")
        start_time = time.time()
        with engine.begin() as conn:
            conn.execute(text(f"""
                UPDATE {SCHEMA}.{TABLE_NAME} 
                SET product_id = t.product_id,
                    location_id = t.location_id,
                    demand_date = t.demand_date,
                    quantity = t.quantity,
                    modified_on = t.modified_on,
                    modified_by = t.modified_by
                FROM temp_updated_rows t
                WHERE {SCHEMA}.{TABLE_NAME}.id = t.id;
            """))
            logging.info(f"Bulk UPDATE completed in {time.time() - start_time:.2f}s")

def alternative_bulk_insert_demand(df, row_type, current_user, engine):
    logging.info(f"Using alternative bulk insert for {len(df)} {row_type} rows")
    required_columns = ['id', 'product_id', 'location_id', 'demand_date', 'quantity',
                        'created_on', 'modified_on', 'created_by', 'modified_by']

    df_clean = df[required_columns].copy()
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
                (id, product_id, location_id, demand_date, quantity, 
                 created_on, modified_on, created_by, modified_by)
                VALUES (:id, :product_id, :location_id, :demand_date, :quantity,
                       :created_on, :modified_on, :created_by, :modified_by)
            """)
            conn.execute(insert_stmt, rows)
        else:
            update_stmt = text(f"""
                UPDATE {SCHEMA}.{TABLE_NAME} 
                SET product_id = :product_id,
                    location_id = :location_id,
                    demand_date = :demand_date,
                    quantity = :quantity,
                    modified_on = :modified_on,
                    modified_by = :modified_by
                WHERE id = :id
            """)
            conn.execute(update_stmt, rows)

    logging.info(f"Alternative insert completed for {len(rows)} {row_type} rows")

def process_demand():
    logging.info("Starting CT_DEMAND processing...")
    
    demand_mapping = {
        'Product_ID': 'product_id',
        'Location_ID': 'location_id',
        'Demand_Date': 'demand_date',
        'Quantity': 'quantity'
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
        if blob.name.endswith(".parquet") and blob.name.startswith("demand")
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

    logging.info("Reading demand parquet file...")
    try:
        df = pd.read_parquet(stream, columns=list(demand_mapping.keys()))
        df = df.rename(columns=demand_mapping)
        logging.info(f"Read {len(df)} demand rows in {time.time() - start_time:.2f}s")
    except Exception as e:
        logging.error(f"Failed to read parquet file: {e}")
        raise

    # Process IDs
    logging.info("Encoding product and location IDs...")
    df['product_id'] = df['product_id'].fillna('').astype(str).str.strip()
    df['location_id'] = df['location_id'].fillna('').astype(str).str.strip()
    df = encode_decode_text_id(df, source_col='product_id', pad_len=3)
    df = encode_decode_text_id(df, source_col='location_id', pad_len=4)
    encoding_report(df, 'product_id', 'location_id')
    
    # Clean and validate data
    df['quantity'] = pd.to_numeric(df['quantity'], errors='coerce')
    df['demand_date'] = pd.to_datetime(df['demand_date'], errors='coerce')
    
    # Drop rows with invalid critical data
    before_count = len(df)
    df = df[df['product_id'].notna() & df['location_id'].notna() & df['demand_date'].notna()].copy()
    after_count = len(df)
    if before_count - after_count > 0:
        logging.warning(f"Dropped {before_count - after_count} rows with missing product_id, location_id, or demand_date")

    # Add audit fields
    now = datetime.now()
    df['created_on'] = now
    df['modified_on'] = now
    df['created_by'] = current_user
    df['modified_by'] = current_user

    logging.info(f"Processed demand dataframe shape: {df.shape}")

    # Get existing data and split new/updated records
    logging.info("Fetching existing demand data...")
    with engine.connect() as conn:
        existing_df = fetch_df(conn, f"SELECT id, product_id, location_id, demand_date FROM {SCHEMA}.{TABLE_NAME}")
    
    # Convert existing data types
    existing_df['id'] = pd.to_numeric(existing_df['id'], errors='coerce').astype('Int64')
    existing_df['product_id'] = pd.to_numeric(existing_df['product_id'], errors='coerce').astype('Int64')
    existing_df['location_id'] = pd.to_numeric(existing_df['location_id'], errors='coerce').astype('Int64')
    existing_df['demand_date'] = pd.to_datetime(existing_df['demand_date'], errors='coerce')

    # Create composite key for matching
    df['composite_key'] = df['product_id'].astype(str) + '_' + df['location_id'].astype(str) + '_' + df['demand_date'].astype(str)
    existing_df['composite_key'] = existing_df['product_id'].astype(str) + '_' + existing_df['location_id'].astype(str) + '_' + existing_df['demand_date'].astype(str)

    # Get next ID
    with engine.connect() as conn:
        max_id = conn.execute(text(f"SELECT COALESCE(MAX(id), 0) FROM {SCHEMA}.{TABLE_NAME}")).scalar()

    df = df.reset_index(drop=True)
    df['id'] = max_id + df.index + 1

    # Split new vs updated records
    new_rows = df[~df['composite_key'].isin(existing_df['composite_key'])].copy()
    updated_rows_df = df[df['composite_key'].isin(existing_df['composite_key'])].copy()
    
    # Merge to get existing IDs for updates
    if not updated_rows_df.empty:
        updated_rows_df = updated_rows_df.merge(
            existing_df[['id', 'composite_key']], 
            on='composite_key', 
            how='left', 
            suffixes=('', '_existing')
        )
        # Use existing ID for updates
        updated_rows_df['id'] = updated_rows_df['id_existing']
        updated_rows_df = updated_rows_df.drop(columns=['id_existing'])

    # Clean up composite key
    new_rows = new_rows.drop(columns=['composite_key'])
    updated_rows_df = updated_rows_df.drop(columns=['composite_key'])

    logging.info(f"New demand rows: {len(new_rows)}")
    logging.info(f"Updated demand rows: {len(updated_rows_df)}")

    # Prepare columns for database
    required_columns = ['id', 'product_id', 'location_id', 'demand_date', 'quantity',
                        'created_on', 'modified_on', 'created_by', 'modified_by']

    for df_temp in [new_rows, updated_rows_df]:
        for col in required_columns:
            if col not in df_temp.columns:
                if col in ['created_by', 'modified_by']:
                    df_temp[col] = current_user
                elif col in ['created_on', 'modified_on']:
                    df_temp[col] = now
                else:
                    df_temp[col] = None
        
        # Ensure proper data types
        df_temp['id'] = pd.to_numeric(df_temp['id'], errors='coerce').astype('Int64')
        df_temp['product_id'] = pd.to_numeric(df_temp['product_id'], errors='coerce').astype('Int64')
        df_temp['location_id'] = pd.to_numeric(df_temp['location_id'], errors='coerce').astype('Int64')
        df_temp['quantity'] = pd.to_numeric(df_temp['quantity'], errors='coerce').astype(float)

    new_rows = new_rows[required_columns]
    updated_rows_df = updated_rows_df[required_columns]

    print("New demand rows sample:")
    print(new_rows[['id', 'product_id', 'location_id', 'demand_date', 'quantity']].head())
    if not updated_rows_df.empty:
        print("Updated demand rows sample:")
        print(updated_rows_df[['id', 'product_id', 'location_id', 'demand_date', 'quantity']].head())

    # Execute DB updates via COPY
    fast_bulk_upsert_demand(new_rows, updated_rows_df, current_user, engine)

    total_time = time.time() - start_time
    logging.info(f"Demand process completed in {total_time:.2f}s ({total_time/60:.2f} minutes)")

if __name__ == "__main__":
    process_demand()