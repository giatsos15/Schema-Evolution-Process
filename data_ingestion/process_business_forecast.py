from azure.storage.blob import BlobServiceClient
from sqlalchemy import text, create_engine
import pandas as pd
import logging
from datetime import datetime
import time
from io import BytesIO
import io

from utils import *

# Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(), logging.FileHandler('demand_upload_fast.log')]
)

business_forecast_mapping = {
    'Product_ID': 'product_id',
    'Month': 'forecast_date',
    'Price': 'quantity'
}

BLOB_PREFIX = 'export_products'
TABLE_NAME = 'ct_business_forecast'
SCHEMA = 'control_tower'

def safe_dataframe_to_csv(df, sep=','):
    """Convert DataFrame to CSV-like string buffer with proper handling"""
    output = io.StringIO()
    df.to_csv(output, sep=sep, header=False, index=False, na_rep='\\N')
    output.seek(0)
    return output

def fast_bulk_upsert_business_forecast(engine, new_rows, updated_rows_df, current_user):
    """Perform bulk upsert operations using temporary tables"""
    with engine.begin() as conn:
        # Create temporary tables
        conn.execute(text(f"""
            DROP TABLE IF EXISTS temp_new_rows;
            CREATE TEMP TABLE temp_new_rows (
                id BIGINT,
                product_id BIGINT,
                quantity FLOAT,
                run_by TEXT,
                forecast_date TIMESTAMP,
                created_on TIMESTAMP,
                modified_on TIMESTAMP,
                created_by TEXT,
                modified_by TEXT
            );
            DROP TABLE IF EXISTS temp_updated_rows;
            CREATE TEMP TABLE temp_updated_rows (
                id BIGINT,
                product_id BIGINT,
                quantity FLOAT,
                run_by TEXT,
                forecast_date TIMESTAMP,
                modified_on TIMESTAMP,
                modified_by TEXT
            );
        """))

    # Process new rows
    if not new_rows.empty:
        new_rows = new_rows[['id','product_id','quantity','run_by','forecast_date','created_on','modified_on','created_by','modified_by']]
        output = safe_dataframe_to_csv(new_rows, sep='\t')
        
        raw_conn = engine.raw_connection()
        try:
            cursor = raw_conn.cursor()
            cursor.copy_from(output, 'temp_new_rows', sep='\t', null='\\N')
            raw_conn.commit()
            logging.info(f"COPY new rows completed: {len(new_rows)} rows")
        except Exception as e:
            raw_conn.rollback()
            logging.error(f"Error copying new rows: {e}")
            raise
        finally:
            cursor.close()
            raw_conn.close()

        # Insert new rows
        with engine.begin() as conn:
            result = conn.execute(text(f"""
                INSERT INTO {SCHEMA}.{TABLE_NAME}
                (id, product_id, quantity, run_by, forecast_date, created_on, modified_on, created_by, modified_by)
                SELECT id, product_id, quantity, run_by, forecast_date, created_on, modified_on, created_by, modified_by
                FROM temp_new_rows;
            """))
            logging.info(f"Bulk INSERT completed: {result.rowcount} rows inserted")

    # Process updated rows
    if not updated_rows_df.empty:
        updated_rows_df = updated_rows_df[['id','product_id','quantity','run_by','forecast_date','modified_on','modified_by']]
        output = safe_dataframe_to_csv(updated_rows_df, sep='\t')
        
        raw_conn = engine.raw_connection()
        try:
            cursor = raw_conn.cursor()
            cursor.copy_from(output, 'temp_updated_rows', sep='\t', null='\\N')
            raw_conn.commit()
            logging.info(f"COPY updated rows completed: {len(updated_rows_df)} rows")
        except Exception as e:
            raw_conn.rollback()
            logging.error(f"Error copying updated rows: {e}")
            raise
        finally:
            cursor.close()
            raw_conn.close()

        # Update existing rows
        with engine.begin() as conn:
            result = conn.execute(text(f"""
                UPDATE {SCHEMA}.{TABLE_NAME} AS dst
                SET product_id = t.product_id,
                    quantity = t.quantity,
                    run_by = t.run_by,
                    forecast_date = t.forecast_date,
                    modified_on = t.modified_on,
                    modified_by = t.modified_by
                FROM temp_updated_rows t
                WHERE dst.id = t.id;
            """))
            updated_count = result.rowcount if result else 0
            logging.info(f"Bulk UPDATE completed: {updated_count} rows updated")

def process_business_forecast():
    """Main function to process business forecast data"""
    start_time = time.time()
    engine = None
    
    try:
        # Initialize connections
        engine = get_db_engine()
        blob_service_client = get_blob_service_client()
        
        # Get current user
        with engine.connect() as conn:
            current_user = conn.execute(text("SELECT current_user")).scalar()
        logging.info(f"Current user: {current_user}")

        # Get blob container
        container_name = "exportproducts"
        container_client = blob_service_client.get_container_client(container_name)

        # Find latest parquet file
        blob_list = [
            blob for blob in container_client.list_blobs(name_starts_with=BLOB_PREFIX)
            if blob.name.endswith(".parquet") and blob.name.startswith("export_products")
        ]

        if not blob_list:
            logging.error(f"No parquet files found in container '{container_name}' with prefix '{BLOB_PREFIX}'.")
            return

        latest_blob = max(blob_list, key=lambda b: b.last_modified)
        logging.info(f"Using parquet blob: {latest_blob.name} (modified: {latest_blob.last_modified})")

        # Download and read parquet file
        blob_client = container_client.get_blob_client(latest_blob.name)
        stream = BytesIO(blob_client.download_blob().readall())
        df = pd.read_parquet(stream, columns=list(business_forecast_mapping.keys()))
        logging.info(f"Read {len(df)} rows from blob '{latest_blob.name}'")

        # Rename columns
        df = df.rename(columns=business_forecast_mapping)
        logging.info(f"Columns after renaming: {df.columns.tolist()}")

        # Data preprocessing
        df['product_id'] = df['product_id'].fillna('').astype(str).str.strip()
        
        # Encode product_id
        df = encode_decode_text_id(df, source_col='product_id', pad_len=3)
        
        # Add metadata columns
        now = datetime.now()
        df['created_on'] = now
        df['modified_on'] = now
        df['created_by'] = current_user
        df['modified_by'] = current_user

        # Data type conversions
        df['quantity'] = pd.to_numeric(df['quantity'], errors='coerce')
        df['forecast_date'] = pd.to_datetime(df['forecast_date']).dt.date
        df['run_by'] = 'business'

        # Get next available IDs
        with engine.connect() as conn:
            max_id = conn.execute(text(f"SELECT COALESCE(MAX(id), 0) FROM {SCHEMA}.{TABLE_NAME}")).scalar()

        df = df.reset_index(drop=True)
        df['id'] = max_id + df.index + 1

        # Get existing records for comparison
        with engine.connect() as conn:
            existing_df = fetch_df(conn, f"SELECT id, product_id, forecast_date FROM {SCHEMA}.{TABLE_NAME}")

        # Identify new vs updated rows
        if not existing_df.empty:
            existing_df['id'] = pd.to_numeric(existing_df['id'], errors='coerce').astype('Int64')
            # Create composite key for comparison
            df['composite_key'] = df['product_id'].astype(str) + '_' + df['forecast_date'].astype(str)
            existing_df['composite_key'] = existing_df['product_id'].astype(str) + '_' + existing_df['forecast_date'].astype(str)
            
            new_rows = df[~df['composite_key'].isin(existing_df['composite_key'])].copy()
            updated_rows_df = df[df['composite_key'].isin(existing_df['composite_key'])].copy()
            
            # Drop temporary composite key
            df = df.drop('composite_key', axis=1)
            new_rows = new_rows.drop('composite_key', axis=1)
            updated_rows_df = updated_rows_df.drop('composite_key', axis=1)
        else:
            new_rows = df.copy()
            updated_rows_df = pd.DataFrame()

        logging.info(f"New rows: {len(new_rows)}, Updated rows: {len(updated_rows_df)}")

        # Perform bulk upsert
        fast_bulk_upsert_business_forecast(engine, new_rows, updated_rows_df, current_user)

        total_time = time.time() - start_time
        logging.info(f"Process completed in {total_time:.2f}s ({total_time/60:.2f} minutes)")
        logging.info(f"Successfully processed {len(df)} demand records")

    except Exception as e:
        logging.error(f"Error in process_business_forecast: {e}")
        raise
    finally:
        if engine:
            engine.dispose()

if __name__ == "__main__":
    process_business_forecast()