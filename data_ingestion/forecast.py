
# forecast.py
import pandas as pd
import logging
from datetime import datetime
from sqlalchemy import create_engine, text
from pathlib import Path
from azure.storage.blob import BlobServiceClient
import pyarrow.parquet as pq
import io
import threading
import re
import numpy as np
from urllib.parse import quote_plus
import uuid
import traceback

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s',
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

Path("./forecast").mkdir(parents=True, exist_ok=True)

# # ---------------------------------------------------------------------
# # SSMS connection
# # ---------------------------------------------------------------------
# params = quote_plus(
#     "DRIVER="
#     "SERVER="
#     "DATABASE="
#     "UID="
#     "PWD="
#     "TrustServerCertificate=yes;"
#     "Encrypt=yes;"
# )

# engine = create_engine(
#     f"mssql+pyodbc:///?odbc_connect={params}",
#     fast_executemany=True
# )
# # ---------------------------------------------------------------------
# # Analytics Azure Blob Storage
# # ---------------------------------------------------------------------
# connection_string = 'DefaultEndpointsProtocol=https;'
# container_name = 'forecasts'


# ---------------------------------------------------------------------
# HEDNO connection
# ---------------------------------------------------------------------
params = quote_plus(
    "DRIVER="
    "SERVER="
    "DATABASE="
    "UID="
    "PWD="
    "TrustServerCertificate="
    "Encrypt="
)

engine = create_engine(
    f"mssql+pyodbc:///?odbc_connect={params}",
    fast_executemany=True
)
# ---------------------------------------------------------------------
# Hedno Azure Blob Storage
# ---------------------------------------------------------------------
connection_string = (
    'DefaultEndpointsProtocol='
    'AccountName=;'
    'AccountKey='
    'EndpointSuffix='
)
container_name = 'forecasts'



class ForecastIDGenerator:
    """Thread-safe sequential ID generator returning zero-padded numeric strings."""
    def __init__(self, start_id=1):
        self.current_id = int(start_id)
        self.lock = threading.Lock()

    def get_next_batch(self, count: int):
        with self.lock:
            start_id = self.current_id
            self.current_id += count
            return [f"{i:08d}" for i in range(start_id, start_id + count)]

forecast_id_generator = ForecastIDGenerator(start_id=1)

def reset_forecast_ids(start_id=1):
    """Reset the global Forecast_ID generator to start from a specific integer."""
    global forecast_id_generator
    forecast_id_generator = ForecastIDGenerator(start_id=int(start_id))
    logger.info(f"Forecast ID generator reset to start from: {start_id:08d}")

def get_current_forecast_id():
    """Return the next Forecast_ID that will be generated (preview)."""
    return f"{forecast_id_generator.current_id:08d}"

def preview_forecast_ids(count=5):
    """Preview the next 'count' Forecast_IDs (no FC_ prefix, purely numeric strings)."""
    current = forecast_id_generator.current_id
    ids = [f"{i:08d}" for i in range(current, current + count)]
    logger.info(f"Next {count} Forecast_IDs: {ids}")
    return ids

# ---------------------------------------------------------------------
# File name parsing
# Expected format: forecast_<product_id>_<YYYYMMDD>_v<version>.parquet
# Example: forecast_8310010186_20250903_v5.parquet
# ---------------------------------------------------------------------
def parse_filename(filename: str):
    try:
        basename = filename.split('/')[-1].replace('.parquet', '')
        pattern = r'forecast_(\d+)_(\d+)_v(\d+)'
        match = re.match(pattern, basename)
        if match:
            product_id = match.group(1)
            timestamp_str = match.group(2)  # YYYYMMDD
            version = int(match.group(3))
            timestamp = datetime.strptime(timestamp_str, '%Y%m%d')
            return {
                'product_id': product_id,
                'timestamp': timestamp,
                'version': version,
                'filename': filename
            }
        else:
            logger.warning(f"Could not parse filename: {filename}")
            return None
    except Exception as e:
        logger.error(f"Error parsing filename {filename}: {str(e)}")
        return None

# ---------------------------------------------------------------------
# Collect latest-version & latest-last-modified parquet per Product_ID
# ---------------------------------------------------------------------

def get_latest_parquet_files():
    """
    Retrieve the latest modified parquet file per product.
    Priority:
    1. Latest last_modified timestamp
    2. If tie, highest version number
    Skips empty files.
    """
    blob_service_client = BlobServiceClient.from_connection_string(connection_string)
    container_client = blob_service_client.get_container_client(container_name)

    product_files = {}
    logger.info("Scanning for latest parquet files (last modified priority)...")

    try:
        for blob in container_client.list_blobs():
            if blob.name.lower().endswith('.parquet'):
                file_info = parse_filename(blob.name)
                if not file_info:
                    continue

                # Get blob properties for last_modified
                blob_client = container_client.get_blob_client(blob.name)
                properties = blob_client.get_blob_properties()
                last_modified = properties.last_modified

                product_id = file_info['product_id']
                version = file_info['version']

                if product_id in product_files:
                    current = product_files[product_id]
                    # Compare last_modified first
                    if last_modified > current['last_modified']:
                        product_files[product_id] = {**file_info, 'last_modified': last_modified}
                        logger.info(f"Updated latest for product {product_id}: "
                                    f"{blob.name} (last_modified={last_modified}, version={version})")
                    # If last_modified is equal, compare version
                    elif last_modified == current['last_modified'] and version > current['version']:
                        product_files[product_id] = {**file_info, 'last_modified': last_modified}
                        logger.info(f"Updated latest by version for product {product_id}: "
                                    f"{blob.name} (last_modified={last_modified}, version={version})")
                else:
                    product_files[product_id] = {**file_info, 'last_modified': last_modified}
                    logger.info(f"Found product {product_id}: {blob.name} "
                                f"(last_modified={last_modified}, version={version})")

    except Exception as e:
        logger.error(f"Error listing blobs: {e}")
        traceback.print_exc()
        return []

    logger.info(f"Found {len(product_files)} unique products with parquet files")

    parquet_dataframes = []
    for product_id, file_info in product_files.items():
        try:
            blob_name = file_info['filename']
            version = file_info['version']
            timestamp = file_info['timestamp']

            blob_client = container_client.get_blob_client(blob_name)
            parquet_bytes = blob_client.download_blob().readall()

            # Validate parquet signature
            if parquet_bytes[:4] != b'PAR1':
                logger.error(f"Invalid parquet signature: {blob_name}")
                continue

            parquet_table = pq.read_table(io.BytesIO(parquet_bytes))
            df = parquet_table.to_pandas()

            if df.empty:
                logger.warning(f"Skipping empty file: {blob_name}")
                continue

            # Attach source metadata
            df['Product_ID'] = product_id
            df['Source_Version'] = version
            df['Source_Timestamp'] = timestamp
            df['Source_Filename'] = blob_name

            parquet_dataframes.append(df)
            logger.info(f"✅ Processed latest: {blob_name} "
                        f"(Product {product_id}, v{version}, {timestamp.date()})")
        except Exception as e:
            logger.error(f"Error processing latest file {file_info['filename']}: {str(e)}")
            continue

    return parquet_dataframes


# ---------------------------------------------------------------------
# Transform to match FORECAST table schema
# ---------------------------------------------------------------------
def transform_data(combined_df: pd.DataFrame) -> pd.DataFrame:
    """Transform data to match the FORECAST table schema (append-only)."""
    if combined_df.empty:
        logger.warning("No data to transform.")
        return pd.DataFrame()

    df = combined_df.copy()
    total_rows = len(df)
    forecast_ids = forecast_id_generator.get_next_batch(total_rows)
    df['Forecast_ID'] = forecast_ids

    required_columns = [
        'Forecast_ID', 'Product_ID', 'Location_ID', 'Horizon_Type', 'Forecast_Date',
        'Forecast_Quantity', 'Forecast_Model_Used', 'Standard_Error',
        'Forecast_Confidence_Level', 'Forecast_Run_By', 'Forecast_Run_Date'
    ]

    for col in required_columns:
        if col not in df.columns:
            df[col] = None

    df = df[required_columns]

    for date_col in ['Forecast_Date', 'Forecast_Run_Date']:
        df[date_col] = pd.to_datetime(df[date_col], errors='coerce')

    for num_col in ['Forecast_Quantity', 'Standard_Error', 'Forecast_Confidence_Level']:
        df[num_col] = pd.to_numeric(df[num_col], errors='coerce')

    return df

# ---------------------------------------------------------------------
# Data quality checks (optional, prints/logs only)
# ---------------------------------------------------------------------
def data_quality_checks(df: pd.DataFrame):
    logger.info("Performing data quality checks...")
    required_fields = ['Forecast_ID', 'Product_ID', 'Location_ID', 'Forecast_Date', 'Forecast_Quantity']
    for field in required_fields:
        if field in df.columns:
            null_count = df[field].isnull().sum()
            if null_count > 0:
                logger.warning(f"{null_count} null values found in {field}")

    if 'Forecast_ID' in df.columns:
        duplicate_ids = df['Forecast_ID'].duplicated().sum()
        if duplicate_ids > 0:
            logger.error(f"{duplicate_ids} duplicate Forecast_IDs found")
        else:
            logger.info("No duplicate Forecast_IDs found")

    logger.info(f"Total records to insert: {len(df)}")
    logger.info("Data quality checks completed")


def log_batch_completion(conn, load_batch_id, timestamp, desc, new_c, updated_c):
    try:
        conn.execute(text("""
            IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='FORECAST_BATCH_LOG' AND xtype='U')
            CREATE TABLE dbo.FORECAST_BATCH_LOG (
                LogID int IDENTITY(1,1) PRIMARY KEY,
                LoadBatchID nvarchar(50),
                BatchDescription nvarchar(255),
                RunTimestamp datetime,
                NewRecordsCount int,
                UpdatedRecordsCount int,
                TotalRecordsCount int,
                Status nvarchar(50) DEFAULT 'Completed'
            )
        """))
        conn.execute(text("""
            INSERT INTO dbo.FORECAST_BATCH_LOG (
                LoadBatchID, BatchDescription, RunTimestamp,
                NewRecordsCount, UpdatedRecordsCount, TotalRecordsCount
            ) VALUES (
                :LoadBatchID, :BatchDescription, :RunTimestamp,
                :NewRecordsCount, :UpdatedRecordsCount, :TotalRecordsCount
            )
        """), {
            'LoadBatchID': load_batch_id,
            'BatchDescription': desc,
            'RunTimestamp': timestamp,
            'NewRecordsCount': new_c,
            'UpdatedRecordsCount': updated_c,
            'TotalRecordsCount': new_c + updated_c
        })
        logger.info(f"Batch logged: {new_c} new, {updated_c} updated")
    except Exception as e:
        logger.warning(f"Could not log batch completion: {str(e)}")

def get_batch_history(limit=10):
    try:
        with engine.connect() as conn:
            result = conn.execute(text("""
                SELECT TOP (:limit)
                    LoadBatchID, BatchDescription, RunTimestamp,
                    NewRecordsCount, UpdatedRecordsCount, TotalRecordsCount, Status
                FROM dbo.FORECAST_BATCH_LOG
                ORDER BY RunTimestamp DESC
            """), {'limit': limit})
            batches = result.fetchall()

            logger.info(f"Last {len(batches)} batch executions:")
            for batch in batches:
                logger.info(
                    f"{batch.LoadBatchID} | {batch.RunTimestamp} | "
                    f"New: {batch.NewRecordsCount} | Updated: {batch.UpdatedRecordsCount} | Status: {batch.Status}"
                )
            return batches
    except Exception as e:
        logger.warning(f"Could not retrieve batch history: {str(e)}")
        return []

# ---------------------------------------------------------------------
# Append-only upload 
# ---------------------------------------------------------------------
def upload_to_database_incremental(transformed_df: pd.DataFrame, batch_description=None):
    """
    Append-only upload: Insert all rows as new records. No updates to existing rows.
    Assumes Forecast_IDs are unique and start after current max in DB.
    """
    try:
        load_batch_id = str(uuid.uuid4())
        updated_at = datetime.now()
        batch_desc = batch_description or f"Forecast append {updated_at.strftime('%Y-%m-%d %H:%M:%S')}"

        logger.info(f"Load Batch ID: {load_batch_id}")
        logger.info(f"Updated At: {updated_at}")
        logger.info(f"Batch Description: {batch_desc}")
        logger.info(f"Total records to insert: {len(transformed_df)}")

        if transformed_df.empty:
            logger.warning("No data to insert.")
            return 0

        df = transformed_df.copy()
        df['LoadBatchID'] = load_batch_id
        df['UpdatedAt'] = updated_at

        for col in ['Forecast_Date', 'Forecast_Run_Date', 'UpdatedAt']:
            df[col] = pd.to_datetime(df[col], errors='coerce')

        df.replace({np.nan: None}, inplace=True)
        records = df.to_dict('records')

        insert_sql = """
            INSERT INTO dbo.FORECAST (
                Forecast_ID, Product_ID, Location_ID, Horizon_Type, Forecast_Date,
                Forecast_Quantity, Forecast_Model_Used, Standard_Error,
                Forecast_Confidence_Level, Forecast_Run_By, Forecast_Run_Date,
                LoadBatchID, UpdatedAt
            ) VALUES (
                :Forecast_ID, :Product_ID, :Location_ID, :Horizon_Type, :Forecast_Date,
                :Forecast_Quantity, :Forecast_Model_Used, :Standard_Error,
                :Forecast_Confidence_Level, :Forecast_Run_By, :Forecast_Run_Date,
                :LoadBatchID, :UpdatedAt
            )
        """

        inserted_count = 0
        batch_size = 1000

        with engine.begin() as conn:
            for i in range(0, len(records), batch_size):
                batch = records[i:i + batch_size]
                try:
                    conn.execute(text(insert_sql), batch)
                    inserted_count += len(batch)
                    logger.info(f"Batch {i//batch_size + 1}: Inserted {len(batch)} records (Total: {inserted_count})")
                except Exception as e:
                    logger.warning(f"Batch {i//batch_size + 1} failed: {str(e)}")
                    batch_inserted = 0
                    for rec in batch:
                        try:
                            conn.execute(text(insert_sql), [rec])
                            batch_inserted += 1
                        except Exception:
                            continue
                    inserted_count += batch_inserted
                    logger.info(f"Batch {i//batch_size + 1} individual inserts: {batch_inserted}/{len(batch)}")

            log_batch_completion(conn, load_batch_id, updated_at, batch_desc, inserted_count, 0)

        logger.info(f"Append completed: {inserted_count} records inserted.")
        return inserted_count

    except Exception as e:
        logger.error(f"Error during append: {str(e)}")
        traceback.print_exc()
        raise

# ---------------------------------------------------------------------
# Main process with timestamp comparison & append-only behavior
# ---------------------------------------------------------------------
def main(use_latest_only=True, batch_description=None):
    """
    Logic:
    1) Keep latest-file selection (version + last_modified).
    2) Compare DB latest UpdatedAt vs. max(Source_Timestamp) from blob.
    3) If blob newer -> append ONLY rows whose Source_Timestamp > DB latest; else skip.
    4) Before assigning IDs, reset generator to MAX(CAST(Forecast_ID AS INT)) + 1 in DB.
    """
    try:
        logger.info("Starting Forecast Update Process")

        # --- Step 1: Collect parquet files ---
        if use_latest_only:
            logger.info("MODE: Processing only LATEST version per product")
            parquet_dataframes = get_latest_parquet_files()
        else:
            logger.info("MODE: Processing ALL files (not recommended for daily runs)")
            # You could re-use get_all_parquet_files() if implemented; here we stick to latest.
            parquet_dataframes = get_latest_parquet_files()

        if not parquet_dataframes:
            logger.error("No parquet files found!")
            return

        logger.info(f"Found {len(parquet_dataframes)} parquet files")
        combined_df = pd.concat(parquet_dataframes, ignore_index=True)
        logger.info(f"Total rows combined: {len(combined_df)}")

        # Defensive check for required source metadata
        if 'Source_Timestamp' not in combined_df.columns:
            logger.error("Missing 'Source_Timestamp' in combined data. Aborting.")
            return


        # --- Step 2: Compare blob vs DB timestamps ---
        max_blob_date = pd.to_datetime(combined_df['Source_Timestamp'], errors='coerce').max()
        logger.info(f"Latest blob Source_Timestamp: {max_blob_date}")

        with engine.connect() as conn:
            # PostgreSQL: remove dbo., quote column names
            latest_db_date = conn.execute(text('SELECT MAX("UpdatedAt") FROM FORECAST')).scalar()
            max_forecast_id = conn.execute(text('SELECT MAX(CAST("Forecast_ID" AS INT)) FROM FORECAST')).scalar()
            max_forecast_id = int(max_forecast_id) if max_forecast_id is not None else 0

        # Handle NULL (None in Python)
        if latest_db_date is None:
            logger.info("No previous UpdatedAt found in DB. Treating as empty table.")
        else:
            logger.info(f"Latest DB UpdatedAt: {latest_db_date}")
        logger.info(f"Current max Forecast_ID in DB: {max_forecast_id:08d}")

        # --- Step 3: Decide whether to append & filter rows ---
        if latest_db_date is not None and max_blob_date is not None and max_blob_date <= latest_db_date:
            logger.info("No new data to append (blob data is not newer than DB).")
            return

        # Filter to only rows newer than DB latest date (if any)
        if latest_db_date is not None:
            combined_df = combined_df[combined_df['Source_Timestamp'] > latest_db_date]
            logger.info(f"Rows after timestamp filter (> DB latest): {len(combined_df)}")
            if combined_df.empty:
                logger.info("No rows qualify for append after timestamp filter.")
                return

        # --- Step 4: Reset ID generator & transform ---
        reset_forecast_ids(start_id=max_forecast_id + 1)
        logger.info(f"ID generator reset. Next Forecast_ID will be: {get_current_forecast_id()}")

        transformed_df = transform_data(combined_df)
        data_quality_checks(transformed_df)

        # Save local parquet (audit)
        transformed_df.to_parquet("./forecast/forecast.parquet", index=False)
        logger.info("Saved transformed data to ./forecast/forecast.parquet")
        logger.info(f"Sample transformed rows:\n{transformed_df.head(3)}")

        # --- Step 5: Append to DB ---
        rows_appended = upload_to_database_incremental(
            transformed_df,
            batch_description=batch_description
        )
        logger.info(f"Append completed successfully. Rows appended: {rows_appended}")

        # Show recent batch history (optional)
        get_batch_history(5)

        return transformed_df

    except Exception as e:
        logger.error(f"Error in main process: {str(e)}")
        traceback.print_exc()

# ---------------------------------------------------------------------
# Initial load vs daily update functions
# ---------------------------------------------------------------------
def run_initial_load():
    """
    Run initial full load:
    - Truncates the FORECAST table, then runs main() to append fresh data.
    - Use cautiously; intended for first-time population.
    """
    logger.info("STARTING INITIAL FULL LOAD (TRUNCATE + APPEND)")
    preview_forecast_ids(3)
    try:
        with engine.begin() as conn:
            logger.warning("Truncating dbo.FORECAST ...")
            conn.execute(text("TRUNCATE TABLE dbo.FORECAST"))
            logger.info("Table truncated.")
    except Exception as e:
        logger.error(f"Could not truncate dbo.FORECAST: {e}")
        return

    main(
        use_latest_only=True,
        batch_description="INITIAL LOAD - All forecast data"
    )

def run_daily_update():
    """Run daily incremental append based on timestamp comparison."""
    logger.info("STARTING DAILY INCREMENTAL UPDATE (Append-only when blob is newer)")
    preview_forecast_ids(3)
    main(
        use_latest_only=True,
        batch_description=f"DAILY UPDATE - {datetime.now().strftime('%Y-%m-%d')}"
    )

# ---------------------------------------------------------------------
# Main execution
# ---------------------------------------------------------------------
if __name__ == "__main__":
    # Choose one of the following:
    # Option 1: Initial full load (use this first time)
    # run_initial_load()

    # Option 2: Daily incremental update (use this for subsequent runs)
    run_daily_update()

    # Option 3: Custom run
    # main(
    #     use_latest_only=True,
    #     batch_description="CUSTOM RUN - Manual update"
    # )
