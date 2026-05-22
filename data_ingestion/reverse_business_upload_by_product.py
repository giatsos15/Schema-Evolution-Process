import pandas as pd
from sqlalchemy import create_engine, text
from urllib.parse import quote_plus
from reverse_decode_utils import decode_dataframe_ids, display_decoding_sample, validate_decoding_quality
import pandas as pd
import re
import sys
import time
import os
from io import BytesIO
from concurrent.futures import ThreadPoolExecutor, as_completed
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from azure.storage.blob import BlobServiceClient

#----------------------------CONNECTION---------------------------------------
# Environment variables
connection_string = os.environ.get("DB_CONNECTION_STRING", '')
azure_connection_string = os.environ.get("AZURE_CONNECTION_STRING", '')

# azure_connection_string = ''
# connection_string = ''
# Create SQL engine and Blob service client
engine = create_engine(connection_string)
blob_service_client = BlobServiceClient.from_connection_string(azure_connection_string)
container_name = 'features'

MAX_WORKERS = 10

# ---------------- Helper functions ----------------
def sanitize_blob_name(name):
    """Sanitize a string to be a valid Azure Blob path segment or filename."""
    name = str(name)
    name = re.sub(r'[\x00-\x1F\x7F]', '', name)    # remove control characters
    name = re.sub(r'["\*\/:<>?\|]', '_', name)     # replace invalid chars with underscore
    name = name.strip(' .')                        # trim spaces and dots
    name = re.sub(r'_{2,}', '_', name)             # collapse underscores
    return name

def load_data_from_database(engine, query):
    """Load data from database using proper pandas-SQLAlchemy integration"""
    try:
        print("Attempting to load data using pandas read_sql...")
        df = pd.read_sql(query, con=engine)
        return df
    except Exception as e:
        print(f"Method 1 failed: {e}. Trying alternative method...")
        try:
            with engine.connect() as connection:
                df = pd.read_sql(query, con=connection.connection) 
                return df
        except Exception as e2:
            print(f"All data loading methods failed: {e2}")
            raise

def verify_upload_completion(container_client, df, sanitized_map):
    """Verify that all expected files were uploaded"""
    print("\nVerifying upload completion...")
    
    expected_files = set()
    for (pid, year), group_df in df.groupby(['Product_ID_str', 'year']):
        sanitized_pid = sanitized_map[pid]
        blob_name = f"{sanitized_pid}/{year}/business.parquet"
        expected_files.add(blob_name)
    
    print(f"Expected files count: {len(expected_files)}")
    
    # List actual files in container
    actual_files = set()
    try:
        blob_list = container_client.list_blobs()
        for blob in blob_list:
            actual_files.add(blob.name)
        print(f"Actual files count: {len(actual_files)}")
    except Exception as e:
        print(f"Error listing blobs: {e}")
        return False
    
    # Check for missing files
    missing_files = expected_files - actual_files
    if missing_files:
        print(f"Missing {len(missing_files)} files:")
        for missing in list(missing_files)[:10]:  # Show first 10 missing
            print(f"  - {missing}")
        if len(missing_files) > 10:
            print(f"  ... and {len(missing_files) - 10} more")
        return False
    else:
        print("✓ All files successfully uploaded!")
        return True

def ensure_parquet_engine():
    """Ensure a parquet engine is available for pandas to_parquet."""
    try:
        import pyarrow  # noqa: F401
        return "pyarrow"
    except ImportError:
        try:
            import fastparquet  # noqa: F401
            return "fastparquet"
        except ImportError:
            print("Error: Neither 'pyarrow' nor 'fastparquet' is installed. Please install one, e.g.:")
            print("  pip install pyarrow")
            sys.exit(1)

#----------------------MAIN------------------------------
def main():
    parquet_engine = ensure_parquet_engine()

    # Load location data from Parquet
    df = pd.read_parquet(
        'data_ingestion_sap_stavros/postgres/ct_business_forecast.parquet', columns=['product_id', 'quantity', 'run_by', 'forecast_date']
    )

    # ------------- Decoding Product_ID --------------
    print("\nSTEP 2: Decoding IDs...")
    df = decode_dataframe_ids(df, [
        {'column': 'product_id'}
    ])
    
    # Display decoding samples
    display_decoding_sample(df, 'product_id', 'product_id_decoded')
    validate_decoding_quality(df, [
        {'column': 'product_id'}
    ])

    df['Product_ID_str'] = df['product_id_decoded'].astype(str)
    
    # Extract year from forecast_date for partitioning
    df['year'] = df['forecast_date'].dt.year.astype(str)

    # ---------------- Build sanitized name map ----------------
    sanitized_map = {}
    used_names = {}
    for pid in df['Product_ID_str'].unique():
        sanitized = sanitize_blob_name(pid)
        if not sanitized:
            # Skip empty names after sanitization
            continue
        if sanitized in used_names and used_names[sanitized] != pid:
            # Resolve collision by suffix
            suffix = str(abs(hash(pid)) % 1000000)
            candidate = f"{sanitized}_{suffix}"
            while candidate in used_names and used_names[candidate] != pid:
                suffix = str(int(suffix) + 1)
                candidate = f"{sanitized}_{suffix}"
            sanitized = candidate
        used_names[sanitized] = pid
        sanitized_map[pid] = sanitized
    
    # Filter to rows with valid/sanitized product IDs
    df = df[df['Product_ID_str'].isin(sanitized_map.keys())]
    if df.empty:
        print("No rows to process after sanitization. Exiting.")
        sys.exit(0)
    
    # ---------------- Azure Blob client ----------------
    try:
        blob_service = BlobServiceClient.from_connection_string(azure_connection_string)
        container_client = blob_service.get_container_client(container_name)
        if not container_client.exists():
            container_client.create_container()
            print(f"Created container: {container_name}")
        else:
            print(f"Using existing container: {container_name}")
    except Exception as e:
        print(f"Azure connection failed: {e}")
        sys.exit(1)
    
    # ---------------- Group and upload ----------------
    # Group by both product_id and year for partitioning
    groups = df.groupby(['Product_ID_str', 'year'], sort=True)
    total_partitions = len(groups)
    print(f"Prepared to upload data for {total_partitions} partitions (product_id/year combinations).")

    def upload_product_partition(group_keys, group_df):
        try:
            pid, year = group_keys
            sanitized_pid = sanitized_map[pid]
            
            # Create blob path: {product_id}/{year}/business.parquet
            blob_name = f"{sanitized_pid}/{year}/business.parquet"

            # Prepare data for upload (remove helper columns)
            upload_df = group_df.drop(columns=['Product_ID_str', 'year'], errors='ignore')
            
            buf = BytesIO()
            upload_df.to_parquet(buf, index=False, engine=parquet_engine)
            buf.seek(0)

            container_client.upload_blob(name=blob_name, data=buf, overwrite=True)
            return True, f"{blob_name} ({len(group_df)} rows)"
        except Exception as e:
            return False, f"{pid}/{year} -> {str(e)}"

    print(f"Starting uploads for {total_partitions} partitions with {MAX_WORKERS} workers...")
    start_time = time.time()
    success_count = 0
    error_count = 0
    futures = []
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        for group_keys, group_df in groups:
            futures.append(executor.submit(upload_product_partition, group_keys, group_df))

        for i, f in enumerate(as_completed(futures), 1):
            ok, msg = f.result()
            if ok:
                success_count += 1
                if success_count % 100 == 0:  # Print progress every 100 successes
                    print(f"Successfully uploaded: {msg}")
            else:
                error_count += 1
                print(f"Error: {msg}")

            if i % 500 == 0 or i == total_partitions:
                elapsed = time.time() - start_time
                rate = i / elapsed if elapsed > 0 else 0
                print(
                    f"Processed {i}/{total_partitions} partitions | "
                    f"Success: {success_count} | Errors: {error_count} | "
                    f"Rate: {rate:.1f} files/sec | Elapsed: {elapsed:.1f}s"
                )

    # Verification
    print("\n" + "="*50)
    print("VERIFICATION")
    print("="*50)
    verification_success = verify_upload_completion(container_client, df, sanitized_map)
    
    if verification_success:
        print("\n🎉 UPLOAD COMPLETED SUCCESSFULLY!")
    else:
        print("\n⚠️  UPLOAD MAY HAVE MISSED SOME FILES!")

    elapsed = time.time() - start_time
    print("\nCompleted!")
    print(f"Total partitions: {total_partitions}")
    print(f"Successful uploads: {success_count}")
    print(f"Errors: {error_count}")
    print(f"Total time: {elapsed:.2f}s")
    if elapsed > 0:
        print(f"Average rate: {total_partitions/elapsed:.1f} files/sec")
        
    # Print summary of uploaded structure
    unique_products = df['Product_ID_str'].nunique()
    unique_years = df['year'].nunique()
    print(f"\nUpload structure summary:")
    print(f"- Unique products: {unique_products}")
    print(f"- Unique years: {unique_years}")
    print(f"- Folder pattern: {{product_id}}/{{year}}/business.parquet")

if __name__ == "__main__":
    main()