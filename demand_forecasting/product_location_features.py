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

# Create SQL engine and Blob service client
engine = create_engine(connection_string)
blob_service_client = BlobServiceClient.from_connection_string(azure_connection_string)
container_name = 'productlocation'

MAX_WORKERS = 50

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
    try:
        engine = create_engine(connection_string)
        with engine.connect() as conn:
            print("Database connection successful")
    except OperationalError as e:
        print(f"Database connection failed: {e}")
        sys.exit(1)
    # ---------------- Load data ----------------
    try:
        print("Loading data from PRODUCT_LOCATION table...")
        df = load_data_from_database(engine, "SELECT * FROM PRODUCT_LOCATION")
        print(f"Loaded {len(df)} rows from PRODUCT_LOCATION")
    except Exception as e:
        print(f"Query failed: {e}")
        sys.exit(1)
    if 'Product_ID' not in df.columns:
        print("Error: PRODUCT_LOCATION must have a 'Product_ID' column.")
        sys.exit(1)
    # Prepare product ID strings
    df['Product_ID_str'] = df['Product_ID'].astype(str)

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
    groups = df.groupby('Product_ID_str', sort=True)
    total_products = len(groups)
    print(f"Prepared to upload data for {total_products} products.")

    def upload_product(pid, group_df):
        try:
            sanitized = sanitized_map[pid]
            file_name = f"{sanitized}.parquet"
            blob_name = f"{sanitized}/{file_name}"  # virtual folder per product

            buf = BytesIO()
            group_df.drop(columns=['Product_ID_str'], errors='ignore').to_parquet(
                buf, index=False, engine=parquet_engine
            )
            buf.seek(0)

            container_client.upload_blob(name=blob_name, data=buf, overwrite=True)
            return True, f"{blob_name} ({len(group_df)} rows)"
        except Exception as e:
            return False, f"{pid} -> {str(e)}"
    print(f"Starting uploads for {total_products} products with {MAX_WORKERS} workers...")
    start_time = time.time()
    success_count = 0
    error_count = 0
    futures = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        for pid, group_df in groups:
            futures.append(executor.submit(upload_product, pid, group_df))

        for i, f in enumerate(as_completed(futures), 1):
            ok, msg = f.result()
            if ok:
                success_count += 1
            else:
                error_count += 1
                print(f"Error: {msg}")

            if i % 500 == 0 or i == total_products:
                elapsed = time.time() - start_time
                rate = i / elapsed if elapsed > 0 else 0
                print(
                    f"Processed {i}/{total_products} products | "
                    f"Success: {success_count} | Errors: {error_count} | "
                    f"Rate: {rate:.1f} files/sec | Elapsed: {elapsed:.1f}s"
                )
    elapsed = time.time() - start_time
    print("\nCompleted!")
    print(f"Total products: {total_products}")
    print(f"Successful uploads: {success_count}")
    print(f"Errors: {error_count}")
    print(f"Total time: {elapsed:.2f}s")
    if elapsed > 0:
        print(f"Average rate: {total_products/elapsed:.1f} files/sec")

if __name__ == "__main__":
    main()