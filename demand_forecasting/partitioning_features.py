import pandas as pd
import re
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from azure.storage.blob import BlobServiceClient
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
import os
import logging


# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Environment variables
connection_string = os.environ.get("DB_CONNECTION_STRING")
azure_connection_string = os.environ.get("AZURE_CONNECTION_STRING")
container_name = os.environ.get("AZURE_CONTAINER_NAME")

# Sanitize function for Azure blob names
def sanitize_blob_name(name):
    """Convert to string and remove invalid characters"""
    name = str(name)
    name = re.sub(r'[\x00-\x1F\x7F]', '', name)
    name = re.sub(r'["\*\/:<>?\|]', '_', name)
    name = name.strip(' .')
    name = re.sub(r'_{2,}', '_', name)
    return name

try:
    engine = create_engine(connection_string)
    with engine.connect() as conn:
        print("Database connection successful")
except OperationalError as e:
    print(f"Database connection failed: {e}")
    exit()

# Query unique product-year combinations
query = """
SELECT DISTINCT 
    Product_ID, 
    YEAR(Demand_Date) AS year 
FROM DEMAND
"""

try:
    # Method 1: Use pandas read_sql with engine (should work with proper SQLAlchemy setup)
    logger.info("Attempting to load data using pandas read_sql...")
    df = pd.read_sql(query, con=engine)
except Exception as e:
    logger.warning(f"Method 1 failed: {e}. Trying alternative method...")
    try:
        # Method 2: Use SQLAlchemy connection context
        with engine.connect() as connection:
            df = pd.read_sql(query, con=connection.connection)  # Use underlying DBAPI connection
    except Exception as e2:
        logger.error(f"All data loading methods failed: {e2}")
        raise

# Sort by Product_ID as requested
df = df.sort_values('Product_ID')

# Initialize Azure Blob client
try:
    blob_service = BlobServiceClient.from_connection_string(azure_connection_string)
    container_client = blob_service.get_container_client(container_name)
    
    # Ensure container exists
    if not container_client.exists():
        container_client.create_container()
        print(f"Created container: {container_name}")
except Exception as e:
    print(f"Azure connection failed: {e}")
    exit()

# Prepare folder paths with sanitization
folder_paths = []
for _, row in df.iterrows():
    product_id = sanitize_blob_name(row['Product_ID'])
    year = str(row['year'])
    
    # Skip empty product IDs after sanitization
    if not product_id:
        continue
        
    folder_paths.append(f"{product_id}/{year}/")

total_folders = len(folder_paths)
print(f"Prepared {total_folders} folder paths for creation")

# Function to create a single folder
def create_folder(folder_path):
    try:
        blob_client = container_client.get_blob_client(folder_path)
        blob_client.upload_blob(b"", overwrite=True)
        return (True, folder_path)
    except Exception as e:
        return (False, f"{folder_path} - {str(e)}")

# Parallel processing with ThreadPoolExecutor
MAX_WORKERS = 50  # Optimal for Azure Blob Storage
success_count = 0
error_count = 0
start_time = time.time()

print(f"\nStarting parallel folder creation with {MAX_WORKERS} workers...")
print("Progress will be updated every 1000 folders")

with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
    # Submit all tasks
    future_to_path = {executor.submit(create_folder, path): path for path in folder_paths}
    
    # Process results as they complete
    for i, future in enumerate(as_completed(future_to_path), 1):
        success, result = future.result()
        
        if success:
            success_count += 1
        else:
            error_count += 1
            # Only print errors when they occur
            print(f"Error: {result}")
        
        # Progress reporting
        if i % 1000 == 0 or i == total_folders:
            elapsed = time.time() - start_time
            rate = i / elapsed if elapsed > 0 else 0
            print(f"Processed {i}/{total_folders} folders | "
                  f"Success: {success_count} | Errors: {error_count} | "
                  f"Rate: {rate:.1f} folders/sec | "
                  f"Elapsed: {elapsed:.1f} seconds")

# Final summary
elapsed = time.time() - start_time
print("\nFolder creation completed!")
print(f"Total folders: {total_folders}")
print(f"Successful creations: {success_count}")
print(f"Errors: {error_count}")
print(f"Total time: {elapsed:.2f} seconds")
print(f"Average rate: {total_folders/elapsed:.1f} folders/sec")