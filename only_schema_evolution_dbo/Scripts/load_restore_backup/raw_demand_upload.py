import os
from azure.storage.blob import BlobServiceClient
import pandas as pd
from sqlalchemy import create_engine
from io import BytesIO, StringIO
import urllib
from datetime import datetime, timezone
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

# -------------------------------------------------------------------
# CONFIG
# -------------------------------------------------------------------
AZURE_STORAGE_CONNECTION_STRING = os.environ["AZURE_CONNECTION_STRING"]
DB_SERVER = os.environ["DB_SERVER"]
DB_DATABASE = os.environ["DB_DATABASE"]
DB_USER = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]
DB_DRIVER = os.environ.get("DB_DRIVER", "ODBC Driver 17 for SQL Server")

container_name = os.environ["CONTAINER_NAME"]
input_prefix = "transactional_tables/demand_raw/"
csv_prefix = "transactional_tables/demand_raw/"

# -------------------------------------------------------------------
# DB CONNECTION
# -------------------------------------------------------------------
conn_str = (
    f"DRIVER={{{DB_DRIVER}}};"
    f"SERVER=tcp:{DB_SERVER};"
    f"DATABASE={DB_DATABASE};"
    f"UID={DB_USER};"
    f"PWD={DB_PASSWORD};"
    f"Encrypt=yes;"
    f"TrustServerCertificate=yes;"
    f"Connection Timeout=30;"
)
params = urllib.parse.quote_plus(conn_str)
engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)


# -------------------------------------------------------------------
# BLOB CLIENT
# -------------------------------------------------------------------
blob_service_client = BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)
container_client = blob_service_client.get_container_client(container_name)

# -------------------------------------------------------------------
# HELPERS
# -------------------------------------------------------------------
def clean_numeric_column(series):
    return pd.to_numeric(series.astype(str).str.replace(",", "."), errors="coerce")

def validate_string_length(df, col, max_len):
    """Truncate strings to max length and ensure string type."""
    if col in df.columns:
        # Convert to string first (handles numbers, None, etc.)
        df[col] = df[col].astype(str)
        # Handle NaN and None
        df[col] = df[col].replace(['nan', 'None', 'NULL', ''], '')
        # Truncate
        df[col] = df[col].str.slice(0, max_len)
        # Remove empty rows
        df = df[df[col].str.len() > 0]
    return df

load_batch_id = str(uuid.uuid4())
load_date = datetime.now(timezone.utc)

# -------------------------------------------------------------------
# PROCESS XLSX → CSV
# -------------------------------------------------------------------
def process_xlsx_to_csv(blob_name, idx):
    try:
        blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
        excel_bytes = blob_client.download_blob().readall()

        df = pd.read_excel(BytesIO(excel_bytes), header=None)
        df = df.drop(columns=0)
        df = df.iloc[11:].reset_index(drop=True)

        # Set header row
        df.columns = df.iloc[0]
        df = df[1:].reset_index(drop=True)

        # Rename expected columns
        column_map = {
            'Εγκ.': 'Werks',
            'Υλικό': 'Matnr',
            'Ημερ.Καταχ': 'Budat',
            'ΤΚν': 'Bwart',
            'ΕγγρΥλικού': 'Mblnr',
            'Ποσότητα': 'Stock_Qty',
            'Ποσό σε ΤΝ': 'Dmbtr_Stock'
        }
        df = df.rename(columns=column_map)

        # Keep only columns mapped
        keep_cols = [v for v in column_map.values() if v in df.columns]
        df = df[keep_cols]

        # Remove header-like rows containing Greek words
        mask = df.apply(lambda r: r.astype(str).str.contains("|".join(column_map.keys())).any(), axis=1)
        df = df[~mask]

        # Remove empty rows
        df = df.dropna(how="all")
        df = df[~(df == "").all(axis=1)]
        df = df.reset_index(drop=True)

        # -----------------------------------------
        # VALIDATION TO AVOID SQL TRUNCATION
        # -----------------------------------------
        df = validate_string_length(df, "Werks", 4)
        df = validate_string_length(df, "Matnr", 18)
        df = validate_string_length(df, "Mblnr", 10)
        df = validate_string_length(df, "Bwart", 3)

        if df.empty:
            print(f"SKIP: {blob_name} produced an empty cleaned DataFrame.")
            return None

        # Save CSV
        out_name = f"{csv_prefix}demand_{idx}.csv"
        csv_buffer = BytesIO()
        df.to_csv(csv_buffer, index=False, encoding="utf-8-sig")
        csv_buffer.seek(0)

        out_blob_client = blob_service_client.get_blob_client(container=container_name, blob=out_name)
        out_blob_client.upload_blob(csv_buffer, overwrite=True)

        print(f"[xlsx→csv] {blob_name} → {out_name} ({len(df)} rows)")
        return out_name

    except Exception as e:
        print(f"[ERROR XLSX] {blob_name}: {e}")
        return None

# -------------------------------------------------------------------
# LOAD CSV INTO DATABASE (FIXED VERSION)
# -------------------------------------------------------------------

def clean_and_load_csv_blob(blob_name):
    """Load CSV to database with proper string type enforcement and naive timestamps."""
    try:
        blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
        csv_bytes = blob_client.download_blob().readall()
        
        print(f"[DEBUG] Reading CSV: {blob_name}")
        
        # Read CSV with ALL string dtypes to prevent numeric conversion
        df = pd.read_csv(
            StringIO(csv_bytes.decode("utf-8-sig")), 
            dtype=str,  # Read EVERYTHING as string initially
            na_values=['', 'NULL', 'None', 'NaN', 'nan'],
            keep_default_na=False
        )

        if df.empty:
            print(f"[EMPTY CSV] {blob_name}, skipping.")
            return False

        print(f"[DEBUG] Initial DataFrame shape: {df.shape}")

        # Validate string lengths for key columns
        df = validate_string_length(df, "Werks", 4)
        df = validate_string_length(df, "Matnr", 18)
        df = validate_string_length(df, "Mblnr", 10)
        df = validate_string_length(df, "Bwart", 3)

        # Convert all columns to string to match nvarchar schema
        for col in ["Werks", "Matnr", "Budat", "Bwart", "Mblnr", "Stock_Qty", "Dmbtr_Stock"]:
            if col in df.columns:
                df[col] = df[col].astype(str).replace(['nan', 'None', 'NULL'], '')

        # Handle Budat (date column) as string since DB expects nvarchar
        if "Budat" in df.columns:
            df["Budat"] = df["Budat"].apply(lambda x: x if x != 'NaT' else '')

        # Add metadata
        df["LoadBatchID"] = load_batch_id
        df["UpdatedAt"] = load_date  # Keep as datetime for DB datetime column

        # Ensure no timezone-aware columns remain
        for col in df.select_dtypes(include=['datetimetz']).columns:
            df[col] = df[col].dt.tz_convert('UTC').dt.tz_localize(None)

        if df.empty:
            print(f"[SKIP] {blob_name}: No valid rows after cleaning")
            return False

        print(f"[DEBUG] Final DataFrame shape: {df.shape}")
        print(f"[DEBUG] Column dtypes:")
        for col in df.columns:
            sample_value = df[col].iloc[0] if len(df) > 0 else "N/A"
            print(f"  {col}: {df[col].dtype} -> sample: {sample_value}")

        # Load into SQL with chunksize for stability
        df.to_sql(
            "Demand", 
            con=engine, 
            schema="raw", 
            if_exists="append", 
            index=False,
            chunksize=1000
        )

        print(f"✅ [SUCCESS] Loaded {blob_name} ({len(df)} rows)")

        # Delete blob after successful load
        blob_client.delete_blob()
        print(f"[cleanup] Deleted {blob_name}")
        return True

    except Exception as e:
        print(f"❌ [ERROR CSV→DB] {blob_name}: {e}")
        
        if 'df' in locals():
            print(f"[DEBUG] DataFrame info:")
            print(f"  Shape: {df.shape}")
            print(f"  Columns: {list(df.columns)}")
            print(f"  Dtypes: {df.dtypes.to_dict()}")
            if len(df) > 0:
                print("[DEBUG] First row sample:")
                for col in df.columns:
                    print(f"    {col}: {df[col].iloc[0]} (type: {type(df[col].iloc[0])})")
        
        return False


# -------------------------------------------------------------------
# MAIN EXECUTION - PARALLEL XLSX, SEQUENTIAL DB
# -------------------------------------------------------------------

print("Listing blobs...")
all_blobs = list(container_client.list_blobs(name_starts_with=input_prefix))
xlsx_blobs = [b.name for b in all_blobs if b.name.lower().endswith(".xlsx")]

print(f"Found {len(xlsx_blobs)} .xlsx files.")

# PHASE 1: Parallel XLSX → CSV conversion
print("\n=== PHASE 1: Converting XLSX to CSV (Parallel) ===")
csv_results = []
with ThreadPoolExecutor(max_workers=8) as executor:
    futures = {executor.submit(process_xlsx_to_csv, blob, i): blob for i, blob in enumerate(xlsx_blobs, 1)}
    for future in as_completed(futures):
        result = future.result()
        if result:
            csv_results.append(result)

print(f"Generated {len(csv_results)} CSV files.")

# PHASE 2: Sequential CSV → Database loading (FIXED)
print("\n=== PHASE 2: Loading CSVs to Database (Sequential for Reliability) ===")
load_success = 0
load_fail = 0

# Optional: Test with first file only for debugging
# if csv_results:
#     csv_results = [csv_results[0]]

for i, csv_blob in enumerate(csv_results, 1):
    print(f"\n[{i}/{len(csv_results)}] Processing {csv_blob}...")
    if clean_and_load_csv_blob(csv_blob):
        load_success += 1
    else:
        load_fail += 1

print("\n===========================================================")
print("PROCESS COMPLETED")
print(f"XLSX files processed: {len(xlsx_blobs)}")
print(f"CSV files generated: {len(csv_results)}")
print(f"Successful database loads: {load_success}")
print(f"Failed database loads: {load_fail}")
print("===========================================================")