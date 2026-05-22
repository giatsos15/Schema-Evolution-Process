import os
from azure.storage.blob import BlobServiceClient
import pandas as pd
from sqlalchemy import create_engine
from io import BytesIO, StringIO
import urllib
from datetime import datetime
import uuid

# ==============================
# ENVIRONMENT VARIABLES
# ==============================
AZURE_STORAGE_CONNECTION_STRING = os.environ["AZURE_CONNECTION_STRING"]

DB_SERVER = os.environ["DB_SERVER"]
DB_DATABASE = os.environ["DB_DATABASE"]
DB_USER = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]
DB_DRIVER = os.environ.get("DB_DRIVER", "ODBC Driver 17 for SQL Server")

container_name = os.environ["CONTAINER_NAME"]
input_prefix = "transactional_tables/replenishment_shipments_raw/"
csv_prefix = "transactional_tables/replenishment_shipments_raw/"

# ==============================
# SQL ENGINE (FAST EXECUTION)
# ==============================
odbc_str = (
    f"DRIVER={{{DB_DRIVER}}};"
    f"SERVER=tcp:{DB_SERVER};"
    f"DATABASE={DB_DATABASE};"
    f"UID={DB_USER};"
    f"PWD={DB_PASSWORD};"
    f"Encrypt=yes;"
    f"TrustServerCertificate=yes;"
    f"Connection Timeout=30;"
)
params = urllib.parse.quote_plus(odbc_str)
engine = create_engine(
    f"mssql+pyodbc:///?odbc_connect={params}", 
    fast_executemany=True
)

# ==============================
# AZURE CLIENTS
# ==============================
blob_service_client = BlobServiceClient.from_connection_string(AZURE_STORAGE_CONNECTION_STRING)
container_client = blob_service_client.get_container_client(container_name)

# ==============================
# LOAD METADATA
# ==============================
load_batch_id = str(uuid.uuid4())
load_date = datetime.now()

# ==============================
# HELPER FUNCTIONS
# ==============================

def convert_id_to_str(df, columns):
    """Fix IDs: ensure strings, remove scientific notation."""
    for col in columns:
        if col in df.columns:
            df[col] = df[col].astype(str).str.replace(r"\.0$", "", regex=True)
    return df

# ==============================
# XLSX → CSV PROCESSING
# ==============================

def process_xlsx_to_csv(blob, idx):
    print(f"[INFO] Reading XLSX: {blob.name}")
    try:
        blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob.name)
        excel_bytes = blob_client.download_blob().readall()

        # Read raw Excel (no headers)
        df_raw = pd.read_excel(BytesIO(excel_bytes), header=None)

        # We know the header row is line 11 (index 11)
        header_row = 11
        df = pd.read_excel(BytesIO(excel_bytes), header=header_row)
        df = df.dropna(how="all")
        df = df.reset_index(drop=True)

        # Column mapping
        column_map = {
            'ΕγγρΥλικού': 'MBLNR',
            'Υλικό': 'MATNR',
            'Εγκ.': 'WERKS',
            'Ποσότητα': 'STOCK_QTY',
            'Ημερ.Καταχ': 'BUDAT',
            'Ποσό σε ΤΝ': 'DMBTR_STOCK',
            'ΤΚν': 'BWART'
        }

        # Keep only mapped columns
        existing_cols = {src: tgt for src, tgt in column_map.items() if src in df.columns}
        df = df[list(existing_cols.keys())].rename(columns=existing_cols)

        # Clean empty rows
        df = df.dropna(how='all')
        df = df[~(df == '').all(axis=1)]
        df = df.reset_index(drop=True)

        if df.empty:
            print(f"[SKIP] {blob.name} → no usable rows after cleaning")
            return None

        # Fix ID formatting
        df = convert_id_to_str(df, ['MATNR', 'MBLNR'])

        # Output CSV
        output_blob_name = f"{csv_prefix}replenishment_shipments_{idx}.csv"
        csv_buffer = BytesIO()
        df.to_csv(csv_buffer, index=False, encoding='utf-8-sig')
        csv_buffer.seek(0)

        # Upload CSV
        out_blob_client = blob_service_client.get_blob_client(container=container_name, blob=output_blob_name)
        out_blob_client.upload_blob(csv_buffer, overwrite=True)

        print(f"[xlsx->csv] Uploaded {output_blob_name}")
        return output_blob_name

    except Exception as e:
        print(f"[ERROR XLSX] {blob.name}: {e}")
        return None


# ==============================
# CSV → SQL LOADING
# ==============================

def load_csv_to_sql(blob_name):
    print(f"[INFO] Loading CSV: {blob_name}")

    blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
    try:
        csv_bytes = blob_client.download_blob().readall()
        df = pd.read_csv(StringIO(csv_bytes.decode("utf-8-sig")), dtype=str)

        if df.empty:
            print(f"[SKIP] {blob_name}: empty dataframe")
            return False

        # Fix date
        if "BUDAT" in df.columns:
            df["BUDAT"] = pd.to_datetime(df["BUDAT"], dayfirst=True, errors="coerce").dt.date

        # Fix IDs
        df = convert_id_to_str(df, ["MATNR", "MBLNR"])

        # Metadata
        df["LoadBatchID"] = load_batch_id
        df["UpdatedAt"] = load_date
        df = df.drop(df[df['MBLNR'] == 'ΕγγρΥλικού'].index)
        # Load into DB
        df.to_sql("Replenishment_shipments", con=engine, schema="RAW", if_exists="append", index=False)

        print(f"[csv->db] Loaded {blob_name} into RAW.Replenishment_shipments")

        # Clean up
        blob_client.delete_blob()
        print(f"[cleanup] Deleted CSV blob {blob_name}")

        return True

    except Exception as e:
        print(f"[ERROR CSV->DB] {blob_name}: {e}")
        return False


# ==============================
# MAIN PROCESS
# ==============================

print("\n=== REPLENISHMENT SHIPMENTS INGESTION START ===\n")

xlsx_blobs = [
    b for b in container_client.list_blobs(name_starts_with=input_prefix)
    if b.name.lower().endswith(".xlsx")
]

print(f"XLSX files found: {len(xlsx_blobs)}")

csv_output_files = []
for idx, blob in enumerate(xlsx_blobs, start=1):
    csv_file = process_xlsx_to_csv(blob, idx)
    if csv_file:
        csv_output_files.append(csv_file)

print(f"CSV files generated: {len(csv_output_files)}")

# Load all CSVs into SQL
csv_blobs = [
    b.name for b in container_client.list_blobs(name_starts_with=csv_prefix)
    if b.name.lower().endswith(".csv")
]

success, fail = 0, 0
for csv_blob in csv_blobs:
    if load_csv_to_sql(csv_blob):
        success += 1
    else:
        fail += 1

print("\n=== REPLENISHMENT SHIPMENTS INGESTION COMPLETE ===")
print(f"XLSX processed: {len(xlsx_blobs)}")
print(f"CSV written: {len(csv_output_files)}")
print(f"DB loads succeeded: {success}")
print(f"DB loads failed: {fail}")
