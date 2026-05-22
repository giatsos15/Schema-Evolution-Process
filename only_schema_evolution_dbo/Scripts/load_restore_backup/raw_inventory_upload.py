import os
from azure.storage.blob import BlobServiceClient
import pandas as pd
from sqlalchemy import create_engine
from io import BytesIO, StringIO
import urllib
from datetime import datetime
import uuid
import re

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
input_prefix = "transactional_tables/inventory_raw/"
csv_prefix = "transactional_tables/inventory_raw/"

# Process only years between MIN and MAX (inclusive)
MIN_YEAR_TO_PROCESS = int(os.environ.get("MIN_YEAR_TO_PROCESS", "2024"))
MAX_YEAR_TO_PROCESS = int(os.environ.get("MAX_YEAR_TO_PROCESS", "2025"))

# ==============================
# SQL ENGINE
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
engine = create_engine(f"mssql+pyodbc:///?odbc_connect={params}", fast_executemany=True)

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

def clean_numeric(series):
    """Converts strings like '1.234,56' → 1234.56"""
    return pd.to_numeric(
        series.astype(str)
              .str.replace(".", "", regex=False)
              .str.replace(",", ".", regex=False),
        errors="coerce"
    )

def convert_ids(df, columns):
    """Remove .0 and enforce string formatting"""
    for col in columns:
        if col in df.columns:
            df[col] = df[col].astype(str).str.replace(r"\.0$", "", regex=True)
    return df

def extract_year_from_path(blob_name):
    """
    Extracts year from folder names like 05_2025 or 12_2023.
    Returns the year as int or None if not matched.
    """
    match = re.search(r"/\d{2}_(\d{4})/", blob_name)
    if match:
        return int(match.group(1))
    return None

# ==============================
# HEADER AUTO-DETECTION
# ==============================

def load_inventory_excel(blob):
    blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob.name)
    excel_bytes = blob_client.download_blob().readall()

    df_raw = pd.read_excel(BytesIO(excel_bytes), header=None)

    header_row = None
    for i in range(len(df_raw)):
        row = df_raw.iloc[i].astype(str).str.contains("Υλικό", na=False)
        if row.any():
            header_row = i
            break

    if header_row is None:
        print(f"[WARN] No header found in {blob.name}, skipping.")
        return None

    df = pd.read_excel(BytesIO(excel_bytes), header=header_row)
    df = df.drop(index=range(0, header_row), errors='ignore')
    df = df.dropna(how="all").reset_index(drop=True)

    return df

# ==============================
# COLUMN MAPPING
# ==============================
COLUMN_MAP = {
    "Υλικό": "MATNR",
    "Εγκατάσταση": "WERKS",
    "Συνολικό απόθεμα": "LBKUM",
    "Συνολική αξία": "SALK3",
    "Τύπος Αποτίμησης": "BWTAR",
}

# ==============================
# XLSX → CSV PROCESSOR
# ==============================

def process_xlsx_to_csv(blob, idx):
    try:
        df = load_inventory_excel(blob)
        if df is None or df.empty:
            print(f"[SKIP] {blob.name}: no usable rows.")
            return None

        actual_map = {src: tgt for src, tgt in COLUMN_MAP.items() if src in df.columns}
        df = df[list(actual_map.keys())].rename(columns=actual_map)

        df = convert_ids(df, ["MATNR", "WERKS"])

        output_blob_name = f"{csv_prefix}inventory_{idx}.csv"
        csv_buffer = BytesIO()
        df.to_csv(csv_buffer, index=False, encoding="utf-8-sig")
        csv_buffer.seek(0)

        blob_service_client.get_blob_client(container=container_name, blob=output_blob_name)\
                           .upload_blob(csv_buffer, overwrite=True)

        print(f"[xlsx->csv] Uploaded {output_blob_name}")
        return output_blob_name

    except Exception as e:
        print(f"[ERROR XLSX] {blob.name}: {e}")
        return None

# ==============================
# CSV → SQL LOADER
# ==============================

def load_csv_to_sql(blob_name):
    blob_client = blob_service_client.get_blob_client(container=container_name, blob=blob_name)
    try:
        csv_bytes = blob_client.download_blob().readall()
        df = pd.read_csv(StringIO(csv_bytes.decode("utf-8-sig")), dtype=str)

        if df.empty:
            print(f"[SKIP] {blob_name}: empty dataframe")
            return False

        if "LBKUM" in df.columns:
            df["LBKUM"] = clean_numeric(df["LBKUM"])

        if "SALK3" in df.columns:
            df["SALK3"] = clean_numeric(df["SALK3"])

        df["LoadBatchID"] = load_batch_id
        df["UpdatedAt"] = load_date
        df = df.drop(df[df['MATNR'] == 'Υλικό'].index)
        df = df.dropna(subset=['MATNR'])

        df.to_sql("Inventory", con=engine, schema="raw", if_exists="append", index=False)

        print(f"[csv->db] Loaded {blob_name}")

        blob_client.delete_blob()
        print(f"[cleanup] Deleted {blob_name}")

        return True

    except Exception as e:
        print(f"[ERROR CSV->DB] {blob_name}: {e}")
        return False

# ==============================
# MAIN PROCESS
# ==============================

print("\n=== INVENTORY INGESTION START ===\n")
print(f"Processing years from {MIN_YEAR_TO_PROCESS} to {MAX_YEAR_TO_PROCESS}\n")

xlsx_blobs = []
for b in container_client.list_blobs(name_starts_with=input_prefix):

    if not b.name.lower().endswith(".xlsx"):
        continue

    year = extract_year_from_path(b.name)
    if year is None:
        print(f"[WARN] No year detected in path: {b.name}, skipping.")
        continue

    if MIN_YEAR_TO_PROCESS <= year <= MAX_YEAR_TO_PROCESS:
        xlsx_blobs.append(b)
    else:
        print(f"[SKIP] {b.name} (year {year} not in range {MIN_YEAR_TO_PROCESS}-{MAX_YEAR_TO_PROCESS})")

print(f"\nXLSX files to process: {len(xlsx_blobs)}\n")

csv_files = []
for idx, blob in enumerate(xlsx_blobs, start=1):
    result = process_xlsx_to_csv(blob, idx)
    if result:
        csv_files.append(result)

print(f"CSV files generated: {len(csv_files)}")

success, fail = 0, 0

csv_blobs = [
    b.name for b in container_client.list_blobs(name_starts_with=csv_prefix)
    if b.name.lower().endswith(".csv")
]

for blob_name in csv_blobs:
    if load_csv_to_sql(blob_name):
        success += 1
    else:
        fail += 1

print("\n=== INVENTORY INGESTION COMPLETED ===")
print(f"XLSX processed: {len(xlsx_blobs)}")
print(f"CSV written: {len(csv_files)}")
print(f"Successful DB loads: {success}")
print(f"Failed DB loads: {fail}")
