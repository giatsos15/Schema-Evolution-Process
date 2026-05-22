import pyodbc
import os
from datetime import datetime
import uuid
import time
import threading

# ======================================================
# HEARTBEAT
# ======================================================
def heartbeat():
    while True:
        time.sleep(60)
        print(f"[HEARTBEAT] Inventory loader running... {datetime.now()}", flush=True)

threading.Thread(target=heartbeat, daemon=True).start()


# ======================================================
# DB CONNECTION
# ======================================================
DB_SERVER = os.environ["DB_SERVER"]
DB_DATABASE = os.environ["DB_DATABASE"]
DB_DRIVER = os.environ.get("DB_DRIVER", "ODBC Driver 17 for SQL Server")
DB_USER = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]

conn_str = (
    f"DRIVER={{{DB_DRIVER}}};"
    f"SERVER={DB_SERVER};"
    f"DATABASE={DB_DATABASE};"
    f"UID={DB_USER};"
    f"PWD={DB_PASSWORD};"
    f"TrustServerCertificate=yes;"
)


# ======================================================
# METADATA
# ======================================================
load_batch_id = str(uuid.uuid4())
load_date = datetime.now()

# SQL DECIMAL(18,2) max allowed integer part:
MAX_DECIMAL = 999999999999999.99   # 15 digits + 2 decimals


# ======================================================
# INVENTORY SQL
# ======================================================
sql_inventory = """
SELECT 
    NULLIF(NULLIF(MATNR, 'NaN'), ' ') AS Product_ID,
    NULLIF(NULLIF(WERKS, 'NaN'), ' ') AS Location_ID,
    LBKUM AS Current_Stock,
    NULLIF(NULLIF(BWTAR, 'NaN'), ' ') AS Category,
    SALK3 AS Inventory_Value
FROM raw.Inventory
WHERE 
    NULLIF(NULLIF(MATNR, 'NaN'), ' ') IS NOT NULL
    AND NULLIF(NULLIF(WERKS, 'NaN'), ' ') IS NOT NULL;
"""


# ======================================================
# SANITIZERS
# ======================================================
def to_float(val):
    """Convert to float if possible."""
    if val is None:
        return None
    try:
        return float(str(val).replace(",", ".").strip())
    except:
        return None


def clean_category(cat):
    """Fix invalid category values such as Γ."""
    if cat is None:
        return None
    c = str(cat).strip()
    if c in ("Γ", "NaN", "", " "):
        return None
    return c


def round_and_cap(val):
    """Round values and cap to DECIMAL(18,2) safe range."""
    if val is None:
        return None
    try:
        f = float(val)

        # Round to 2 decimals
        f = round(f, 2)

        # Cap if too large
        if abs(f) > MAX_DECIMAL:
            print(f"[CAPPED] {val} → {MAX_DECIMAL}", flush=True)
            return MAX_DECIMAL

        return f
    except:
        return None


# ======================================================
# VALIDATE ROW
# ======================================================
def validate_row(row):
    try:
        product_id = str(row.Product_ID).strip()
        location_id = str(row.Location_ID).strip()

        current_stock = round_and_cap(to_float(row.Current_Stock))
        inventory_value = round_and_cap(to_float(row.Inventory_Value))
        category = clean_category(row.Category)

        return (
            product_id,
            location_id,
            current_stock,
            category,
            inventory_value,
            load_batch_id,
            load_date,
        )
    except Exception as e:
        print(f"[SKIPPED ROW] {row} -> {e}", flush=True)
        return None


# ======================================================
# BATCH INSERT
# ======================================================
def load_inventory_streaming():
    print("\n=== START LOADING dbo.Inventory ===", flush=True)

    batch_size = 5000
    processed = 0
    inserted = 0
    skipped = 0

    target_table = "dbo.Inventory"
    columns = [
        "Product_ID", "Location_ID",
        "Current_Stock", "Category", "Inventory_Value",
        "LoadBatchID", "UpdatedAt"
    ]
    col_sql = ", ".join(columns)
    placeholders = ", ".join(["?"] * len(columns))
    insert_sql = f"INSERT INTO {target_table} ({col_sql}) VALUES ({placeholders})"

    cn_read = pyodbc.connect(conn_str)
    cursor_read = cn_read.cursor()
    cursor_read.execute(sql_inventory)

    cn_write = pyodbc.connect(conn_str)
    cn_write.autocommit = False
    cursor_write = cn_write.cursor()
    cursor_write.fast_executemany = True

    batch = []

    for row in cursor_read:
        processed += 1
        clean = validate_row(row)

        if clean is None:
            skipped += 1
            continue

        batch.append(clean)

        if len(batch) >= batch_size:
            try:
                cursor_write.executemany(insert_sql, batch)
                cn_write.commit()
                inserted += len(batch)
            except Exception as batch_err:
                print(f"[BATCH ERROR] {batch_err}", flush=True)
                # fallback to row-by-row
                for r in batch:
                    try:
                        cursor_write.execute(insert_sql, r)
                        inserted += 1
                    except Exception as row_err:
                        print(f"[ROW ERROR] {r} -> {row_err}", flush=True)
                        skipped += 1
                cn_write.commit()

            batch = []

        if processed % 5000 == 0:
            print(f"Inserted {inserted:,} rows (processed {processed:,})", flush=True)

    # Remaining batch
    if batch:
        try:
            cursor_write.executemany(insert_sql, batch)
            cn_write.commit()
            inserted += len(batch)
        except:
            for r in batch:
                try:
                    cursor_write.execute(insert_sql, r)
                    inserted += 1
                except:
                    skipped += 1
            cn_write.commit()

    cursor_write.close()
    cursor_read.close()
    cn_write.close()
    cn_read.close()

    print("\n=== INVENTORY LOAD COMPLETE ===", flush=True)
    print(f"Processed: {processed:,}")
    print(f"Inserted:  {inserted:,}")
    print(f"Skipped:   {skipped:,}")
    print("=======================================", flush=True)


# ======================================================
# RUN
# ======================================================
if __name__ == "__main__":
    load_inventory_streaming()
