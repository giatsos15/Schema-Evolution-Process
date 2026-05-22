import pyodbc
import os
from datetime import datetime
import uuid
import time
import threading

# ==============================
# HEARTBEAT THREAD
# ==============================
def heartbeat():
    while True:
        time.sleep(60)
        print(f"[HEARTBEAT] Demand loader running... {datetime.now()}", flush=True)

threading.Thread(target=heartbeat, daemon=True).start()

# ==============================
# DB CONNECTION
# ==============================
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

# ==============================
# METADATA
# ==============================
load_batch_id = str(uuid.uuid4())
load_date = datetime.now()

# ==============================
# SQL SOURCE
# ==============================
sql_demand = """
SELECT
    NULLIF(NULLIF(MBLNR, 'NaN'), ' ') AS Demand_ID,
    NULLIF(NULLIF(MATNR, 'NaN'), ' ') AS Product_ID,
    NULLIF(NULLIF(WERKS, 'NaN'), ' ') AS Location_ID,
    TRY_CAST(REPLACE(STOCK_QTY, ',', '.') AS DECIMAL(38,6)) AS Quantity,
    TRY_CAST(BUDAT AS DATE) AS Demand_Date,
    TRY_CAST(REPLACE(REPLACE(DMBTR_STOCK, '.', ''), ',', '.') AS DECIMAL(38,6)) AS Inventory_Consumed_Value,
    NULLIF(NULLIF(BWART, 'NaN'), ' ') AS Movement_Type
FROM raw.Demand
WHERE 
    NULLIF(NULLIF(MBLNR, 'NaN'), ' ') IS NOT NULL
    AND NULLIF(NULLIF(MATNR, 'NaN'), ' ') IS NOT NULL;
"""

# ==============================
# UTILS
# ==============================
def to_float(val):
    if val is None:
        return None
    try:
        s = str(val).replace(",", ".").strip()
        if s == "" or s.lower() == "nan":
            return None
        return float(s)
    except Exception:
        return None

def validate_row(row):
    try:
        demand_id = str(row.Demand_ID).strip() or None
        product_id = str(row.Product_ID).strip() or None
        location_id = str(row.Location_ID).strip() or None
        quantity = to_float(row.Quantity)
        demand_date = row.Demand_Date if row.Demand_Date else None
        inventory_value = to_float(row.Inventory_Consumed_Value)
        movement_type = str(row.Movement_Type).strip() if row.Movement_Type else None

        if not demand_id or not product_id or not location_id:
            return None

        return (
            demand_id,
            product_id,
            location_id,
            quantity,
            demand_date,
            inventory_value,
            movement_type,
            load_batch_id,
            load_date
        )
    except Exception as e:
        print(f"[SKIPPED ROW] {row} -> {e}", flush=True)
        return None

# ==============================
# LOAD DEMAND STREAMING
# ==============================
def load_demand_streaming():
    print("\n=== START LOADING dbo.Demand ===", flush=True)

    batch_size = 5000
    processed = 0
    inserted = 0
    skipped = 0

    columns = [
        "Demand_ID", "Product_ID", "Location_ID",
        "Quantity", "Demand_Date", "Inventory_Consumed_Value",
        "Movement_Type", "LoadBatchID", "UpdatedAt"
    ]
    col_sql = ", ".join(columns)
    placeholders = ", ".join(["?"] * len(columns))
    insert_sql = f"INSERT INTO dbo.Demand ({col_sql}) VALUES ({placeholders})"

    cn_read = pyodbc.connect(conn_str)
    cursor_read = cn_read.cursor()
    cursor_read.execute(sql_demand)

    cn_write = pyodbc.connect(conn_str, autocommit=False)
    cursor_write = cn_write.cursor()
    cursor_write.fast_executemany = True

    while True:
        chunk = cursor_read.fetchmany(batch_size)
        if not chunk:
            break

        batch = []
        for row in chunk:
            processed += 1
            clean = validate_row(row)
            if clean is None:
                skipped += 1
                continue
            batch.append(clean)

        if batch:
            try:
                cursor_write.executemany(insert_sql, batch)
                cn_write.commit()
                inserted += len(batch)
            except Exception as batch_err:
                # fallback row-by-row
                for r in batch:
                    try:
                        cursor_write.execute(insert_sql, r)
                        inserted += 1
                    except Exception as row_err:
                        print(f"[ROW ERROR] {r} -> {row_err}", flush=True)
                        skipped += 1
                cn_write.commit()

        if processed % 5000 == 0:
            print(f"Inserted {inserted:,} rows (processed {processed:,})", flush=True)

    cursor_write.close()
    cursor_read.close()
    cn_write.close()
    cn_read.close()

    print("\n=== DEMAND LOAD COMPLETE ===", flush=True)
    print(f"Processed: {processed:,}")
    print(f"Inserted:  {inserted:,}")
    print(f"Skipped:   {skipped:,}")
    print("=======================================", flush=True)

# ==============================
# RUN
# ==============================
if __name__ == "__main__":
    load_demand_streaming()
