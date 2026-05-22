import pyodbc
import os
from datetime import datetime
import uuid
import time
import threading

# ======================================================
# HEARTBEAT (prevents Azure DevOps idle timeout)
# ======================================================
def heartbeat():
    while True:
        time.sleep(60)
        print(f"[HEARTBEAT] Replenishment loader running... {datetime.now()}", flush=True)

threading.Thread(target=heartbeat, daemon=True).start()

# ======================================================
# DB CONNECTIONS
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

# ======================================================
# SOURCE SQL
# ======================================================
sql = """
SELECT
    NULLIF(NULLIF(MBLNR, 'NaN'), ' ') AS ReplShipment_ID,
    NULLIF(NULLIF(MATNR, 'NaN'), ' ') AS Product_ID,
    NULLIF(NULLIF(WERKS, 'NaN'), ' ') AS Location_ID,
    TRY_CAST(REPLACE(STOCK_QTY, ',', '.') AS DECIMAL(38, 6)) AS Quantity,
    TRY_CAST(BUDAT AS DATE) AS Delivery_Date,
    TRY_CAST(REPLACE(REPLACE(DMBTR_STOCK, '.', ''), ',', '.') AS DECIMAL(38, 6)) AS Inventory_Transfer_Value,
    NULLIF(NULLIF(BWART, 'NaN'), ' ') AS Movement_Type
FROM raw.Replenishment_shipments
WHERE 
    NULLIF(NULLIF(MBLNR, 'NaN'), ' ') IS NOT NULL
    AND NULLIF(NULLIF(MATNR, 'NaN'), ' ') IS NOT NULL;
"""

# ======================================================
# VALIDATE / CLEAN ROW
# ======================================================
def to_float(val):
    if val is None:
        return None
    try:
        s = str(val).replace(",", ".")
        return float(s)
    except:
        return None

def validate_row(row):
    try:
        return (
            str(row.ReplShipment_ID).strip(),
            str(row.Product_ID).strip(),
            str(row.Location_ID).strip(),
            to_float(row.Quantity),
            row.Delivery_Date,
            to_float(row.Inventory_Transfer_Value),
            str(row.Movement_Type).strip() if row.Movement_Type else None,
            load_batch_id,
            load_date
        )
    except Exception as e:
        print(f"[SKIPPED ROW] {row} -> {e}", flush=True)
        return None

# ======================================================
# STREAMING BATCH INSERT
# ======================================================
def load_replenishment_streaming():
    print("\n=== START LOADING dbo.REPLENISHMENT_SHIPMENTS ===", flush=True)

    batch_size = 5000
    processed = 0
    inserted = 0
    skipped = 0

    target_table = "dbo.REPLENISHMENT_SHIPMENTS"
    columns = [
        "ReplShipment_ID", "Product_ID", "Location_ID",
        "Quantity", "Delivery_Date", "Inventory_Transfer_Value",
        "Movement_Type", "LoadBatchID", "UpdatedAt"
    ]
    col_sql = ", ".join(columns)
    placeholders = ", ".join(["?"] * len(columns))
    insert_sql = f"INSERT INTO {target_table} ({col_sql}) VALUES ({placeholders})"

    cn_read = pyodbc.connect(conn_str)
    cursor_read = cn_read.cursor()
    cursor_read.execute(sql)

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
                # fallback row-by-row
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

    # flush remaining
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

    print("\n=== REPLENISHMENT LOAD COMPLETE ===", flush=True)
    print(f"Processed: {processed:,}")
    print(f"Inserted:  {inserted:,}")
    print(f"Skipped:   {skipped:,}")
    print("=======================================", flush=True)

# ======================================================
# RUN
# ======================================================
if __name__ == "__main__":
    load_replenishment_streaming()
