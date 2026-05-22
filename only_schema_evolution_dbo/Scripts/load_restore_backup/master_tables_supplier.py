import pyodbc
import pandas as pd
from sqlalchemy import create_engine, text
import os 
from urllib.parse import quote_plus
from datetime import datetime
import uuid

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

alchemy_conn_str = f"mssql+pyodbc:///?odbc_connect={quote_plus(conn_str)}"
engine = create_engine(alchemy_conn_str, fast_executemany=True)

tables = [
    {
        "sql": """WITH RankedSuppliers AS (
            SELECT
                TRIM(A.LIFNR) AS Supplier_ID,
                TRIM(A.Name1) AS Supplier_Name1,
                TRIM(A.Name2) AS Supplier_Name2,
                TRIM(A.Name3) AS Supplier_Name3,
                TRIM(A.Name4) AS Supplier_Name4,
                TRIM(A.KTOKK) AS Supplier_Group_ID,
                TRIM(B.TXT30) AS Supplier_Group_Name,
                CAST(NULL AS varchar(100)) AS Supplier_ESG_Compliance,
                TRIM(A.STRAS) + CASE WHEN LEN(TRIM(A.ORT01)) > 0 THEN ', ' + TRIM(A.ORT01) ELSE '' END AS Supplier_Address,
                TRIM(A.REGIO) AS Supplier_State,
                TRIM(A.LAND1) AS Supplier_Country,
                TRIM(A.PSTLZ) AS Supplier_Postal_Code,
                CONCAT(
                CASE WHEN LEN(TRIM(COALESCE(A.TELF1, ''))) > 0 THEN LEFT(TRIM(A.TELF1), 10)  ELSE '' END,
                CASE 
                    WHEN LEN(TRIM(COALESCE(A.TELF1, ''))) > 0 AND LEN(TRIM(COALESCE(A.TELFX, ''))) > 0 
                    THEN '_' 
                    ELSE '' 
                END,
                CASE WHEN LEN(TRIM(COALESCE(A.TELFX, ''))) > 0 THEN TRIM(A.TELFX) ELSE '' END
                ) AS Contact_Details,
                ROW_NUMBER() OVER (PARTITION BY TRIM(A.LIFNR)ORDER BY (SELECT NULL)
                ) AS RN
            FROM raw.LFA1 AS A
            INNER JOIN RAW.T077K AS B ON A.KTOKK = B.KTOKK
        )
        SELECT 
		Supplier_ID,
		Supplier_Name1,
		Supplier_Name2,
		Supplier_Name3,
		Supplier_Name4,
		Supplier_Group_ID,
		Supplier_Group_Name,
		Supplier_ESG_Compliance,
		Supplier_Address,
		Supplier_State,
		Supplier_Country,
		Supplier_Postal_Code,
		Contact_Details
        FROM RankedSuppliers
        WHERE RN = 1;
        """,
        "target": "SUPPLIER",
        "pk_cols": ["Supplier_ID"],
        "truncate": False
    }
]

def insert_in_chunks(df, table_name, engine, chunksize=1000):
    total_rows = len(df)
    chunks = [df[i:i + chunksize] for i in range(0, total_rows, chunksize)]
    with engine.begin() as conn:
        for i, chunk in enumerate(chunks):
            chunk.to_sql(
                table_name,
                conn,
                if_exists='append',
                index=False
            )
            print(f"Inserted chunk {i+1}/{len(chunks)} ({len(chunk)} rows)")

load_batch_id = str(uuid.uuid4())
load_date = datetime.now()

for t in tables:
    sql = t["sql"]
    target_table = t["target"]
    pk_cols = t.get("pk_cols", [])
    truncate = t.get("truncate", False)
    print(f"Loading data to {target_table}")

    with engine.begin() as conn:
        df = pd.read_sql_query(text(sql), conn)

        if truncate:
            print(f"Truncating table {target_table}...")
            conn.execute(text(f"TRUNCATE TABLE {target_table}"))

        try:
            select_cols = ", ".join(
                [f"[{c}]" for c in pk_cols] + 
                ["UpdatedAt"] + 
                [f"[{c}]" for c in df.columns if c not in pk_cols + ['LoadBatchID', 'UpdatedAt']]
            )
            existing_rows = pd.read_sql(f"SELECT {select_cols} FROM [{target_table}]", conn)
        except Exception as e:
            print(f"Failed to fetch existing rows: {e}")
            existing_rows = pd.DataFrame()

        df['LoadBatchID'] = load_batch_id

        if not existing_rows.empty and pk_cols:
            comparable_cols = [c for c in df.columns if c not in pk_cols + ['LoadBatchID', 'UpdatedAt']]
            merged = df.merge(existing_rows, on=pk_cols, how="left", suffixes=("", "_old"))
            
            updated = []
            for idx, row in merged.iterrows():
                # Check if this is a new row (no match in existing data)
                old_key_col = f"{pk_cols[0]}_old"
                if old_key_col not in row or pd.isna(row[old_key_col]):
                    updated.append(load_date)
                else:
                    # Check if any comparable columns have changed
                    changed = False
                    for col in comparable_cols:
                        old_col = f"{col}_old"
                        if old_col in row:
                            new_val = str(row.get(col, ''))
                            old_val = str(row.get(old_col, ''))
                            if new_val != old_val:
                                changed = True
                                break
                    
                    if changed:
                        updated.append(datetime.now())
                    else:
                        # Use the existing UpdatedAt value
                        updated.append(row.get("UpdatedAt_old", load_date))
            
            df['UpdatedAt'] = updated
        else:
            # No existing rows or no primary key columns - all rows are new
            df['UpdatedAt'] = load_date

        insert_in_chunks(df, target_table, engine, chunksize=500)

    print(f"Finished loading {target_table}. Rows loaded: {len(df)}")

engine.dispose()