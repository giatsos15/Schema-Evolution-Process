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

alchemy_conn_str = f"mssql+pyodbc:///?odbc_connect={conn_str.replace(' ', '%20')}"

engine = create_engine(alchemy_conn_str)

tables = [
    {
        "sql": """WITH RankedProductLocation AS (
            SELECT
                CONCAT(
                    TRIM(CAST(CAST(A.MATNR AS bigint) AS varchar)),
                    '_',
                    TRIM(A.WERKS)
                ) AS Product_Location_ID,
                TRIM(CAST(CAST(A.MATNR AS bigint) AS varchar)) AS Product_ID,
                TRIM(A.WERKS) AS Location_ID,
                TRIM(B.VPRSV) AS Price_Control,
                TRY_CAST(B.VERPR AS DECIMAL(20,5)) AS Moving_Price,
                TRY_CAST(B.STPRS AS DECIMAL(20,5)) AS Standard_Price,
                TRY_CAST(B.PEINH AS DECIMAL(20,5)) AS Price_Unit,
                TRIM(D.WAERS) AS Currency,
                TRY_CAST(REPLACE(LTRIM(RTRIM(A.EISBE)), ',', '.') AS DECIMAL(20,5)) AS Safety_Stock,
                TRY_CAST(REPLACE(LTRIM(RTRIM(A.MINBE)), ',', '.') AS DECIMAL(20,5)) AS Reorder_Point,
                TRY_CAST(A.[Scm_reldt] AS DECIMAL(20,5)) AS Total_Replenishment_Lead_Time,
                B.BWTAR,
                B.LFGJA,
                B.LFMON,
                ROW_NUMBER() OVER (
                    PARTITION BY CONCAT(
                        TRIM(CAST(CAST(A.MATNR AS bigint) AS varchar)),
                        '_',
                        TRIM(A.WERKS)
                    )
                    ORDER BY
                        CASE 
                            WHEN B.BWTAR IS NULL THEN 0
                            WHEN B.BWTAR = 'Α' THEN 1
                            WHEN B.BWTAR = 'Β' THEN 2
                            WHEN B.BWTAR = 'Γ' THEN 3
                            WHEN B.BWTAR = 'Χ' THEN 4
                            ELSE 5
                        END,
                        B.LFGJA DESC,
                        B.LFMON DESC
                ) AS RN
            FROM RAW.MARC AS A
            LEFT JOIN RAW.MBEW AS B ON A.MATNR = B.MATNR AND A.WERKS = B.BWKEY
            LEFT JOIN RAW.T001K AS C ON B.BWKEY = C.BWKEY
            LEFT JOIN RAW.T001 AS D ON C.BUKRS = D.BUKRS
        )
        SELECT 
            Product_Location_ID,
            Product_ID,
            Location_ID,
            Price_Control,
            Moving_Price,
            Standard_Price,
            Price_Unit,
            Currency,
            Safety_Stock,
            Reorder_Point,
            Total_Replenishment_Lead_Time
        FROM RankedProductLocation
        WHERE RN = 1
        ORDER BY LFGJA DESC, LFMON DESC;
        """,
        "target": "PRODUCT_LOCATION",
        "pk_cols": ["Product_Location_ID"],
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
            print(f"Truncating table {target_table}")
            conn.execute(text(f"TRUNCATE TABLE {target_table}"))

        # Changed from LoadBatch_ID to LoadBatchID
        df['LoadBatchID'] = load_batch_id
        # df['LoadDate'] = load_date  # Comment out LoadDate

        if not truncate and pk_cols:
            try:
                # Only fetch UpdatedAt from existing rows (comment out InsertedAt)
                select_cols = ", ".join(
                    [f"[{c}]" for c in pk_cols] + 
                    # ["InsertedAt", "UpdatedAt"] +  # Comment out InsertedAt
                    ["UpdatedAt"] +  # Only fetch UpdatedAt
                    [f"[{c}]" for c in df.columns if c not in pk_cols + ['LoadBatchID']]  # Updated to LoadBatchID
                )
                existing_rows = pd.read_sql(f"SELECT {select_cols} FROM [{target_table}]", conn)
            except Exception as e:
                print(f"Failed to fetch existing rows: {e}")
                existing_rows = pd.DataFrame()

            if not existing_rows.empty:
                comparable_cols = [c for c in df.columns if c not in pk_cols + ['LoadBatchID', 'InsertedAt', 'UpdatedAt']]  # Updated to LoadBatchID
                merged = df.merge(existing_rows, on=pk_cols, how="left", suffixes=("", "_old"))
                
                updated = []  # Only track updated
                for idx, row in merged.iterrows():
                    old_key_col = f"{pk_cols[0]}_old"
                    # Check if column exists before accessing it
                    if old_key_col not in row or pd.isna(row[old_key_col]):
                        updated.append(load_date)
                    else:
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
                            updated.append(row.get("UpdatedAt_old", load_date))
                
                df['UpdatedAt'] = updated
            else:
                df['UpdatedAt'] = load_date
        else:
            df['UpdatedAt'] = load_date

        insert_in_chunks(df, target_table, engine, chunksize=500)

        print(f"Finished loading {target_table}. Rows loaded: {len(df)}")

        delete_sql = """
        DELETE pl
        FROM dbo.PRODUCT_LOCATION pl
        LEFT JOIN dbo.PRODUCT p ON pl.Product_ID = p.Product_ID
        WHERE p.Product_ID IS NULL;
        """
        conn.execute(text(delete_sql))
        print("Deleted PRODUCT_LOCATION records without matching PRODUCT entries.")

engine.dispose()