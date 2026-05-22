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
        "sql": """WITH RankedPR AS (
            SELECT
                TRIM(A.BANFN) AS PR_ID,
                TRIM(A.BSART) AS PR_Type,
                NULL AS PR_Description, 
                TRY_CAST(A.BADAT AS DATE) AS PR_Creation_Date,
                NULL AS Business_Process,
                TRIM(A.EKGRP) AS Procurement_Group,
                NULL AS Supervision_Area,
                NULL AS Purchasing_Office,
                TRIM(A.ZZCHARAC) AS Amendment_Flag,
                ROW_NUMBER() OVER (
                    PARTITION BY TRIM(A.BANFN)
                    ORDER BY TRY_CAST(A.BADAT AS DATE) ASC
                ) AS RN
            FROM raw.EBAN AS A
        )
        SELECT
        PR_ID,
        PR_Type,
        PR_Description,
        PR_Creation_Date,
        Business_Process,
        Procurement_Group,
        Supervision_Area,
        Purchasing_Office,
        Amendment_Flag
        FROM RankedPR
        WHERE RN = 1;
        """,
        "target": "dbo.PURCHASE_REQUISITION",
        "pk_cols": ["PR_ID"],
        "truncate": True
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

        # Since truncate is True, all records are treated as new - no need for complex change detection
        df['UpdatedAt'] = load_date

        insert_in_chunks(df, target_table, engine, chunksize=500)

    print(f"Finished loading {target_table}")

engine.dispose()