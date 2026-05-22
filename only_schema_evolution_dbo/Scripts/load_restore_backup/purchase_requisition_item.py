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
        "sql": """WITH ReqData AS (
            SELECT
                TRIM(BNFPO)                        AS PR_Item_ID,
                TRIM(BANFN)                        AS PR_ID,
                TRIM(MATNR)                        AS Product_ID,
                TRIM(WERKS)                        AS Location_ID,
                CAST(MENGE AS decimal(20,6))       AS PR_Item_Quantity,
                CAST(PREIS AS decimal(20,6)) / NULLIF(CAST(PEINH AS decimal(20,6)),0) * CAST(MENGE AS decimal(20,6)) AS PR_Item_Value,
                TRIM(LOEKZ)                        AS Deletion_Flag,
                TRIM(MEINS)                        AS Unit_Of_Measure,
                CAST(PREIS AS decimal(20,6)) / NULLIF(CAST(PEINH AS decimal(20,6)),0) AS Estimated_Unit_Price,
                TRIM(WAERS)                        AS Currency
            FROM raw.eban
        )
        SELECT
            NEWID() AS Artificial_Key,
            PR_Item_ID,
            PR_ID,
            Product_ID,
            Location_ID,
            PR_Item_Quantity,
            PR_Item_Value,
            Deletion_Flag,
            Unit_Of_Measure,
            Estimated_Unit_Price,
            Currency
        FROM ReqData;
        """,
        "target": "PURCHASE_REQUISITION_ITEM",
        "pk_cols": ["PR_Item_ID", "PR_ID", "Product_ID", "Location_ID"],
        "truncate": False
    }
]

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

        # Add metadata columns
        df['LoadBatchID'] = load_batch_id
        df['UpdatedAt'] = load_date

        print(f"DataFrame shape: {df.shape}")
        print(f"LoadBatchID sample: {df['LoadBatchID'].iloc[0]}")
        print(f"UpdatedAt sample: {df['UpdatedAt'].iloc[0]}")

    # Use simple pyodbc approach (like the working DEMAND table)
    with pyodbc.connect(conn_str) as cn:
        cursor = cn.cursor()

        if truncate:
            print(f"Truncating table {target_table}")
            cursor.execute(f"TRUNCATE TABLE {target_table}")
        
        cursor.fast_executemany = True
        cols = ",".join(df.columns)
        placeholders = ",".join(["?"] * len(df.columns))
        insert_sql = f"INSERT INTO {target_table} ({cols}) VALUES ({placeholders})"
        cursor.executemany(insert_sql, df.values.tolist())
        cn.commit()
        cursor.close()

    print(f"Finished loading {target_table}. Rows loaded: {len(df)}")

engine.dispose()