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
        "sql": """WITH ProductData AS (
            SELECT
                TRIM(CAST(CAST(A.Matnr AS bigint) AS varchar)) AS Product_ID,
                TRIM(A.Matkl) AS Product_Subgroup_ID,
                TRIM(A.Meins) AS Base_Unit,
                SUBSTRING(A.Prdha, 1, 3) AS Product_Group_ID,
                NULL AS Product_Group_Name,
                TRIM(A.Laeda) AS Laeda,
                TRIM(Lead_Time_Default_UoM) AS Lead_Time_Default_UoM,
                TRIM(A.Mtart) AS Product_Type_ID,
                TRIM(C.Mtbez) AS Product_Type_Name,
                TRIM(A.MaktxMax1) AS Product_Name,
                TRIM(D.Wgbez) AS Product_Subgroup_Name,
                CASE 
                    WHEN LEN(A.ERSDA) < 8
                        OR SUBSTRING(A.ERSDA, 5, 2) NOT LIKE '[0-1][0-9]'
                        OR SUBSTRING(A.ERSDA, 7, 2) NOT LIKE '[0-3][0-9]'
                        OR A.ERSDA LIKE '%--%'
                    THEN A.ERSDA
                    ELSE SUBSTRING(A.ERSDA, 1, 4) + '-' +
                         SUBSTRING(A.ERSDA, 5, 2) + '-' +
                         SUBSTRING(A.ERSDA, 7, 2)
                END AS Introduction_Date,
                TRIM(A.Lvorm) AS Active_Status,
                TRIM(A.ZfollowMat) AS Supplementary_Materials
            FROM RAW.MARA AS A
            LEFT JOIN raw.t179 AS B ON A.Prdha = B.Prodh
            LEFT JOIN raw.t134 AS C ON A.Mtart = C.Mtart
            LEFT JOIN raw.t023t AS D ON A.Matkl = D.Matkl
            WHERE A.Laeda IS NOT NULL
            and A.Lvorm in ('X','')
        ),
        LatestDates AS (
            SELECT Product_ID, MAX(CAST(Laeda AS DATE)) AS Max_Laeda
            FROM ProductData
            GROUP BY Product_ID
        )
        SELECT 
            pd.Product_ID, 
            pd.Product_Name, 
            pd.Product_Group_ID, 
            pd.Product_Group_Name, 
            pd.Product_Subgroup_ID,
            pd.Product_Subgroup_Name, 
            pd.Product_Type_ID, 
            pd.Product_Type_Name, 
            pd.Lead_Time_Default_UoM,
            pd.Supplementary_Materials, 
            TRY_CAST(pd.Introduction_Date AS DATE) AS Introduction_Date, 
            pd.Active_Status
        FROM ProductData pd
        JOIN LatestDates ld 
            ON pd.Product_ID = ld.Product_ID
            AND CAST(pd.Laeda AS DATE) = ld.Max_Laeda;
        """,
        "target": "PRODUCT",
        "pk_cols": ["Product_ID"],      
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
                if pd.isna(row[f"{pk_cols[0]}_old"]):
                    updated.append(load_date)
                else:
                    changed = any(row.get(col) != row.get(f"{col}_old") for col in comparable_cols if f"{col}_old" in row)
                    if changed:
                        updated.append(datetime.now())
                    else:
                        updated.append(row.get("UpdatedAt_old", load_date))
            
            df['UpdatedAt'] = updated
        else:
            df['UpdatedAt'] = load_date

        insert_in_chunks(df, target_table, engine, chunksize=500)

    print(f"Finished loading {target_table}. Rows loaded: {len(df)}")

engine.dispose()