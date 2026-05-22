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
        "sql": """WITH RANKEDLOCATION AS (
            SELECT 
                TRIM(A.Werks) AS Location_ID,
                CASE
                    WHEN TRIM(A.Name1) LIKE '%ΚΤΙΡΙΟ%' THEN 'ΚΤΙΡΙΟ'
                    WHEN TRIM(A.Name1) LIKE '%ΚΤΙΡ%' THEN 'ΚΤΙΡΙΟ'
                    WHEN TRIM(A.Name1) LIKE '%ΚΤΗΡΙΟ%' THEN 'ΚΤΙΡΙΟ'
                    WHEN TRIM(A.Name1) LIKE '%ΚΤΗΡ%' THEN 'ΚΤΙΡΙΟ'
                    WHEN TRIM(A.Name1) LIKE '%ΞΥΛΕΙΑ%' THEN 'ΑΠΟΘΗΚΗ ΞΥΛΕΙΑΣ'
                    WHEN TRIM(A.Name1) LIKE '%ΔΕΕΔ%' THEN 'ΔΙΕΥΘΥΝΣΗ ΕΙΔΙΚΩΝ ΕΓΚΑΤΑΣΤΑΣΕΩΝ ΔΙΚΤΥΟΥ'
                    WHEN TRIM(A.Name1) LIKE '%ΑΠΟΘΗΚΗ ΕΞΟΠΛΙΣΜΟΥ & ΥΛΙΚΩΝ ΔΟΑΕΣΜ%' THEN 'ΔΙΕΥΘΥΝΣΗ ΕΙΔΙΚΩΝ ΕΓΚΑΤΑΣΤΑΣΕΩΝ ΔΙΚΤΥΟΥ'
                    WHEN TRIM(A.Name1) LIKE '%ΑΠΟΘΗΚΗ ΚΛΙΜΑΚΙΟΥ ΣΤΕΓΑΣΤΙΚΗΣ ΜΕΡΙΜΝΑΣ%' THEN 'ΔΙΕΥΘΥΝΣΗ ΕΙΔΙΚΩΝ ΕΓΚΑΤΑΣΤΑΣΕΩΝ ΔΙΚΤΥΟΥ'
                    WHEN TRIM(A.Name1) LIKE '%ΑΠΟΘΗΚΗ ΔΙΕΥΘΥΝΣΗΣ ΥΓΕΙΑΣ & ΑΣΦΑΛΕΙΑΣ ΕΡΓΑΣΙΑΣ%' THEN 'ΔΙΕΥΘΥΝΣΗ ΕΙΔΙΚΩΝ ΕΓΚΑΤΑΣΤΑΣΕΩΝ ΔΙΚΤΥΟΥ'
                    WHEN TRIM(A.Name1) LIKE '%ΑΠΟΘΗΚΗ ΕΙΔΙΚΩΝ%' THEN 'EIΔIKO ΣYNEPГEIO'
                    WHEN TRIM(A.Name1) LIKE '%ΑΠΟΘ. ΕΙΔ.%' THEN 'EIΔIKO ΣYNEPГEIO'
                    WHEN TRIM(A.Name1) LIKE '%ΑΠΟΘ.ΕΙΔ.%' THEN 'EIΔIKO ΣYNEPГEIO'
                    WHEN TRIM(A.Name1) LIKE '%AΠOΘ. ANTAΛ.%' THEN 'EIΔIKO ΣYNEPГEIO'
                    WHEN TRIM(A.Name1) LIKE '%AПO.ANTAΛ%' THEN 'EIΔIKO ΣYNEPГEIO'
                    ELSE TRIM(A.Name1)
                END AS Location_Name1,
                TRIM(A.Name2) AS Location_Name2,
                TRIM(B.Sort1) AS General_Region,
                TRIM(B.City1) AS Region,
                CASE
                    WHEN TRIM(B.Name4) LIKE '%ΠΡΟΜΗΘΕΥΤΗΣ%' THEN '0. ΠΡΟΜΗΘΕΥΤΗΣ'
                    WHEN TRIM(B.Name4) LIKE '%ΑΠΟΘΗΚΗ ΠΕΡΙΦΕΡΕΙΑΣ%' THEN '1. ΑΠΟΘΗΚΗ ΠΕΡΙΦΕΡΕΙΑΣ'
                    WHEN TRIM(B.Name4) LIKE '%ΔΕΔΔΗΕ-ΑΠΟΘΗΚΗ ΠΕΡΙΦΕΡΕΙΑΣ%' THEN '1. ΑΠΟΘΗΚΗ ΠΕΡΙΦΕΡΕΙΑΣ'
                    WHEN TRIM(B.Name4) LIKE '%ΔΕΔΔΗΕ ΠΕΡΙΦΕΡΕΙΑ%' THEN '1. ΑΠΟΘΗΚΗ ΠΕΡΙΦΕΡΕΙΑΣ'
                    WHEN TRIM(B.Name4) LIKE '%ΠΕΡΙΟΧΗ%' THEN '2. ΑΠΟΘΗΚΗ ΠΕΡΙΟΧΗΣ'
                    WHEN TRIM(B.Name4) LIKE '%ΔΕΔΔΗΕ-ΠΕΡΙΟΧΗ%' THEN '2. ΑΠΟΘΗΚΗ ΠΕΡΙΟΧΗΣ'
                    WHEN TRIM(B.Name4) LIKE '%ΠΡΑΚΤΟΡΕΙΟ%' THEN '3. ΠΡΑΚΤΟΡΕΙΟ'
                    WHEN TRIM(B.Name4) LIKE '%ΔΕΔΔΗΕ-ΠΡΑΚΤΟΡΕΙΟ%' THEN '3. ΠΡΑΚΤΟΡΕΙΟ'
                    WHEN TRIM(B.Name4) LIKE '%ΥΠΟΠΡΑΚΤΟΡΕΙΟ%' THEN '4. ΥΠΟΠΡΑΚΤΟΡΕИО'
                    WHEN TRIM(B.Name4) LIKE '%ΔΕΔΔΗΕ-ΥΠΟПРАКТОРЕІО%' THEN '4. ΥΠΟΠΡΑΚΤΟΡΕИО'
                    WHEN TRIM(B.Name4) LIKE '%ΑΠΟΘΗΚΗ ΕΡΓΟΛΑΒΟΥ%' THEN '5. ΑΠΟΘΗΚΗ ΕΡΓΟΛΑΒΟΥ'
                    WHEN TRIM(B.Name4) LIKE '%ΕΡΓΟΛΑΒΟΣ%' THEN '5. ΑΠΟΘΗΚΗ ΕΡΓΟΛΑΒΟΥ'
                    WHEN TRIM(B.Name4) LIKE '%ΔΕΔΔΗΕ-ΤΡΙΤΩΝ%' THEN 'ΤΡΙΤΩΝ'
                    WHEN TRIM(B.Name4) LIKE '%ΔΕΔΔΗΕ-ΕΠΙΤΕΛΙΚΕΣ%' THEN 'ΕΠΙΤΕΛΙΚΕΣ'
                    WHEN TRIM(B.Name4) LIKE '%ΔΕΔΔΗΕ-ΥΠΟΣΤΗΡΙΚΤΙΚΕΣ%' THEN 'ΥΠΟΣΤΗΡΙΤΙΚΕΣ'
                    ELSE TRIM(B.Name4)
                END AS Echelon,
                TRIM(A.Land1) AS Country,
                TRIM(A.Regio) AS State,
                TRIM(A.Ort01) AS City,
                TRIM(A.Stras) AS Address,
                TRIM(A.Pstlz) AS Postal_Code,
                ROW_NUMBER() OVER(PARTITION BY A.Werks ORDER BY (SELECT NULL)) AS RN
            FROM raw.T001W AS A
            LEFT JOIN raw.ADRC AS B ON A.Adrnr = CAST(CAST(B.Adrnr AS INT) AS varchar)
        )
        SELECT 
            Location_ID,
            Location_Name1,
            Location_Name2,
            General_Region,
            Region,
            Echelon,
            Country,
            State,
            City,
            Address,
            Postal_Code
        FROM RANKEDLOCATION
        WHERE RN = 1;
        """,
        "target": "LOCATION",
        "pk_cols": ["Location_ID"],
        "truncate": False
    }
]

def insert_in_chunks(df, table_name, engine, chunksize=100):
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
                    changed = any(
                        str(row.get(col, '')) != str(row.get(f"{col}_old", '')) 
                        for col in comparable_cols 
                        if f"{col}_old" in row
                    )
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