import pyodbc
import pandas as pd
from sqlalchemy import create_engine, text
import os 
from urllib.parse import quote_plus

# --- Ορισμός μεταβλητών σύνδεσης (βάλε τα δικά σου στοιχεία) ---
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
        "sql": """SELECT 
            MATNR AS Product_ID,
            WERKS AS Location_ID,
            LBKUM AS Current_Stock,
            BWTAR AS Category,
            SALK3 AS Inventory_Value
        FROM raw.Inventory;
        """,
        "target": "dbo.INVENTORY"
    },
    {
        "sql": """SELECT
            Mblnr AS Demand_ID,
            Werks AS Location_ID,
            Matnr AS Product_ID,
            Budat AS Demand_Date,
            Bwart AS Movement_Type,
            Stock_Qty AS Quantity,
            Dmbtr_Stock AS Inventory_Consumed_Value
        FROM raw.Demand;
        """,
        "target": "dbo.DEMAND"
    },
    {
        "sql": """SELECT
            MBLNR AS ReplShipment_ID,
            MATNR AS Product_ID,
            WERKS AS Location_ID,
            STOCK_QTY AS Quantity,
            BUDAT AS Delivery_Date,
            DMBTR_STOCK AS Inventory_Transfer_Value,
            BWART AS Movement_Type
        FROM raw.Replenishment_shipments;
        """,
        "target": "dbo.REPLENISHMENT_SHIPMENTS"
    }
]

for t in tables:
    sql = t["sql"]
    target_table = t["target"]
    truncate = t.get("truncate", False)
    print(f"Loading data to {target_table}")

    with engine.begin() as conn:
        df = pd.read_sql_query(text(sql), conn)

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

    print(f"Finished loading {target_table}")
 