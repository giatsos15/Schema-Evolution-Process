import os
import pyodbc

def call_update_timestamps_sp():
    DB_DRIVER = os.environ.get("DB_DRIVER", "ODBC Driver 17 for SQL Server")
    DB_SERVER = os.environ["DB_SERVER"]
    DB_DATABASE = os.environ["DB_DATABASE"]
    DB_USER = os.environ["DB_USER"]
    DB_PASSWORD = os.environ["DB_PASSWORD"]

    conn_str = (
        f"DRIVER={{{DB_DRIVER}}};"
        f"SERVER={DB_SERVER};"
        f"DATABASE={DB_DATABASE};"
        f"UID={DB_USER};"
        f"PWD={DB_PASSWORD};"
        "TrustServerCertificate=yes;"
    )

    with pyodbc.connect(conn_str) as conn:
        with conn.cursor() as cursor:
            print("Calling stored procedure sp_UpdateTimestampsToEEST")
            cursor.execute("EXEC sp_UpdateTimestampsToEEST;")
            conn.commit()
    print("Stored procedure executed successfully.")

if __name__ == "__main__":
    call_update_timestamps_sp()
