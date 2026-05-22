import pandas as pd
from only_schema_evolution_dbo.Scripts.connection.db_helper import get_pyodbc_connection
from datetime import datetime

# Excluded tables
exclude_tables = ["DbAuditLog", "Schema_History", "SchemaVersions"]


# Delete for LoadDate ="today" 
target_date = datetime.today().strftime('%Y-%m-%d')

def get_all_user_tables(conn, exclude=None):
    exclude = exclude or []
    sql = """
    SELECT TABLE_NAME
    FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_TYPE = 'BASE TABLE'
      AND TABLE_NAME NOT IN ({})
    """.format(','.join("'" + tbl + "'" for tbl in exclude))
    df = pd.read_sql(sql, conn)
    return df["TABLE_NAME"].tolist()

def smart_delete_tables_by_loaddate(target_date):
    conn = get_pyodbc_connection()
    tables = get_all_user_tables(conn, exclude_tables)
    with conn.cursor() as cursor:
        for table in tables:
            try:
                # Check first if column LoadDate exists in the table
                check_sql = f"""
                SELECT 1 
                FROM INFORMATION_SCHEMA.COLUMNS 
                WHERE TABLE_NAME = '{table}' AND COLUMN_NAME = 'LoadDate'
                """
                exists = pd.read_sql(check_sql, conn)
                if exists.empty:
                    print(f"[SKIP] Table {table} has no LoadDate column.")
                    continue

                # Execute DELETE by LoadDate
                delete_sql = f"DELETE FROM [{table}] WHERE CAST(LoadDate AS DATE) = ?"
                cursor.execute(delete_sql, (target_date,))
                print(f"[DELETED] {cursor.rowcount} rows from {table} with LoadDate = {target_date}")
            except Exception as e:
                print(f"[ERROR] Deleting from {table}: {e}")
        conn.commit()
    conn.close()

if __name__ == "__main__":
    smart_delete_tables_by_loaddate(target_date)
