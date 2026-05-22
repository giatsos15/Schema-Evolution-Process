import pandas as pd
import os
import json
from only_schema_evolution_dbo.Scripts.connection.db_helper import get_pyodbc_connection

schema = os.environ.get('schema')

def get_previous_schema_version(conn):
    sql = "SELECT MAX(SchemaVersion) FROM Schema_History"
    max_ver = pd.read_sql(sql, conn).iloc[0, 0]
    return max_ver - 1 if max_ver and max_ver > 1 else 1


def get_tables_for_version(conn, schema_version):
    sql = "SELECT DISTINCT TableName FROM Schema_History WHERE SchemaVersion = ?"
    return pd.read_sql(sql, conn, params=[schema_version])["TableName"].tolist()


def get_restored_dataframe(conn, table, schema_version):
    df_hist = pd.read_sql(
        "SELECT Data FROM Schema_History WHERE TableName=? AND SchemaVersion=? AND IsCurrent=1",
        conn, params=[table, schema_version]
    )
    if df_hist.empty:
        print(f"[SKIP] No data for {table} in version {schema_version}")
        return None
    records = [json.loads(row['Data']) for _, row in df_hist.iterrows()]
    if not records:
        return None
    df_restore = pd.DataFrame(records)
    df_restore.columns = [col.replace(f"{table}_", "") for col in df_restore.columns]

    # Προσθήκη φίλτρου schema στις στήλες
    col_sql = f"""
        SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS 
        WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table}'
    """
    real_cols = pd.read_sql(col_sql, conn)["COLUMN_NAME"].tolist()
    common_cols = [col for col in df_restore.columns if col in real_cols]
    df_restore = df_restore[common_cols]
    return df_restore


def sanitize_value(value):
    if pd.isna(value):
        return None
    if isinstance(value, float):
        try:
            return round(value, 4)
        except:
            return None
    if isinstance(value, str) and value.strip() == "":
        return None
    return value


def restore_table(conn, table, df_restore):
    if df_restore is None or df_restore.empty:
        print(f"[RESTORE] Skip {table}: no rows to restore.")
        return
    cursor = conn.cursor()
    try:
        cursor.execute(f"DELETE FROM [{schema}].[{table}]")
        placeholders = ','.join(['?'] * len(df_restore.columns))
        insert_sql = f"INSERT INTO [{schema}].[{table}] ({','.join(df_restore.columns)}) VALUES ({placeholders})"
        for _, row in df_restore.iterrows():
            values = [sanitize_value(row[col]) for col in df_restore.columns]
            try:
                cursor.execute(insert_sql, values)
            except Exception as e:
                print(f"[ERROR] Table: {table}, Values: {values}")
                raise e
        conn.commit()
        print(f"[RESTORE] {table} -> {len(df_restore)} rows restored.")
    finally:
        cursor.close()


def restore_all_tables_to_previous_version():
    conn = get_pyodbc_connection()
    prev_version = get_previous_schema_version(conn)
    tables = get_tables_for_version(conn, prev_version)
    print(f"[INFO] Restore schema_version {prev_version} for tables: {tables}")
    for table in tables:
        df_restore = get_restored_dataframe(conn, table, prev_version)
        restore_table(conn, table, df_restore)
    conn.close()
    print("[DONE] Restore for all tables completed successfully.")


if __name__ == "__main__":
    restore_all_tables_to_previous_version()
 