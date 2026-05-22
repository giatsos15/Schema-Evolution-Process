import pyodbc
import pandas as pd
import json
from datetime import datetime
import uuid
from schema_evolution_raw.Scripts.connection.db_helper import get_pyodbc_connection


def get_primary_keys(cursor, table_name):
    cursor.execute("""
        SELECT COLUMN_NAME
        FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
        WHERE OBJECTPROPERTY(
            OBJECT_ID(CONSTRAINT_SCHEMA + '.' + CONSTRAINT_NAME), 'IsPrimaryKey'
        ) = 1
          AND TABLE_SCHEMA = 'raw'
          AND TABLE_NAME = ?
    """, table_name)
    return [row[0] for row in cursor.fetchall()]


def get_user_tables(conn, exclude=None):
    exclude = set(exclude or [])
    query = """
        SELECT name 
        FROM sys.tables
        WHERE schema_id = SCHEMA_ID('raw')
          AND name NOT IN ({})
          AND is_ms_shipped = 0
        ORDER BY name
    """.format(','.join("'" + tbl + "'" for tbl in exclude))
    return pd.read_sql(query, conn)['name'].tolist()


def get_next_schema_version(conn):
    query = "SELECT ISNULL(MAX(SchemaVersion), 0) + 1 as next_version FROM Schema_History"
    return int(pd.read_sql(query, conn)["next_version"].iloc[0])


def insert_table_snapshot(conn, table_name, schema_version):
    cursor = conn.cursor()
    df = pd.read_sql(f"SELECT * FROM [raw].[{table_name}]", conn)
    pk_columns = get_primary_keys(cursor, table_name)
    now = datetime.now()
    rows_processed = 0

    for _, row in df.iterrows():
        record_json = {f"{table_name}_{col}": row[col] for col in df.columns}
        json_data = json.dumps(record_json, default=str, ensure_ascii=False)
        if pk_columns:
            record_id = "_".join([str(row[pk]) for pk in pk_columns])
        else:
            record_id = str(uuid.uuid4())

        cursor.execute("""
            SELECT COUNT(*)
            FROM Schema_History
            WHERE RecordID = ?
              AND TableName = ?
              AND Data = ?
              AND SchemaVersion = ?
        """, record_id, table_name, json_data, schema_version)
        exists = cursor.fetchone()[0] > 0

        if exists:
            print(f"Record already in history, skipping: {record_id} @ {table_name}")
            continue

        cursor.execute("""
            UPDATE Schema_History
            SET IsCurrent = 0
            WHERE TableName = ?
              AND RecordID = ?
              AND IsCurrent = 1
        """, table_name, record_id)

        cursor.execute("""
            INSERT INTO Schema_History
                (RecordID, TableName, VersionTS, Data, IsCurrent, SchemaVersion)
            VALUES (?, ?, ?, ?, 1, ?)
        """, record_id, table_name, now, json_data, schema_version)

        rows_processed += 1

    conn.commit()
    cursor.close()
    print(f"Snapshot for the {table_name} ({rows_processed}/{len(df)} processed) @ {now}")


if __name__ == "__main__":
    conn = get_pyodbc_connection()
    exclude_tables = ["DbAuditLog", "Schema_History", "SchemaVersions"]
    all_tables = get_user_tables(conn, exclude=exclude_tables)
    schema_version = get_next_schema_version(conn)

    for tbl in all_tables:
        insert_table_snapshot(conn, tbl, schema_version)
    conn.close()

 