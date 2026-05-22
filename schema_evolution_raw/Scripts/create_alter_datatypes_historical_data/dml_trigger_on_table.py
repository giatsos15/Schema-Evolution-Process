import pyodbc
import os

# Load ONLY from environment variables (NOT from .env file)
server = os.environ["DB_SERVER"]
database = os.environ["DB_DATABASE"]
driver = os.environ["DB_DRIVER"]
username = os.environ["DB_USER"]
password = os.environ["DB_PASSWORD"]

conn_str = (
    f"DRIVER={{{driver}}};"
    f"SERVER={server};"
    f"DATABASE={database};"
    f"UID={username};"
    f"PWD={password};"
    f"TrustServerCertificate=yes;"
)

conn = pyodbc.connect(conn_str)
cursor = conn.cursor()

schema = 'raw'
audit_table = 'DbAuditLog'

# Find all tables in the schema
cursor.execute("""
    SELECT TABLE_NAME
    FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_TYPE='BASE TABLE' AND TABLE_SCHEMA=?
""", schema)
tables = [row.TABLE_NAME for row in cursor.fetchall()]

for table in tables:
    trigger_name = f'LogDMLChanges_{table}'

    # Check if trigger already exists
    cursor.execute("""
        SELECT COUNT(*) FROM sys.triggers
        WHERE parent_id = OBJECT_ID(?) AND name = ?
    """, f'{schema}.{table}', trigger_name)
    trigger_exists = cursor.fetchone()[0] > 0

    if trigger_exists:
        print(f"Trigger {trigger_name} already exists on table {table}")
        continue

    print(f"Creating trigger {trigger_name} on table {table} ...")
    trigger_sql = f"""
    CREATE TRIGGER [{trigger_name}]
    ON [{schema}].[{table}]
    AFTER INSERT, UPDATE, DELETE
    AS
    BEGIN
        DECLARE @action NVARCHAR(10);
        IF EXISTS (SELECT * FROM Inserted) AND EXISTS (SELECT * FROM Deleted)
            SET @action = 'UPDATE';
        ELSE IF EXISTS (SELECT * FROM Inserted)
            SET @action = 'INSERT';
        ELSE
            SET @action = 'DELETE';

        INSERT INTO {audit_table} (UserName, ChangeDate, ChangedObject, ChangeType, ExecutedQuery, Notes)
        VALUES (
            SYSTEM_USER,
            GETDATE(),
            '{schema}.{table}',
            @action,
            'N/A',
            CONCAT('DML Action: ', @action, ' on {schema}.{table}')
        );
    END
    """
    cursor.execute(trigger_sql)
    conn.commit()
    print(f"Trigger {trigger_name} created on table {table}")

cursor.close()
conn.close()
