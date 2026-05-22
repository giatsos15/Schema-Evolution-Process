import pandas as pd
from schema_evolution_raw.Scripts.schema_evolution_process.schema_utils import get_initial_schema_df, get_new_schema_df
from schema_evolution_raw.Scripts.azure.azure_utils import upload_sql_script_to_storage
from schema_evolution_raw.Scripts.connection.db_helper import get_pyodbc_connection
from schema_evolution_raw.Scripts.load_restore_backup.data_mapping import type_conversion_map


def main():
    old_schema = get_initial_schema_df()
    new_schema = get_new_schema_df()

    if old_schema.empty:
        print("Initial schema is empty (first run). Skipping ALTER TABLE.")
        return

    # We don't need to check for schema diffs for ghost columns we need only the business columns
    added_columns = pd.merge(
        new_schema, old_schema,
        on=['TABLE_NAME', 'COLUMN_NAME'],
        how='left', indicator=True
    )
    added_columns = added_columns[added_columns['_merge'] == 'left_only'].drop(columns=['_merge'])

    standard_columns = added_columns[~added_columns['COLUMN_NAME'].isin({'LoadDate', 'LoadBatchID', 'InsertedAt', 'UpdatedAt'})]

    conn = get_pyodbc_connection()
    cursor = conn.cursor()
    sql_content = ""

    # Step 1: Handle "business" (standard) columns
    for _, row in standard_columns.iterrows():
        table_name = row['TABLE_NAME']
        column_name = row['COLUMN_NAME']
        er_data_type = row.get('DATA_TYPE', '').lower()
        sql_data_type = type_conversion_map.get(er_data_type, 'NVARCHAR(256)')

        sql_stmt = f"""
IF EXISTS (SELECT * FROM sys.tables WHERE name = '{table_name}' AND schema_id = SCHEMA_ID('raw'))
BEGIN
    ALTER TABLE [raw].[{table_name}] ADD [{column_name}] {sql_data_type};
    INSERT INTO SchemaVersions (ChangeDate, ChangedBy, ChangeType, TableName, ColumnName, PreviousDataType, NewDataType, Notes)
    VALUES (GETDATE(), SYSTEM_USER, 'NewColumn', '{table_name}', '{column_name}', NULL, '{sql_data_type}', 'Added business column.');
END
"""
        sql_content += sql_stmt + "\n"
        try:
            print(f"Executing STANDARD:\n{sql_stmt}")
            cursor.execute(sql_stmt)
            conn.commit()
        except Exception as e:
            print(f"[ERROR] Failed to add standard column {column_name} to {table_name}: {e}")

    # Step 2: Adding the ghost columns in all tables for the NEW schema
    ghost_definitions = {
        'LoadDate': "DATETIME DEFAULT (CAST(SYSDATETIMEOFFSET() AT TIME ZONE 'UTC' AT TIME ZONE 'E. Europe Standard Time' AS DATETIME)) NOT NULL",
        'InsertedAt': "DATETIME DEFAULT (CAST(SYSDATETIMEOFFSET() AT TIME ZONE 'UTC' AT TIME ZONE 'E. Europe Standard Time' AS DATETIME)) NOT NULL",
        'LoadBatchID': "NVARCHAR(64) NULL",
        'UpdatedAt': "DATETIME NULL"
    }

    unique_tables = set(new_schema['TABLE_NAME'])

    for table_name in unique_tables:
        for column_name, data_type in ghost_definitions.items():
            sql_stmt = f"""
IF EXISTS (SELECT * FROM sys.tables WHERE name = '{table_name}' AND schema_id = SCHEMA_ID('raw'))
AND NOT EXISTS (
    SELECT 1 FROM sys.columns
    WHERE Name = '{column_name}' AND Object_ID = OBJECT_ID('raw.{table_name}')
)
BEGIN
    ALTER TABLE [raw].[{table_name}] ADD [{column_name}] {data_type};
    INSERT INTO SchemaVersions (ChangeDate, ChangedBy, ChangeType, TableName, ColumnName, PreviousDataType, NewDataType, Notes)
    VALUES (GETDATE(), SYSTEM_USER, 'GhostColumn', '{table_name}', '{column_name}', NULL, '{data_type}', 'Ensured ghost column exists.');
END
"""
            sql_content += sql_stmt + "\n"
            try:
                print(f"[GHOST] Ensuring column {column_name} on table {table_name}")
                cursor.execute(sql_stmt)
                conn.commit()
            except Exception as e:
                print(f"[ERROR] Failed to add ghost column {column_name} to {table_name}: {e}")

    cursor.close()
    conn.close()

    # Step 3: Upload final script
    if sql_content.strip():
        upload_sql_script_to_storage(sql_content, script_name="add_columns.sql")
        print("Uploaded add_columns.sql to Azure Storage.")
    else:
        print("No columns changed, no add_columns.sql uploaded.")


if __name__ == "__main__":
    main()

 