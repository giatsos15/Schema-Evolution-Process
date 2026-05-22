import pandas as pd
from only_schema_evolution_dbo.Scripts.schema_evolution_process.schema_utils import get_initial_schema_df, get_new_schema_df
from only_schema_evolution_dbo.Scripts.azure.azure_utils import upload_sql_script_to_storage
from only_schema_evolution_dbo.Scripts.connection.db_helper import get_pyodbc_connection
from only_schema_evolution_dbo.Scripts.load_restore_backup.data_mapping import type_conversion_map

def clean_data_type(dt):
    return str(dt).lower().strip()

def main():
    old_schema = get_initial_schema_df()
    new_schema = get_new_schema_df()

    if old_schema.empty:
        print("Initial schema is empty (first run). Skipping ALTER TABLE.")
        return

    # Added columns
    added_columns = pd.merge(
        new_schema, old_schema,
        on=['TABLE_NAME', 'COLUMN_NAME'],
        how='left', indicator=True
    )
    added_columns = added_columns[added_columns['_merge'] == 'left_only'].drop(columns=['_merge'])

    standard_columns = added_columns[~added_columns['COLUMN_NAME'].isin({'LoadDate', 'LoadBatchID', 'InsertedAt', 'UpdatedAt'})]

    # Columns i should delete
    removed_columns = old_schema.merge(
        new_schema,
        on=['TABLE_NAME', 'COLUMN_NAME'],
        how='left',
        indicator=True
    )
    removed_columns = removed_columns[removed_columns['_merge'] == 'left_only'].drop(columns=['_merge'])
    # print(f"Removed columns:\n{removed_columns.columns}")

    conn = get_pyodbc_connection()
    cursor = conn.cursor()
    sql_content = ""

    # Step 1: Add new business columns
    for _, row in standard_columns.iterrows():
        table_name = row['TABLE_NAME']
        column_name = row['COLUMN_NAME']
        er_data_type = clean_data_type(row.get('DATA_TYPE', ''))
        sql_data_type = type_conversion_map.get(er_data_type, 'NVARCHAR(256)')

        sql_stmt = f"""
IF EXISTS (SELECT * FROM sys.tables WHERE name = '{table_name}')
BEGIN
    ALTER TABLE [{table_name}] ADD [{column_name}] {sql_data_type};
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

    # Step 2: Drop columns from new schema
    for _, row in removed_columns.iterrows():
        try:
            prev_data_type = row.get('DATA_TYPE_x', row.get('DATA_TYPE_y', 'UNKNOWN'))
            drop_stmt = f"""
    IF EXISTS (SELECT * FROM sys.tables WHERE name = '{row['TABLE_NAME']}')
    BEGIN
        ALTER TABLE [{row['TABLE_NAME']}] DROP COLUMN [{row['COLUMN_NAME']}];
        INSERT INTO SchemaVersions (ChangeDate, ChangedBy, ChangeType, TableName, ColumnName, PreviousDataType, NewDataType, Notes)
        VALUES (GETDATE(), SYSTEM_USER, 'ColumnDrop', '{row['TABLE_NAME']}', '{row['COLUMN_NAME']}', '{prev_data_type}', NULL, 'Dropped column.');
    END
    """
            print(f"Executing DROP COLUMN:\n{drop_stmt}")
            cursor.execute(drop_stmt)
            conn.commit()
            sql_content += drop_stmt + "\n"
        except Exception as e:
            print(f"[ERROR] Failed to drop column {row['COLUMN_NAME']} from {row['TABLE_NAME']}: {e}")

    # Step 3: Add ghost columns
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
IF EXISTS (SELECT * FROM sys.tables WHERE name = '{table_name}')
AND NOT EXISTS (
    SELECT 1 FROM sys.columns
    WHERE Name = '{column_name}' AND Object_ID = OBJECT_ID('{table_name}')
)
BEGIN
    ALTER TABLE [{table_name}] ADD [{column_name}] {data_type};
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

    # Step 4: Upload all changes
    if sql_content.strip():
        upload_sql_script_to_storage(sql_content, script_name="add_and_drop_columns.sql")
        print("Uploaded add_and_drop_columns.sql to Azure Storage.")
    else:
        print("No columns changed, no add_and_drop_columns.sql uploaded.")


if __name__ == "__main__":
    main()

 