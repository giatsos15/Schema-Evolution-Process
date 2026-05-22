import pandas as pd
from only_schema_evolution_dbo.Scripts.schema_evolution_process.schema_utils import get_initial_schema_df, get_new_schema_df
from only_schema_evolution_dbo.Scripts.azure.azure_utils import upload_sql_script_to_storage
from only_schema_evolution_dbo.Scripts.connection.db_helper import get_pyodbc_connection
from only_schema_evolution_dbo.Scripts.load_restore_backup.data_mapping import type_conversion_map  

old_schema = get_initial_schema_df()
new_schema = get_new_schema_df()

changed_data_types = pd.merge(
    new_schema, old_schema,
    on=['TABLE_NAME', 'COLUMN_NAME'],
    suffixes=('_new', '_old')
)
changed_data_types = changed_data_types[
    changed_data_types['DATA_TYPE_new'] != changed_data_types['DATA_TYPE_old']
]

sql_content = ""

# --- Connect to the database ---
conn = get_pyodbc_connection()
cursor = conn.cursor()

for _, row in changed_data_types.iterrows():
    new_type = type_conversion_map.get(str(row['DATA_TYPE_new']).lower(), 'NVARCHAR(256)')
    old_type = type_conversion_map.get(str(row['DATA_TYPE_old']).lower(), 'NVARCHAR(256)')
    sql_stmt = (
        f"ALTER TABLE {row['TABLE_NAME']} ALTER COLUMN {row['COLUMN_NAME']} {new_type};\n"
        f"INSERT INTO SchemaVersions (ChangeDate, ChangedBy, ChangeType, TableName, ColumnName, PreviousDataType, NewDataType, Notes)\n"
        f"VALUES (GETDATE(), SYSTEM_USER, 'DataTypeChange', '{row['TABLE_NAME']}', '{row['COLUMN_NAME']}', '{old_type}', '{new_type}', 'Changed column data type.');\n"
    )
    sql_content += sql_stmt

    # --- Execute the SQL on the database ---
    try:
        print(f"Executing:\n{sql_stmt}")
        cursor.execute(sql_stmt)
        conn.commit()
        print(f"The type of column {row['COLUMN_NAME']} in table {row['TABLE_NAME']} was changed to {new_type}.")
    except Exception as e:
        print(f"Error changing type of column {row['COLUMN_NAME']} in table {row['TABLE_NAME']}: {e}")

cursor.close()
conn.close()

# --- Upload the script to Storage ---
if not sql_content.strip():
    print("No data type changes detected, no script uploaded.")
else:
    upload_sql_script_to_storage(sql_content, script_name="change_data_types.sql")
    print("change_data_types.sql uploaded to Azure Storage.")
