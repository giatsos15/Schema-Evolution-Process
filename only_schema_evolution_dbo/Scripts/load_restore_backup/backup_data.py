import pandas as pd
import os
from only_schema_evolution_dbo.Scripts.schema_evolution_process.schema_utils import get_initial_schema_df
from only_schema_evolution_dbo.Scripts.azure.azure_utils import upload_sql_script_to_storage
from only_schema_evolution_dbo.Scripts.connection.db_helper import get_pyodbc_connection

schema = os.environ.get('schema')

def main():
    # 1. Read the initial schema from a local file
    old_schema = get_initial_schema_df()

    sql_content = ""
    # 2. Connect to the database
    conn = get_pyodbc_connection()
    cursor = conn.cursor()

    # 3. For each table in the schema, create a backup table and copy the data
    for table in old_schema['TABLE_NAME'].unique():
        backup_table = f"{table}_BACKUP"
        sql_stmt = (
            f"IF OBJECT_ID('{schema}.{backup_table}', 'U') IS NULL\n"
            f"BEGIN\n"
            f"SELECT * INTO [{schema}].[{backup_table}] FROM [{schema}].[{table}] WHERE 1=0;\n"
            f"END\n"
            f"INSERT INTO [{schema}].[{backup_table}] SELECT * FROM [{schema}].[{table}];\n\n"
        )
        sql_content += sql_stmt

        # --- Execute the SQL on the database ---
        try:
            print(f"Executing:\n{sql_stmt}")
            cursor.execute(sql_stmt)
            conn.commit()
            print(f"Backup for table {table} created/updated.")
        except Exception as e:
            print(f"Error creating backup for table {table}: {e}")

    cursor.close()
    conn.close()

    # 4. Upload the script to Storage
    upload_sql_script_to_storage(sql_content, script_name="backup_data.sql")
    print("backup_data.sql uploaded to Azure Storage.")


if __name__ == "__main__":
    main()

 