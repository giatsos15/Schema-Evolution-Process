import pandas as pd
from schema_evolution_raw.Scripts.schema_evolution_process.schema_utils import get_initial_schema_df, get_new_schema_df
from schema_evolution_raw.Scripts.connection.db_helper import get_pyodbc_connection
from schema_evolution_raw.Scripts.azure.azure_utils import upload_sql_script_to_storage
from schema_evolution_raw.Scripts.load_restore_backup.data_mapping import type_conversion_map


def main():
    # 1. Read schemas from local files (via schema_utils)
    old_schema = get_initial_schema_df()
    new_schema = get_new_schema_df()
    print(old_schema)
    # 2. Find new tables that exist in the new schema but not in the old one
    new_tables = set(new_schema['TABLE_NAME']) - set(old_schema['TABLE_NAME'])

    if not new_tables:
        print("No new tables found for creation.")
        return

    # 3. Connect to the database
    conn = get_pyodbc_connection()
    cursor = conn.cursor()

    # Create raw schema
    schema_name = 'raw'
    create_schema_sql = f"""
    IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '{schema_name}')
    BEGIN
        EXEC('CREATE SCHEMA {schema_name}')
    END
    """
    try:
        cursor.execute(create_schema_sql)
        conn.commit()
        print(f"Schema '{schema_name}' ensured.")
    except Exception as err:
        print(f"Error creating schema '{schema_name}': {err}")
        cursor.close()
        conn.close()
        return

    # 4. Create SQL script as string
    sql_content = ""
    for table in new_tables:
        df = new_schema[new_schema['TABLE_NAME'] == table]
        cols = []
        pk_cols = []
        fk_constraints = []
        for _, r in df.iterrows():
            # Data type mapping
            data_type = type_conversion_map.get(r.get('DATA_TYPE', '').lower(), 'NVARCHAR(256)')
            col_def = f"[{r['COLUMN_NAME']}] {data_type}"
            # Primary key
            if 'PRIMARY KEY' in r['CONSTRAINT']:
                pk_cols.append(r['COLUMN_NAME'])
            cols.append(col_def)
            # Foreign key
            if 'FOREIGN KEY' in r['CONSTRAINT']:
                pass

        # Primary key constraint (table-level)
        if pk_cols:
            pk_str = ", ".join(f"[{col}]" for col in pk_cols)
            cols.append(f"CONSTRAINT PK_{table} PRIMARY KEY ({pk_str})")

        # Foreign key constraints (table-level)
        for fk in fk_constraints:
            cols.append(fk)

        columns_sql = ",\n  ".join(cols)
        # Create table on raw schema
        create_sql = f"CREATE TABLE [{schema_name}].[{table}] (\n  {columns_sql}\n);"
        sql_content += f"{create_sql}\n\n"

        # Execute on db
        print(f"Executing:\n{create_sql}")
        try:
            cursor.execute(create_sql)
            conn.commit()
            print(f"Table {table} created.")
        except Exception as sql_err:
            print(f"Error creating table {table}: {sql_err}")

    cursor.close()
    conn.close()

    # 5. Upload the script to Storage (regardless of whether it was executed)
    upload_sql_script_to_storage(sql_content, script_name="new_tables.sql")
    print("new_tables.sql uploaded to Azure Storage.")


if __name__ == "__main__":
    main()
