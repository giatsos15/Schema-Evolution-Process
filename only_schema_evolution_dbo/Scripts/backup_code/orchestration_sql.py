from only_schema_evolution_dbo.Scripts.azure.azure_utils import get_blob_text
from only_schema_evolution_dbo.Scripts.connection.db_helper import get_pyodbc_connection

def execute_sql_from_blob(blob_path):
    sql_text = get_blob_text(blob_path)
    conn = get_pyodbc_connection()
    cursor = conn.cursor()
    sql_commands = sql_text.split(';')
    for command in sql_commands:
        cmd = command.strip()
        if cmd:
            try:
                cursor.execute(cmd)
                conn.commit()
                print(f"Executed: {cmd[:60]}...")
            except Exception as e:
                print(f"Error executing command: {cmd[:60]}...\n{e}")
    cursor.close()
    conn.close()
    print(f"Executed all statements from {blob_path}")