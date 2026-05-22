"""
Airflow DAG migrated from ADO Pipeline: only_schema_evolution_dbo/master.yml
"""

import os
import sys
import runpy
from datetime import datetime

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator


# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
DAG_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(DAG_DIR)


# ---------------------------------------------------------------------------
# Helper – runs a Python script by repo-relative path
# ---------------------------------------------------------------------------

# The canonical env var names that every Python script reads
ENV_VAR_NAMES = [
    "DB_SERVER",
    "DB_DATABASE",
    "DB_DRIVER",
    "DB_USER",
    "DB_PASSWORD",
    "AZURE_CONNECTION_STRING",
    "CONTAINER_NAME",
]

def run_script(relative_script_path: str, env_prefix: str = ""):
    """
    Execute a Python script located in the same repo as the dags folder.

    Parameters
    ----------
    relative_script_path : str
        Path relative to the repo root.
    env_prefix : str
        If provided, Airflow Variables are looked up as
        ``<VAR_NAME><env_prefix>``  (e.g. "DB_SERVER_HC")
        but are injected into os.environ under the original name
        (e.g. "DB_SERVER") so the scripts work unchanged.
    """
    if REPO_ROOT not in sys.path:
        sys.path.insert(0, REPO_ROOT)

    script_path = os.path.join(REPO_ROOT, relative_script_path)
    if not os.path.isfile(script_path):
        raise FileNotFoundError(f"Script not found: {script_path}")

    for var_name in ENV_VAR_NAMES:
        airflow_key = f"{var_name}{env_prefix}"   # e.g. "DB_SERVER_HC"
        os.environ[var_name] = Variable.get(airflow_key)

    runpy.run_path(script_path, run_name="__main__")


# ---------------------------------------------------------------------------
# Default arguments
# ---------------------------------------------------------------------------
default_args = {
    "depends_on_past": False,
}


# ============================================================================
# DAG 1 – RunDBOMasterLoad1  (active job)
# ============================================================================
with DAG(
    dag_id="dbo_master_load",
    default_args=default_args,
    description="Schema evolution & table management for the DBO layer",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "dbo", "master-data"],
) as dag:

    # -------------------------------------------------------------------
    # 1. SCHEMA PROCESS
    # -------------------------------------------------------------------

    run_the_two_schemas = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
        ],
    )

    generate_new_schema = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
        ],
    )

    manage_schemas = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
        ],
    )

    schema_validation = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
        ],
    )

    schema_monitoring = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
        ],
    )

    # -------------------------------------------------------------------
    # 2. CREATE / ALTER / DATATYPES / HISTORICAL DATA
    # -------------------------------------------------------------------

    create_tables = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
        ],
    )

    change_data_types = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
        ],
    )

    alter_columns = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
        ],
    )

    dml_trigger_on_table = PythonOperator(
        task_id="dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
        ],
    )

    # -------------------------------------------------------------------
    # 3. MASTER TABLES PROCESS
    # -------------------------------------------------------------------

    master_tables_product = PythonOperator(
        task_id="master_tables_product",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/master_tables_product.py",
        ],
    )

    master_tables_location = PythonOperator(
        task_id="master_tables_location",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/master_tables_location.py",
        ],
    )

    master_tables_supplier = PythonOperator(
        task_id="master_tables_supplier",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/master_tables_supplier.py",
        ],
    )

    master_product_location = PythonOperator(
        task_id="master_product_location",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/master_product_location.py"
        ],
    )

    # -------------------------------------------------------------------
    # 4. VALIDATION & CLEANUP
    # -------------------------------------------------------------------

    load_validation = PythonOperator(
        task_id="load_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/load_validation.py",
        ],
    )

    update_timestamp = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
        ],
    )

    delete_tmp_schema = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
        ],
    )

    # -------------------------------------------------------------------
    # DEPENDENCIES
    # -------------------------------------------------------------------
    (
        run_the_two_schemas
        >> generate_new_schema
        >> manage_schemas
        >> schema_validation
        >> schema_monitoring
        >> create_tables
        >> change_data_types
        >> alter_columns
        >> dml_trigger_on_table
        >> master_tables_product
        >> master_tables_location
        >> master_tables_supplier
        >> master_product_location
        >> load_validation
        >> update_timestamp
        >> delete_tmp_schema
    )


# ============================================================================
# DAG 2 – DBOMasterLoadHEDNOCT  (commented-out job, uses _HC suffix)
# DISABLED!!
# ============================================================================
with DAG(
    dag_id="dbo_master_load_HC",
    default_args=default_args,
    description="Schema evolution & table management for the DBO layer – HEDNO CT",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "dbo", "master-data", "hedno-ct", "disabled"],
) as dag_hc:

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state=create) would go here

    # -------------------------------------------------------------------
    # 1. SCHEMA PROCESS
    # -------------------------------------------------------------------

    run_the_two_schemas_hc = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
            "_HC",
        ],
    )

    generate_new_schema_hc = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
            "_HC",
        ],
    )

    manage_schemas_hc = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
            "_HC",
        ],
    )

    schema_validation_hc = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
            "_HC",
        ],
    )

    schema_monitoring_hc = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
            "_HC",
        ],
    )

    # -------------------------------------------------------------------
    # 2. CREATE / ALTER / DATATYPES / HISTORICAL DATA
    # -------------------------------------------------------------------

    create_tables_hc = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
            "_HC",
        ],
    )

    change_data_types_hc = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
            "_HC",
        ],
    )

    alter_columns_hc = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
            "_HC",
        ],
    )

    dml_trigger_on_table_hc = PythonOperator(
        task_id="dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
            "_HC",
        ],
    )

    # -------------------------------------------------------------------
    # 3. MASTER TABLES PROCESS
    # -------------------------------------------------------------------

    master_tables_product_hc = PythonOperator(
        task_id="master_tables_product",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/master_tables_product.py",
            "_HC",
        ],
    )

    master_tables_location_hc = PythonOperator(
        task_id="master_tables_location",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/master_tables_location.py",
            "_HC",
        ],
    )

    master_tables_supplier_hc = PythonOperator(
        task_id="master_tables_supplier",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/master_tables_supplier.py",
            "_HC",
        ],
    )

    master_product_location_hc = PythonOperator(
        task_id="master_product_location",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/master_product_location.py"
            "_HC",
        ],
        
    )

    # -------------------------------------------------------------------
    # 4. VALIDATION & CLEANUP
    # -------------------------------------------------------------------

    load_validation_hc = PythonOperator(
        task_id="load_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/load_validation.py",
            "_HC",
        ],
    )

    update_timestamp_hc = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
            "_HC",
        ],
    )

    delete_tmp_schema_hc = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
            "_HC",
        ],
    )

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state=delete) would go here

    # -------------------------------------------------------------------
    # DEPENDENCIES
    # -------------------------------------------------------------------
    (
        run_the_two_schemas_hc
        >> generate_new_schema_hc
        >> manage_schemas_hc
        >> schema_validation_hc
        >> schema_monitoring_hc
        >> create_tables_hc
        >> change_data_types_hc
        >> alter_columns_hc
        >> dml_trigger_on_table_hc
        >> master_tables_product_hc
        >> master_tables_location_hc
        >> master_tables_supplier_hc
        >> master_product_location_hc
        >> load_validation_hc
        >> update_timestamp_hc
        >> delete_tmp_schema_hc
    )
