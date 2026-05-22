"""
Airflow DAG migrated from ADO Pipeline: schema_evolution_raw/raw_master_load.yml
"""

import os
import sys
import runpy
from datetime import datetime

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator, ShortCircuitOperator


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


# =========================================================================
# DAG 1 – Runrawload  (job: Runrawload)
# =========================================================================
with DAG(
    dag_id="raw_master_load",
    default_args=default_args,
    description="Schema evolution & table management for the Raw layer",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "raw"],
) as dag:

    # -------------------------------------------------------------------
    # 1. SCHEMA PROCESS
    # -------------------------------------------------------------------

    run_the_two_schemas = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/run_the_two_schemas.py"
        ],
    )

    generate_new_schema = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/generate_new_schema.py"
        ],
    )

    manage_schemas = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/manage_schemas.py"
        ],
    )

    # Gate task to check if schema diff was created; if not, skip schema_validation
    def _schema_diff_created(**context):
        value = context["ti"].xcom_pull(
            task_ids="manage_schemas",
            key="SCHEMA_DIFF_CREATED",
        )
        return value == "true"

    check_schema_diff = ShortCircuitOperator(
        task_id="check_schema_diff",
        python_callable=_schema_diff_created,
        ignore_downstream_trigger_rules=False,
    )

    schema_validation = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/schema_validation.py"
        ],
    )

    schema_monitoring = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/schema_monitoring.py"
        ],
        trigger_rule="none_failed",
    )

    # -------------------------------------------------------------------
    # 2. TABLE PROCESS
    # -------------------------------------------------------------------

    # historical_data = PythonOperator(
    #     task_id="historical_data",
    #     python_callable=run_script,
    #     op_args=[
    #         "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/historical_data.py"
    #     ],
    # )

    create_tables = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/create_tables.py"
        ],
    )

    change_data_types = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/change_data_types.py"
        ],
    )

    alter_columns = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/alter_columns.py"
        ],
    )

    dml_trigger = PythonOperator(
        task_id="dml_trigger",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py"
        ],
    )

    # -------------------------------------------------------------------
    # 3. DATA PROCESS
    # -------------------------------------------------------------------

    load_data = PythonOperator(
        task_id="load_data",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/load_restore_backup/load_data.py"
        ],
    )

    # load_validation = PythonOperator(
    #     task_id="load_validation",
    #     python_callable=run_script,
    #     op_args=[
    #         "schema_evolution_raw/Scripts/load_restore_backup/load_validation.py"
    #     ],
    # )

    # backup_data = PythonOperator(
    #     task_id="backup_data",
    #     python_callable=run_script,
    #     op_args=[
    #         "schema_evolution_raw/Scripts/load_restore_backup/backup_data.py"
    #     ],
    # )

    update_timestamp = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/load_restore_backup/update_timestamp.py"
        ],
    )

    # -------------------------------------------------------------------
    # 4. CLEANUP
    # -------------------------------------------------------------------

    delete_tmp_schema = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/delete_tmp_schema.py"
        ],
    )

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        run_the_two_schemas
        >> generate_new_schema
        >> manage_schemas
        >> check_schema_diff
        >> schema_validation
        >> schema_monitoring
        # >> historical_data
        >> create_tables
        >> change_data_types
        >> alter_columns
        >> dml_trigger
        >> load_data
        # >> load_validation
        # >> backup_data
        >> update_timestamp
        >> delete_tmp_schema
    )


# =========================================================================
# DAG 2 – RawLoadHEDNOCT  (job: RawLoadHEDNOCT, env_prefix="_HC")
# DISABLED!!
# =========================================================================
with DAG(
    dag_id="raw_master_load_HC",
    default_args=default_args,
    description="Schema evolution & table management for the Raw layer – HEDNO CT",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "raw", "hedno-ct", "disabled"],
) as dag_hc:

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: create) has no Airflow equivalent.

    # -------------------------------------------------------------------
    # 1. SCHEMA PROCESS
    # -------------------------------------------------------------------

    hc_run_the_two_schemas = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/run_the_two_schemas.py",
            "_HC",
        ],
    )

    hc_generate_new_schema = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/generate_new_schema.py",
            "_HC",
        ],
    )

    hc_manage_schemas = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/manage_schemas.py",
            "_HC",
        ],
    )

    hc_schema_validation = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/schema_validation.py",
            "_HC",
        ],
    )

    hc_schema_monitoring = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/schema_monitoring.py",
            "_HC",
        ],
    )

    # -------------------------------------------------------------------
    # 2. TABLE PROCESS
    # -------------------------------------------------------------------

    hc_historical_data = PythonOperator(
        task_id="historical_data",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/historical_data.py",
            "_HC",
        ],
    )

    hc_create_tables = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/create_tables.py",
            "_HC",
        ],
    )

    hc_change_data_types = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
            "_HC",
        ],
    )

    hc_alter_columns = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
            "_HC",
        ],
    )

    hc_dml_trigger = PythonOperator(
        task_id="dml_trigger",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
            "_HC",
        ],
    )

    # -------------------------------------------------------------------
    # 3. DATA PROCESS
    # -------------------------------------------------------------------

    hc_load_data = PythonOperator(
        task_id="load_data",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/load_restore_backup/load_data.py",
            "_HC",
        ],
    )

    hc_load_validation = PythonOperator(
        task_id="load_validation",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/load_restore_backup/load_validation.py",
            "_HC",
        ],
    )

    hc_backup_data = PythonOperator(
        task_id="backup_data",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/load_restore_backup/backup_data.py",
            "_HC",
        ],
    )

    hc_update_timestamp = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/load_restore_backup/update_timestamp.py",
            "_HC",
        ],
    )

    # -------------------------------------------------------------------
    # 4. CLEANUP
    # -------------------------------------------------------------------

    hc_delete_tmp_schema = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "schema_evolution_raw/Scripts/schema_evolution_process/delete_tmp_schema.py",
            "_HC",
        ],
    )

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: delete) has no Airflow equivalent.

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        hc_run_the_two_schemas
        >> hc_generate_new_schema
        >> hc_manage_schemas
        >> hc_schema_validation
        >> hc_schema_monitoring
        >> hc_historical_data
        >> hc_create_tables
        >> hc_change_data_types
        >> hc_alter_columns
        >> hc_dml_trigger
        >> hc_load_data
        >> hc_load_validation
        >> hc_backup_data
        >> hc_update_timestamp
        >> hc_delete_tmp_schema
    )
