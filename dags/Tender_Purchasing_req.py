"""
Airflow DAG migrated from ADO Pipeline: only_schema_evolution_dbo/tender_and_purchase_requitision.yaml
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


# ===========================================================================
# DAG 1 – Tender Job  (commented out in YAML)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="Tender_Job",
    default_args=default_args,
    description="Schema evolution and Tender ingestion for the DBO SQL Server layer with Blob auditing",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["dbo", "schema-evolution", "tender", "disabled"],
) as dag_tender:

    run_the_two_schemas_t = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
        ],
    )

    generate_new_schema_t = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
        ],
    )

    manage_schemas_t = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
        ],
    )

    schema_validation_t = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
        ],
    )

    schema_monitoring_t = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
        ],
    )

    create_tables_t = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
        ],
    )

    change_data_types_t = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
        ],
    )

    alter_columns_t = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
        ],
    )

    dml_trigger_on_table_t = PythonOperator(
        task_id="dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
        ],
    )

    tender_ingestion_t = PythonOperator(
        task_id="tender_ingestion",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/tender.py",
        ],
    )

    update_timestamp_t = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
        ],
    )

    delete_tmp_schema_t = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
        ],
    )

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        run_the_two_schemas_t
        >> generate_new_schema_t
        >> manage_schemas_t
        >> schema_validation_t
        >> schema_monitoring_t
        >> create_tables_t
        >> change_data_types_t
        >> alter_columns_t
        >> dml_trigger_on_table_t
        >> tender_ingestion_t
        >> update_timestamp_t
        >> delete_tmp_schema_t
    )


# ===========================================================================
# DAG 2 – Purchase Requisition Job  (active in YAML)
# ===========================================================================
with DAG(
    dag_id="Purchase_Requisition_Job",
    default_args=default_args,
    description="Schema evolution and Purchase Requisition ingestion for the DBO SQL Server layer with Blob auditing",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["dbo", "schema-evolution", "purchase-requisition"],
) as dag_pr:

    run_the_two_schemas_pr = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
        ],
    )

    generate_new_schema_pr = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
        ],
    )

    manage_schemas_pr = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
        ],
    )

    schema_validation_pr = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
        ],
    )

    schema_monitoring_pr = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
        ],
    )

    create_tables_pr = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
        ],
    )

    change_data_types_pr = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
        ],
    )

    alter_columns_pr = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
        ],
    )

    dml_trigger_on_table_pr = PythonOperator(
        task_id="dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
        ],
    )

    purchase_requisition_pr = PythonOperator(
        task_id="purchase_requisition",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/purchase_requisition.py",
        ],
    )

    update_timestamp_pr = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
        ],
    )

    delete_tmp_schema_pr = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
        ],
    )

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        run_the_two_schemas_pr
        >> generate_new_schema_pr
        >> manage_schemas_pr
        >> schema_validation_pr
        >> schema_monitoring_pr
        >> create_tables_pr
        >> change_data_types_pr
        >> alter_columns_pr
        >> dml_trigger_on_table_pr
        >> purchase_requisition_pr
        >> update_timestamp_pr
        >> delete_tmp_schema_pr
    )


# ===========================================================================
# DAG 3 – HEDNO CT Tender Job  (commented out in YAML, uses _HC suffix)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="DBOTenderLoad_HC",
    default_args=default_args,
    description="HEDNO CT schema evolution and Tender ingestion (HC environment)",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["dbo", "schema-evolution", "tender", "hedno-ct", "disabled"],
) as dag_tender_hc:

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: create, name: PipelineWlistDBOTender) has no Airflow equivalent.

    run_the_two_schemas_thc = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
            "_HC",
        ],
    )

    generate_new_schema_thc = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
            "_HC",
        ],
    )

    manage_schemas_thc = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
            "_HC",
        ],
    )

    schema_validation_thc = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
            "_HC",
        ],
    )

    schema_monitoring_thc = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
            "_HC",
        ],
    )

    create_tables_thc = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
            "_HC",
        ],
    )

    change_data_types_thc = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
            "_HC",
        ],
    )

    alter_columns_thc = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
            "_HC",
        ],
    )

    dml_trigger_on_table_thc = PythonOperator(
        task_id="dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
            "_HC",
        ],
    )

    tender_ingestion_thc = PythonOperator(
        task_id="tender_ingestion",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/tender.py",
            "_HC",
        ],
    )

    update_timestamp_thc = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
            "_HC",
        ],
    )

    delete_tmp_schema_thc = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
            "_HC",
        ],
    )

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: delete, name: PipelineWlistDBOTender) has no Airflow equivalent.

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        run_the_two_schemas_thc
        >> generate_new_schema_thc
        >> manage_schemas_thc
        >> schema_validation_thc
        >> schema_monitoring_thc
        >> create_tables_thc
        >> change_data_types_thc
        >> alter_columns_thc
        >> dml_trigger_on_table_thc
        >> tender_ingestion_thc
        >> update_timestamp_thc
        >> delete_tmp_schema_thc
    )


# ===========================================================================
# DAG 4 – HEDNO CT Purchase Requisition Job  (commented out in YAML, uses _HC suffix)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="DBOPrLoad_HC",
    default_args=default_args,
    description="HEDNO CT schema evolution and Purchase Requisition ingestion (HC environment)",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["dbo", "schema-evolution", "purchase-requisition", "hedno-ct", "disabled"],
) as dag_pr_hc:

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: create, name: PipelineWlistDBOPR) has no Airflow equivalent.

    run_the_two_schemas_prhc = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
            "_HC",
        ],
    )

    generate_new_schema_prhc = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
            "_HC",
        ],
    )

    manage_schemas_prhc = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
            "_HC",
        ],
    )

    schema_validation_prhc = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
            "_HC",
        ],
    )

    schema_monitoring_prhc = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
            "_HC",
        ],
    )

    create_tables_prhc = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
            "_HC",
        ],
    )

    change_data_types_prhc = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
            "_HC",
        ],
    )

    alter_columns_prhc = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
            "_HC",
        ],
    )

    dml_trigger_on_table_prhc = PythonOperator(
        task_id="dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
            "_HC",
        ],
    )

    purchase_requisition_prhc = PythonOperator(
        task_id="purchase_requisition",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/purchase_requisition.py",
            "_HC",
        ],
    )

    update_timestamp_prhc = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
            "_HC",
        ],
    )

    delete_tmp_schema_prhc = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
            "_HC",
        ],
    )

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: delete, name: PipelineWlistDBOPR) has no Airflow equivalent.

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        run_the_two_schemas_prhc
        >> generate_new_schema_prhc
        >> manage_schemas_prhc
        >> schema_validation_prhc
        >> schema_monitoring_prhc
        >> create_tables_prhc
        >> change_data_types_prhc
        >> alter_columns_prhc
        >> dml_trigger_on_table_prhc
        >> purchase_requisition_prhc
        >> update_timestamp_prhc
        >> delete_tmp_schema_prhc
    )