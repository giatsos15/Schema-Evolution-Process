"""
Airflow DAG migrated from ADO Pipeline: only_schema_evolution_dbo/purchase_Requisition_Item_and_tender_purchase_requitision_item.yaml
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
# DAG 1 – runTenderPurchasingreqitem  (active)
# ===========================================================================
with DAG(
    dag_id="Tender_PR_Item_PR_Item",
    default_args=default_args,
    description="Schema evolution and Purchase Requisition Item ingestion for the DBO SQL Server layer with Blob auditing",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["dbo", "schema-evolution", "purchase-requisition-item"],
) as dag:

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

    purchase_requisition_item = PythonOperator(
        task_id="purchase_requisition_item",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/purchase_requisition_item.py",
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
    # Task dependency chain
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
        >> purchase_requisition_item
        >> update_timestamp
        >> delete_tmp_schema
    )


# ===========================================================================
# DAG 2 – tender  (commented out in YAML)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="Tender_PR_Item_Tender",
    default_args=default_args,
    description="Schema evolution and Tender Purchase Requisition Item ingestion for the DBO SQL Server layer with Blob auditing",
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

    tender_purchase_requisition_item_t = PythonOperator(
        task_id="tender_purchase_requisition_item",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/tender_purchase_requisition_item.py",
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
        >> tender_purchase_requisition_item_t
        >> update_timestamp_t
        >> delete_tmp_schema_t
    )


# ===========================================================================
# DAG 3 – DBOPrItemLoadHEDNOCT  (commented out in YAML)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="Tender_PR_Item_DBOPrItemLoad_HC",
    default_args=default_args,
    description="HEDNO CT schema evolution and Purchase Requisition Item ingestion (HC environment)",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["dbo", "schema-evolution", "purchase-requisition-item", "hedno-ct", "disabled"],
) as dag_hc_pr:

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: create,
    #       name: PipelineWlistDBOPRItem) has no Airflow equivalent.

    run_the_two_schemas_hc_pr = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
            "_HC",
        ],
    )

    generate_new_schema_hc_pr = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
            "_HC",
        ],
    )

    manage_schemas_hc_pr = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
            "_HC",
        ],
    )

    schema_validation_hc_pr = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
            "_HC",
        ],
    )

    schema_monitoring_hc_pr = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
            "_HC",
        ],
    )

    create_tables_hc_pr = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
            "_HC",
        ],
    )

    change_data_types_hc_pr = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
            "_HC",
        ],
    )

    alter_columns_hc_pr = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
            "_HC",
        ],
    )

    dml_trigger_on_table_hc_pr = PythonOperator(
        task_id="dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
            "_HC",
        ],
    )

    purchase_requisition_item_hc_pr = PythonOperator(
        task_id="purchase_requisition_item",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/purchase_requisition_item.py",
            "_HC",
        ],
    )

    update_timestamp_hc_pr = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
            "_HC",
        ],
    )

    delete_tmp_schema_hc_pr = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
            "_HC",
        ],
    )

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: delete,
    #       name: PipelineWlistDBOPRItem) has no Airflow equivalent.

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        run_the_two_schemas_hc_pr
        >> generate_new_schema_hc_pr
        >> manage_schemas_hc_pr
        >> schema_validation_hc_pr
        >> schema_monitoring_hc_pr
        >> create_tables_hc_pr
        >> change_data_types_hc_pr
        >> alter_columns_hc_pr
        >> dml_trigger_on_table_hc_pr
        >> purchase_requisition_item_hc_pr
        >> update_timestamp_hc_pr
        >> delete_tmp_schema_hc_pr
    )


# ===========================================================================
# DAG 4 – DBOTenderItemLoadHEDNOCT  (commented out in YAML)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="Tender_PR_Item_DBOTenderItemLoad_HC",
    default_args=default_args,
    description="HEDNO CT schema evolution and Tender Purchase Requisition Item ingestion (HC environment)",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["dbo", "schema-evolution", "tender", "hedno-ct", "disabled"],
) as dag_hc_tender:

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: create,
    #       name: PipelineWlistDBOTenderItem) has no Airflow equivalent.

    run_the_two_schemas_hc_t = PythonOperator(
        task_id="run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
            "_HC",
        ],
    )

    generate_new_schema_hc_t = PythonOperator(
        task_id="generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
            "_HC",
        ],
    )

    manage_schemas_hc_t = PythonOperator(
        task_id="manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
            "_HC",
        ],
    )

    schema_validation_hc_t = PythonOperator(
        task_id="schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
            "_HC",
        ],
    )

    schema_monitoring_hc_t = PythonOperator(
        task_id="schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
            "_HC",
        ],
    )

    create_tables_hc_t = PythonOperator(
        task_id="create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
            "_HC",
        ],
    )

    change_data_types_hc_t = PythonOperator(
        task_id="change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
            "_HC",
        ],
    )

    alter_columns_hc_t = PythonOperator(
        task_id="alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
            "_HC",
        ],
    )

    dml_trigger_on_table_hc_t = PythonOperator(
        task_id="dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
            "_HC",
        ],
    )

    tender_purchase_requisition_item_hc_t = PythonOperator(
        task_id="tender_purchase_requisition_item",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/tender_purchase_requisition_item.py",
            "_HC",
        ],
    )

    update_timestamp_hc_t = PythonOperator(
        task_id="update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
            "_HC",
        ],
    )

    delete_tmp_schema_hc_t = PythonOperator(
        task_id="delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
            "_HC",
        ],
    )

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: delete,
    #       name: PipelineWlistDBOTenderItem) has no Airflow equivalent.

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        run_the_two_schemas_hc_t
        >> generate_new_schema_hc_t
        >> manage_schemas_hc_t
        >> schema_validation_hc_t
        >> schema_monitoring_hc_t
        >> create_tables_hc_t
        >> change_data_types_hc_t
        >> alter_columns_hc_t
        >> dml_trigger_on_table_hc_t
        >> tender_purchase_requisition_item_hc_t
        >> update_timestamp_hc_t
        >> delete_tmp_schema_hc_t
    )
