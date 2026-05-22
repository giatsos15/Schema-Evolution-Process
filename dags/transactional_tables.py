"""
Airflow DAG migrated from ADO Pipeline: only_schema_evolution_dbo/transactional.yml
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
# DAG 1 – demand  (YAML job: demand – fully commented out)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="transactional_demand",
    default_args=default_args,
    description="DBO schema evolution and Demand data load",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "dbo", "demand", "disabled"],
) as demand_dag:

    demand_run_the_two_schemas = PythonOperator(
        task_id="demand_run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
        ],
    )

    demand_generate_new_schema = PythonOperator(
        task_id="demand_generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
        ],
    )

    demand_manage_schemas = PythonOperator(
        task_id="demand_manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
        ],
    )

    demand_schema_validation = PythonOperator(
        task_id="demand_schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
        ],
    )

    demand_schema_monitoring = PythonOperator(
        task_id="demand_schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
        ],
    )

    demand_create_tables = PythonOperator(
        task_id="demand_create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
        ],
    )

    demand_change_data_types = PythonOperator(
        task_id="demand_change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
        ],
    )

    demand_alter_columns = PythonOperator(
        task_id="demand_alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
        ],
    )

    demand_dml_trigger_on_table = PythonOperator(
        task_id="demand_dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
        ],
    )

    demand_data_ingestion = PythonOperator(
        task_id="demand_data_ingestion",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/demand.py",
        ],
    )

    demand_update_timestamp = PythonOperator(
        task_id="demand_update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
        ],
    )

    demand_delete_tmp_schema = PythonOperator(
        task_id="demand_delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
        ],
    )

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        demand_run_the_two_schemas
        >> demand_generate_new_schema
        >> demand_manage_schemas
        >> demand_schema_validation
        >> demand_schema_monitoring
        >> demand_create_tables
        >> demand_change_data_types
        >> demand_alter_columns
        >> demand_dml_trigger_on_table
        >> demand_data_ingestion
        >> demand_update_timestamp
        >> demand_delete_tmp_schema
    )


# ===========================================================================
# DAG 2 – inventory  (YAML job: inventory – fully commented out)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="transactional_inventory",
    default_args=default_args,
    description="DBO schema evolution and Inventory data load",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "dbo", "inventory", "disabled"],
) as inventory_dag:

    inventory_run_the_two_schemas = PythonOperator(
        task_id="inventory_run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
        ],
    )

    inventory_generate_new_schema = PythonOperator(
        task_id="inventory_generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
        ],
    )

    inventory_manage_schemas = PythonOperator(
        task_id="inventory_manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
        ],
    )

    inventory_schema_validation = PythonOperator(
        task_id="inventory_schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
        ],
    )

    inventory_schema_monitoring = PythonOperator(
        task_id="inventory_schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
        ],
    )

    inventory_create_tables = PythonOperator(
        task_id="inventory_create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
        ],
    )

    inventory_change_data_types = PythonOperator(
        task_id="inventory_change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
        ],
    )

    inventory_alter_columns = PythonOperator(
        task_id="inventory_alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
        ],
    )

    inventory_dml_trigger_on_table = PythonOperator(
        task_id="inventory_dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
        ],
    )

    inventory_data_ingestion = PythonOperator(
        task_id="inventory_data_ingestion",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/inventory.py",
        ],
    )

    inventory_update_timestamp = PythonOperator(
        task_id="inventory_update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
        ],
    )

    inventory_delete_tmp_schema = PythonOperator(
        task_id="inventory_delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
        ],
    )

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        inventory_run_the_two_schemas
        >> inventory_generate_new_schema
        >> inventory_manage_schemas
        >> inventory_schema_validation
        >> inventory_schema_monitoring
        >> inventory_create_tables
        >> inventory_change_data_types
        >> inventory_alter_columns
        >> inventory_dml_trigger_on_table
        >> inventory_data_ingestion
        >> inventory_update_timestamp
        >> inventory_delete_tmp_schema
    )


# ===========================================================================
# DAG 3 – replenishment_shipments  (YAML job: replenishment_shipments – fully commented out)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="transactional_replenishment_shipments",
    default_args=default_args,
    description="DBO schema evolution and Replenishment Shipments data load",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "dbo", "replenishment-shipments", "disabled"],
) as repl_ship_dag:

    repl_ship_run_the_two_schemas = PythonOperator(
        task_id="repl_ship_run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
        ],
    )

    repl_ship_generate_new_schema = PythonOperator(
        task_id="repl_ship_generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
        ],
    )

    repl_ship_manage_schemas = PythonOperator(
        task_id="repl_ship_manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
        ],
    )

    repl_ship_schema_validation = PythonOperator(
        task_id="repl_ship_schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
        ],
    )

    repl_ship_schema_monitoring = PythonOperator(
        task_id="repl_ship_schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
        ],
    )

    repl_ship_create_tables = PythonOperator(
        task_id="repl_ship_create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
        ],
    )

    repl_ship_change_data_types = PythonOperator(
        task_id="repl_ship_change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
        ],
    )

    repl_ship_alter_columns = PythonOperator(
        task_id="repl_ship_alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
        ],
    )

    repl_ship_dml_trigger_on_table = PythonOperator(
        task_id="repl_ship_dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
        ],
    )

    repl_ship_data_ingestion = PythonOperator(
        task_id="repl_ship_data_ingestion",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/replenishment_shipments.py",
        ],
    )

    repl_ship_update_timestamp = PythonOperator(
        task_id="repl_ship_update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
        ],
    )

    repl_ship_delete_tmp_schema = PythonOperator(
        task_id="repl_ship_delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
        ],
    )

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        repl_ship_run_the_two_schemas
        >> repl_ship_generate_new_schema
        >> repl_ship_manage_schemas
        >> repl_ship_schema_validation
        >> repl_ship_schema_monitoring
        >> repl_ship_create_tables
        >> repl_ship_change_data_types
        >> repl_ship_alter_columns
        >> repl_ship_dml_trigger_on_table
        >> repl_ship_data_ingestion
        >> repl_ship_update_timestamp
        >> repl_ship_delete_tmp_schema
    )


# ===========================================================================
# DAG 4 – DBODemandLoadHEDNOCT  (YAML job: DBODemandLoadHEDNOCT – active)
# ===========================================================================
with DAG(
    dag_id="transactional_dbo_demand_load_HC",
    default_args=default_args,
    description="HEDNO CT schema evolution and Demand data load",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "dbo", "demand", "hedno-ct"],
) as hc_demand_dag:

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: create, name: PipelineWlistDBODemand) has no Airflow equivalent

    hc_demand_run_the_two_schemas = PythonOperator(
        task_id="hc_demand_run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
            "_HC",
        ],
    )

    hc_demand_generate_new_schema = PythonOperator(
        task_id="hc_demand_generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
            "_HC",
        ],
    )

    hc_demand_manage_schemas = PythonOperator(
        task_id="hc_demand_manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
            "_HC",
        ],
    )

    hc_demand_schema_validation = PythonOperator(
        task_id="hc_demand_schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
            "_HC",
        ],
    )

    hc_demand_schema_monitoring = PythonOperator(
        task_id="hc_demand_schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
            "_HC",
        ],
    )

    hc_demand_create_tables = PythonOperator(
        task_id="hc_demand_create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
            "_HC",
        ],
    )

    hc_demand_change_data_types = PythonOperator(
        task_id="hc_demand_change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
            "_HC",
        ],
    )

    hc_demand_alter_columns = PythonOperator(
        task_id="hc_demand_alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
            "_HC",
        ],
    )

    hc_demand_dml_trigger_on_table = PythonOperator(
        task_id="hc_demand_dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
            "_HC",
        ],
    )

    hc_demand_data_ingestion = PythonOperator(
        task_id="hc_demand_data_ingestion",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/demand.py",
            "_HC",
        ],
    )

    hc_demand_update_timestamp = PythonOperator(
        task_id="hc_demand_update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
            "_HC",
        ],
    )

    hc_demand_delete_tmp_schema = PythonOperator(
        task_id="hc_demand_delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
            "_HC",
        ],
    )

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: delete, name: PipelineWlistDBODemand) has no Airflow equivalent

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        hc_demand_run_the_two_schemas
        >> hc_demand_generate_new_schema
        >> hc_demand_manage_schemas
        >> hc_demand_schema_validation
        >> hc_demand_schema_monitoring
        >> hc_demand_create_tables
        >> hc_demand_change_data_types
        >> hc_demand_alter_columns
        >> hc_demand_dml_trigger_on_table
        >> hc_demand_data_ingestion
        >> hc_demand_update_timestamp
        >> hc_demand_delete_tmp_schema
    )


# ===========================================================================
# DAG 5 – DBOInventoryLoadHEDNOCT  (YAML job: DBOInventoryLoadHEDNOCT – fully commented out)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="transactional_dbo_inventory_load_HC",
    default_args=default_args,
    description="HEDNO CT schema evolution and Inventory data load",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "dbo", "inventory", "hedno-ct", "disabled"],
) as hc_inventory_dag:

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: create, name: PipelineWlistDBOInventory) has no Airflow equivalent

    hc_inventory_run_the_two_schemas = PythonOperator(
        task_id="hc_inventory_run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
            "_HC",
        ],
    )

    hc_inventory_generate_new_schema = PythonOperator(
        task_id="hc_inventory_generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
            "_HC",
        ],
    )

    hc_inventory_manage_schemas = PythonOperator(
        task_id="hc_inventory_manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
            "_HC",
        ],
    )

    hc_inventory_schema_validation = PythonOperator(
        task_id="hc_inventory_schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
            "_HC",
        ],
    )

    hc_inventory_schema_monitoring = PythonOperator(
        task_id="hc_inventory_schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
            "_HC",
        ],
    )

    hc_inventory_create_tables = PythonOperator(
        task_id="hc_inventory_create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
            "_HC",
        ],
    )

    hc_inventory_change_data_types = PythonOperator(
        task_id="hc_inventory_change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
            "_HC",
        ],
    )

    hc_inventory_alter_columns = PythonOperator(
        task_id="hc_inventory_alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
            "_HC",
        ],
    )

    hc_inventory_dml_trigger_on_table = PythonOperator(
        task_id="hc_inventory_dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
            "_HC",
        ],
    )

    hc_inventory_data_ingestion = PythonOperator(
        task_id="hc_inventory_data_ingestion",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/inventory.py",
            "_HC",
        ],
    )

    hc_inventory_update_timestamp = PythonOperator(
        task_id="hc_inventory_update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
            "_HC",
        ],
    )

    hc_inventory_delete_tmp_schema = PythonOperator(
        task_id="hc_inventory_delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
            "_HC",
        ],
    )

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: delete, name: PipelineWlistDBOInventory) has no Airflow equivalent

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        hc_inventory_run_the_two_schemas
        >> hc_inventory_generate_new_schema
        >> hc_inventory_manage_schemas
        >> hc_inventory_schema_validation
        >> hc_inventory_schema_monitoring
        >> hc_inventory_create_tables
        >> hc_inventory_change_data_types
        >> hc_inventory_alter_columns
        >> hc_inventory_dml_trigger_on_table
        >> hc_inventory_data_ingestion
        >> hc_inventory_update_timestamp
        >> hc_inventory_delete_tmp_schema
    )


# ===========================================================================
# DAG 6 – DBOReplShipLoadHEDNOCT  (YAML job: DBOReplShipLoadHEDNOCT – fully commented out)
# DISABLED!!
# ===========================================================================
with DAG(
    dag_id="transactional_dbo_repl_ship_load_HC",
    default_args=default_args,
    description="HEDNO CT schema evolution and Replenishment Shipments data load",
    schedule=None,
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["schema-evolution", "dbo", "replenishment-shipments", "hedno-ct", "disabled"],
) as hc_repl_ship_dag:

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: create, name: PipelineWlistDBORepl) has no Airflow equivalent

    hc_repl_ship_run_the_two_schemas = PythonOperator(
        task_id="hc_repl_ship_run_the_two_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py",
            "_HC",
        ],
    )

    hc_repl_ship_generate_new_schema = PythonOperator(
        task_id="hc_repl_ship_generate_new_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py",
            "_HC",
        ],
    )

    hc_repl_ship_manage_schemas = PythonOperator(
        task_id="hc_repl_ship_manage_schemas",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py",
            "_HC",
        ],
    )

    hc_repl_ship_schema_validation = PythonOperator(
        task_id="hc_repl_ship_schema_validation",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py",
            "_HC",
        ],
    )

    hc_repl_ship_schema_monitoring = PythonOperator(
        task_id="hc_repl_ship_schema_monitoring",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py",
            "_HC",
        ],
    )

    hc_repl_ship_create_tables = PythonOperator(
        task_id="hc_repl_ship_create_tables",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py",
            "_HC",
        ],
    )

    hc_repl_ship_change_data_types = PythonOperator(
        task_id="hc_repl_ship_change_data_types",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py",
            "_HC",
        ],
    )

    hc_repl_ship_alter_columns = PythonOperator(
        task_id="hc_repl_ship_alter_columns",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py",
            "_HC",
        ],
    )

    hc_repl_ship_dml_trigger_on_table = PythonOperator(
        task_id="hc_repl_ship_dml_trigger_on_table",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py",
            "_HC",
        ],
    )

    hc_repl_ship_data_ingestion = PythonOperator(
        task_id="hc_repl_ship_data_ingestion",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/replenishment_shipments.py",
            "_HC",
        ],
    )

    hc_repl_ship_update_timestamp = PythonOperator(
        task_id="hc_repl_ship_update_timestamp",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py",
            "_HC",
        ],
    )

    hc_repl_ship_delete_tmp_schema = PythonOperator(
        task_id="hc_repl_ship_delete_tmp_schema",
        python_callable=run_script,
        op_args=[
            "only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py",
            "_HC",
        ],
    )

    # NOTE: ADO template step task-sql-server-whitelist.yaml (state: delete, name: PipelineWlistDBORepl) has no Airflow equivalent

    # -------------------------------------------------------------------
    # Task dependency chain
    # -------------------------------------------------------------------
    (
        hc_repl_ship_run_the_two_schemas
        >> hc_repl_ship_generate_new_schema
        >> hc_repl_ship_manage_schemas
        >> hc_repl_ship_schema_validation
        >> hc_repl_ship_schema_monitoring
        >> hc_repl_ship_create_tables
        >> hc_repl_ship_change_data_types
        >> hc_repl_ship_alter_columns
        >> hc_repl_ship_dml_trigger_on_table
        >> hc_repl_ship_data_ingestion
        >> hc_repl_ship_update_timestamp
        >> hc_repl_ship_delete_tmp_schema
    )
