"""
Orchestrator HC DAG

Executes the following DAGs serially:
1. First 4 DAGs (regardless of suffix):
   - raw_schema_CT4
   - raw_schema_CT4_HC
   - dbo_schema_CT4_RunDBO
   - dbo_schema_CT4_RunDBO_HC
2. Then all remaining DAGs that DO have the _HC suffix.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

default_args = {
    "depends_on_past": False,
}

# Ordered list of DAGs to execute serially
DAGS_TO_RUN = [
    # First 4 DAGs (always executed, regardless of _HC suffix)
    "raw_schema_CT4",
    "raw_schema_CT4_HC",
    "dbo_schema_CT4_RunDBO",
    "dbo_schema_CT4_RunDBO_HC",

    # Remaining DAGs WITH _HC suffix
    "raw_master_load_HC",
    "raw_transactional_load_HC",
    "dbo_master_load_hedno_HC",
    "transactional_dbo_demand_load_HC",
    "transactional_dbo_inventory_load_HC",
    "transactional_dbo_repl_ship_load_HC",
    "DBOTenderLoad_HC",
    "DBOPrLoad_HC",
    "Tender_PR_Item_DBOPrItemLoad_HC",
    "Tender_PR_Item_DBOTenderItemLoad_HC",
]

with DAG(
    dag_id="orchestrator_HC",
    description="Serially triggers the CT4 and HC DAGs",
    default_args=default_args,
    start_date=datetime(2026, 3, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["orchestrator", "hc"],
) as dag:

    previous_task = None

    for dag_to_trigger in DAGS_TO_RUN:
        trigger_task = TriggerDagRunOperator(
            task_id=f"trigger_{dag_to_trigger}",
            trigger_dag_id=dag_to_trigger,
            wait_for_completion=True,   # Wait until the triggered DAG finishes
            poke_interval=30,           # Check every 30 seconds
            reset_dag_run=True,         # Allow re-runs on the same logical_date
            failed_states=["failed"],   # Fail orchestrator if child DAG fails
            allowed_states=["success"], # Only proceed on success
        )

        if previous_task:
            previous_task >> trigger_task

        previous_task = trigger_task
