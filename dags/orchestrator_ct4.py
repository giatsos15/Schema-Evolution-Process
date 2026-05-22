"""
Orchestrator CT4 DAG

Executes the following DAGs serially:
1. First 4 DAGs (regardless of suffix):
   - raw_schema_CT4
   - raw_schema_CT4_HC
   - dbo_schema_CT4_RunDBO
   - dbo_schema_CT4_RunDBO_HC
2. Then all remaining DAGs that DO NOT have the _HC suffix.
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

    # Remaining DAGs WITHOUT _HC suffix
    "raw_master_load",
    "raw_transactional_load",
    "dbo_master_load",
    "transactional_demand",
    "transactional_inventory",
    "transactional_replenishment_shipments",
    "Tender_Job",
    "Purchase_Requisition_Job",
    "Tender_PR_Item_PR_Item",
    "Tender_PR_Item_Tender",
]

with DAG(
    dag_id="orchestrator_CT4",
    description="Serially triggers the CT4 and non-HC DAGs",
    default_args=default_args,
    start_date=datetime(2026, 3, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["orchestrator", "ct4"],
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
