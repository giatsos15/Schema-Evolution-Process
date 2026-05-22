# Airflow DAGs

This folder contains the Airflow orchestration layer of the repository.

## Purpose

These DAGs operationalize the schema evolution and ingestion workflows by wrapping
existing scripts and enforcing execution order. Airflow replaced the original Azure
DevOps pipelines as the primary orchestrator; the ADO YAML files in
`only_schema_evolution_dbo/` and `schema_evolution_raw/` remain as a historical
record.

## Orchestration pattern

Each child DAG follows a three-phase task pattern:

1. **Schema phase** — `ShortCircuitOperator` runs the SEP; skips downstream tasks if schema is already up to date.
2. **Table DDL phase** — creates or alters tables as needed.
3. **Data load phase** — loads data into the target tables.

`orchestrator_CT4` and `orchestrator_HC` trigger child DAGs **serially** using
`TriggerDagRunOperator` with `wait_for_completion=True` so a failure in any child
halts the run immediately.

## DAG files

| File | DAG ID(s) | Description |
|---|---|---|
| `orchestrator_ct4.py` | `orchestrator_CT4` | Triggers all CT4 and non-HC child DAGs in order |
| `orchestrator_hc.py` | `orchestrator_HC` | Triggers all HC-variant child DAGs in order |
| `raw_schema_CT4.py` | `raw_schema_CT4`, `raw_schema_CT4_HC` | Raw SEP — schema evolution for the raw layer |
| `dbo_schema_CT4.py` | `dbo_schema_CT4_RunDBO`, `dbo_schema_CT4_RunDBO_HC` | DBO SEP — schema evolution for the dbo layer |
| `raw_master_load.py` | `raw_master_load`, `raw_master_load_HC` | Loads master-data tables into the raw schema |
| `dbo_master_load.py` | `dbo_master_load`, `dbo_master_load_HC` | Loads master-data tables into the dbo schema |
| `raw_transactional_load.py` | `raw_transactional_load`, `raw_transactional_load_HC` | Loads transactional data into the raw schema |
| `transactional_tables.py` | `transactional_demand`, `transactional_inventory`, `transactional_replenishment_shipments` (+ HC variants) | Loads demand, inventory, and replenishment tables |
| `Tender_Purchasing_req.py` | `Tender_Job`, `Purchase_Requisition_Job` (+ HC variants) | Loads tender and purchase-requisition data |
| `Tender_PR_Item_PR_Item.py` | `Tender_PR_Item_PR_Item`, `Tender_PR_Item_Tender` (+ HC variants) | Loads tender–PR item cross-reference tables |
| `test_dag.py` | `test_dag` | Smoke-test DAG for Airflow connectivity |
| `test_check_installed_dependencies.py` | `test_check_installed_dependencies` | Validates that required Python packages are installed |

## CT4 orchestrator execution order

```
orchestrator_CT4
├── raw_schema_CT4
├── raw_schema_CT4_HC
├── dbo_schema_CT4_RunDBO
├── dbo_schema_CT4_RunDBO_HC
├── raw_master_load
├── raw_transactional_load
├── dbo_master_load
├── transactional_demand
├── transactional_inventory
├── transactional_replenishment_shipments
├── Tender_Job
├── Purchase_Requisition_Job
├── Tender_PR_Item_PR_Item
└── Tender_PR_Item_Tender
```

## Environment variants

Most DAGs exist in two variants:

- **CT4** (no suffix) — primary environment.
- **HC** (`_HC` suffix) — HEDNO CT environment. HC DAGs inject `env_prefix="_HC"` so that `DB_SERVER_HC`, `DB_DATABASE_HC`, etc. are automatically resolved instead of their CT4 counterparts.

## Key notes

- All DAGs are configured with `schedule=None` and are triggered manually or by an orchestrator.
- Environment variables are resolved via `Variable.get()` (Airflow Variables) with fallback to `os.environ`.
- For full orchestration documentation see `docs/airflow-orchestration.md`.