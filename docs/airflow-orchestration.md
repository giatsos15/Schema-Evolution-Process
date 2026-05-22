# Airflow Orchestration

## Purpose

The `dags/` folder contains the Airflow orchestration layer used to operationalize the schema evolution and ingestion workflows.

## Main responsibilities

- define task sequencing
- wrap existing SEP scripts
- support CT4 and HC variants
- orchestrate raw and dbo workflows
- trigger multiple DAGs in sequence

## Main patterns

Common Airflow patterns in this repository include:
- `PythonOperator`
- `ShortCircuitOperator`
- `TriggerDagRunOperator`

## Role in repository history

Airflow was introduced after the earlier Azure DevOps implementation. It represents the later operational orchestration layer rather than the first version of execution control.