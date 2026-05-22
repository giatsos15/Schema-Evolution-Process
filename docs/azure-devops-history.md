# Azure DevOps History

## Background

The schema evolution and ingestion workflows were initially implemented using Azure DevOps pipelines.

## Why it matters

This is important because the repository reflects a real implementation history:
- Azure DevOps was the first orchestration mechanism
- Airflow was introduced later for improved sequencing and observability

## Repository evidence

YAML files across multiple folders document this earlier pipeline-first implementation.

Examples include:
- schema evolution YAMLs
- upload YAMLs
- PostgreSQL sync YAMLs
- forecasting pipeline YAMLs

## Interpretation

The repository should be read as an evolving platform, not as a system built from a single orchestration tool from the beginning.