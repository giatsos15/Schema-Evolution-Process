# SCHEMA EVOLUTION PROCESS (SEP)

## Overview

This repository implements a schema-aware data engineering platform that combines:

- raw and dbo **Schema Evolution Processes (SEP)**
- file-based and Azure Storage-based ingestion
- Azure DevOps and Airflow orchestration
- demand forecasting feature engineering
- ML input dataset generation
- PostgreSQL front-end integration
- encoding, decoding, and reverse-processing logic
- support for both customer and internal operational databases

The repository was built to solve a practical end-to-end problem: safely ingest evolving source files into database tables, keep schemas aligned through controlled schema evolution, transform demand data into forecasting-ready features, and exchange processed data with downstream systems including ML pipelines and front-end PostgreSQL services.

---

## Main Repository Capabilities

### 1. Schema Evolution Process (SEP)
The repository includes a full schema evolution process for both:

- **raw schema**
- **dbo schema**

Before any upload takes place, the SEP performs multiple database schema checks to ensure that incoming data is compatible with the target structures.

Typical SEP steps include:
- schema comparison
- schema generation
- schema validation
- schema monitoring
- table creation
- data type changes
- column alteration
- trigger creation
- timestamp updates
- temporary schema cleanup

### 2. Raw schema ingestion
The raw SEP handles raw files placed in data folders and uploads them into raw schema tables after schema validation.

These raw tables are then used to support downstream mapping and population of dbo tables.

### 3. dbo schema ingestion
The dbo SEP applies the same schema-aware process to dbo schema tables, with files typically coming from Azure Storage.

### 4. Mermaid-based schema control
Schema updates can be represented through Mermaid `.mmd` files.  
The intended design allows technicians to update schema definitions through Mermaid diagrams, after which the SEP validates and applies those changes if no conflicts exist.

### 5. Orchestration evolution
The implementation evolved in two major stages:
- **Azure DevOps pipelines first**
- **Airflow DAG orchestration later**

This means the repository reflects both the original CI/CD-driven workflow and the later DAG-based operational orchestration.

### 6. Demand forecasting feature engineering
The forecasting module transforms historical demand into feature-engineered datasets consumed by downstream ML pipelines.

It includes:
- aggregation
- resampling
- active-product filtering
- lag generation
- rolling statistics
- product-location allocation features
- parquet export to Azure Blob Storage

### 7. PostgreSQL front-end integration
The repository also includes scripts and utilities for connecting to a PostgreSQL front-end database, synchronizing data back and forth, and handling encoding/decoding and reverse translation logic to preserve correct data meaning across systems.

### 8. Support for customer and internal databases
The implementation supports:
- the customer database
- an internal database used for fixes, monitoring, validation, and operational support

---

## High-Level Platform Flow

1. define or update schema intent
2. run schema evolution checks
3. ingest raw files into raw schema tables
4. process Azure-based files into dbo schema tables
5. orchestrate workflows through Azure DevOps and/or Airflow
6. transform operational demand into ML-ready features
7. export parquet outputs to Azure and other consumers
8. synchronize processed data with PostgreSQL/front-end systems
9. monitor, validate, and support workflows through internal operational tools

---

## Repository Structure

- `dags/` — Airflow orchestration layer (orchestrators + 12 child DAGs)
- `schema_evolution_raw/` — raw-schema SEP implementation and Azure DevOps pipelines
- `only_schema_evolution_dbo/` — dbo-schema SEP implementation and Azure DevOps pipelines
- `data_ingestion/` — CT4-to-PostgreSQL ingestion pipeline, encoding/decoding, and reverse-processing scripts
- `demand_forecasting/` — feature engineering for ML inputs (lags, rolling stats, product-location features)
- `azure_ml_parquet/` — chunked parquet export of database tables to Azure Blob Storage
- `docs/` — full project documentation (14 reference documents + Mermaid diagrams)
- `logs/` — runtime logs and operational traces

For detailed walkthroughs, see the `docs/` folder.

---

## Documentation Index

- `docs/index.md` — master reference and quick-start guide
- `docs/overview.md` — project overview and business context
- `docs/architecture.md` — platform architecture and technology decisions
- `docs/schema-evolution-process.md` — 11-step SEP walkthrough
- `docs/raw-vs-dbo-sep.md` — differences between raw and dbo SEP variants
- `docs/airflow-orchestration.md` — DAG hierarchy and orchestration patterns
- `docs/azure-devops-history.md` — legacy ADO pipeline history and migration notes
- `docs/data-models.md` — full ER diagram and all 20 entity definitions
- `docs/demand-forecasting.md` — feature engineering pipeline and ML handoff
- `docs/ml-handoff.md` — ML pipeline inputs and output contracts
- `docs/encoding-decoding-and-reverse-processing.md` — encode/decode logic and reverse-processing flows
- `docs/postgres-frontend-integration.md` — PostgreSQL front-end synchronisation
- `docs/folder-guide.md` — folder-by-folder reference
- `docs/diagrams/` — standalone Mermaid `.mmd` diagram files
- `docs/raw-vs-dbo-sep.md`
- `docs/airflow-orchestration.md`
- `docs/azure-devops-history.md`
- `docs/demand-forecasting.md`
- `docs/ml-handoff.md`
- `docs/postgres-frontend-integration.md`
- `docs/encoding-decoding-and-reverse-processing.md`
- `docs/customer-and-internal-databases.md`
- `docs/folder-guide.md`

---

## Design Principles

- preserve working implementation paths
- make schema evolution part of ingestion
- validate before upload
- separate operational ingestion from analytical feature generation
- support system-to-system translation and interoperability
- document the real implementation rather than over-abstracting it

---

## Status

This repository reflects an evolving but operational platform that combines ETL orchestration, schema-aware ingestion, forecasting feature engineering, and integration workflows into a single engineering codebase.