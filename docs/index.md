# Schema Evolution Process (SEP) — Project Documentation

> **Generated:** 2026-05-22
> **Type:** Data Engineering Platform
> **Language:** Python 3.12
> **Orchestration:** Apache Airflow + Azure DevOps

---

## Table of Contents

1. [Overview](#overview)
2. [Technology Stack](#technology-stack)
3. [Architecture](#architecture)
4. [Project Structure](#project-structure)
5. [Schema Evolution Process](#schema-evolution-process)
6. [Orchestration](#orchestration)
7. [Data Ingestion Pipeline](#data-ingestion-pipeline)
8. [Demand Forecasting](#demand-forecasting)
9. [External Integration](#external-integration)
10. [Data Models](#data-models)
11. [Environment Variants](#environment-variants)
12. [Configuration](#configuration)
13. [Developer Guide](#developer-guide)
14. [Documentation Index](#documentation-index)

---

## Overview

The **Schema Evolution Process (SEP)** repository is a schema-aware data engineering platform that safely ingests evolving source files into database tables, keeps schemas aligned through controlled evolution, transforms demand data into forecasting-ready features, and exchanges processed data with downstream ML pipelines and front-end PostgreSQL services.

### Core Problems Solved

| Problem | Solution |
|---------|----------|
| Source files change shape over time | SEP validates schema before every upload — no blind writes |
| Multiple schema targets (raw, dbo) | Separate SEP workflows per schema layer |
| Need for operational repeatability | Airflow DAGs replace brittle one-off scripts |
| ML pipelines need feature-ready input | Demand forecasting module generates lag/rolling features |
| External systems use different data formats | Encoding/decoding and reverse processing layer |

### Supported Environments

| Code | Full Name | Notes |
|------|-----------|-------|
| **CT4** | Customer Target 4 | Primary production database |
| **HC** | HEDNO CT | Secondary environment (same schema, separate DB) |

---

## Technology Stack

| Category | Technology | Version |
|----------|------------|---------|
| Language | Python | 3.12 |
| Orchestration | Apache Airflow | 2.5.0 |
| Cloud Storage | Azure Blob Storage | 12.25.1 |
| Cloud Identity | Azure Key Vault / Identity | 1.15.0 / 1.35.0 |
| Database (internal) | Azure SQL (pyodbc) | 5.2.0 |
| Database (front-end) | PostgreSQL (psycopg2) | 2.9.9 |
| ORM | SQLAlchemy | 1.4.49 |
| Data Processing | Pandas | 2.2.3 |
| Parquet I/O | PyArrow + FastParquet | 20.0.0 / ≥0.8.0 |
| Schema Definition | Mermaid ER Diagram (.mmd) | — |
| CI/CD (legacy) | Azure DevOps YAML Pipelines | — |
| Secrets | python-dotenv / Airflow Variables | 0.21.1 |

---

## Architecture

The platform is structured as **five connected layers**, each with a distinct responsibility.

```mermaid
flowchart TB
    subgraph L1["Layer 1 — Schema Definition"]
        MMD["Mermaid .mmd\nSchema Diagram"]
        BASELINE["Azure Blob\nBaseline Schema\n(initial_schema.json)"]
    end

    subgraph L2["Layer 2 — Ingestion"]
        RAW_SRC["Raw Files\n(local / Azure Blob)"]
        RAW_DB[("raw schema\nAzure SQL")]
        DBO_SRC["Azure Storage\nFiles"]
        DBO_DB[("dbo schema\nAzure SQL")]
    end

    subgraph L3["Layer 3 — Orchestration"]
        ADO["Azure DevOps\nYAML Pipelines\n(legacy)"]
        AIRFLOW["Apache Airflow\nDAGs\n(current)"]
    end

    subgraph L4["Layer 4 — Forecasting"]
        FEAT["Demand Forecasting\nFeature Engineering"]
        PARQUET["Parquet Exports\n(Azure Blob)"]
    end

    subgraph L5["Layer 5 — External Integration"]
        PG[("PostgreSQL\nFront-end DB")]
        ENCODE["Encoding /\nDecoding /\nReverse Processing"]
    end

    MMD -->|"parse → compare"| BASELINE
    BASELINE -->|"SEP validates"| RAW_SRC
    BASELINE -->|"SEP validates"| DBO_SRC
    RAW_SRC --> RAW_DB
    DBO_SRC --> DBO_DB
    ADO -->|"evolved into"| AIRFLOW
    AIRFLOW --> RAW_DB
    AIRFLOW --> DBO_DB
    DBO_DB --> FEAT
    FEAT --> PARQUET
    DBO_DB --> ENCODE
    ENCODE --> PG
    PG -->|"reverse sync"| ENCODE
```

---

## Project Structure

```
Schema Evolution Process/
├── README.md                         # High-level project overview
├── requirements.txt                  # Python dependencies
│
├── dags/                             # Airflow DAG orchestration layer
│   ├── orchestrator_ct4.py           # Top-level CT4 orchestrator
│   ├── orchestrator_hc.py            # Top-level HC orchestrator
│   ├── raw_schema_CT4.py             # Raw SEP (schema-only) for CT4
│   ├── raw_master_load.py            # Raw SEP + master table load
│   ├── raw_transactional_load.py     # Raw SEP + transactional load
│   ├── dbo_schema_CT4.py             # dbo SEP (schema-only)
│   ├── dbo_master_load.py            # dbo SEP + master tables
│   ├── transactional_tables.py       # dbo SEP + demand/inventory/shipments
│   ├── Tender_Purchasing_req.py      # dbo SEP + tender/PR
│   └── Tender_PR_Item_PR_Item.py     # dbo SEP + PR items
│
├── only_schema_evolution_dbo/        # dbo-focused schema evolution module
│   ├── schemas/
│   │   └── schema_diagram.mmd        # ⭐ Mermaid ER schema definition
│   ├── Scripts/
│   │   ├── schema_evolution_process/ # Core SEP scripts
│   │   ├── create_alter_datatypes_historical_data/  # Table DDL scripts
│   │   ├── load_restore_backup/      # Data load scripts per table
│   │   ├── azure/                    # Azure Blob utilities
│   │   └── connection/               # DB connection helpers
│   └── *.yml                         # Legacy Azure DevOps pipelines
│
├── schema_evolution_raw/             # Raw schema evolution module
│   ├── schemas/
│   │   └── schema_diagram.mmd        # Raw schema Mermaid definition
│   ├── Scripts/                      # Same script structure as dbo
│   └── *.yml                         # Legacy ADO pipelines
│
├── schema_evolution_dbo/             # Older dbo schema evolution (legacy)
│
├── data_ingestion/                   # CT4-to-PostgreSQL ingestion pipeline
│   ├── main.py                       # Pipeline orchestrator entry point
│   ├── process_*.py                  # Per-entity processing modules (9 total)
│   └── utils.py                      # Shared utilities
│
├── demand_forecasting/               # ML feature engineering module
│   ├── demand_utils.py
│   ├── new_features.py
│   ├── partitioning_features.py
│   └── product_location_features.py
│
├── azure_ml_parquet/                 # Parquet export to Azure utilities
│
├── docs/                             # Project documentation (this folder)
├── logs/                             # Operational logs
├── forecast/                         # Forecast parquet outputs
├── inventory_optimization/           # Inventory optimization outputs
├── quality_check/                    # Validation support
└── final_schema_test/                # Schema testing environment
```

---

## Schema Evolution Process

Think of SEP like a careful gatekeeper: **no data enters the database until the door frame (schema) is confirmed to fit**. If the door frame needs adjusting, SEP adjusts it first, then lets data through.

### How It Works — 11-Step Sequence

```mermaid
sequenceDiagram
    participant SRC as Source<br/>(Mermaid .mmd)
    participant BLOB as Azure Blob<br/>Storage
    participant DB as Azure SQL<br/>Database
    participant LOG as Audit Log

    SRC->>BLOB: 1. run_the_two_schemas.py<br/>Download baseline → write initial_schema.json
    SRC->>SRC: 2. generate_new_schema.py<br/>Parse Mermaid → write new_schema.json
    SRC->>BLOB: 3. manage_schemas.py<br/>Diff initial vs new → archive diff CSV
    BLOB->>LOG: 4. schema_validation.py<br/>Validate diff → upload Validation_Report
    BLOB->>LOG: 5. schema_monitoring.py<br/>Upload stats to Azure Blob
    SRC->>DB: 6. create_tables.py<br/>CREATE TABLE for new entities
    SRC->>DB: 7. change_data_types.py<br/>ALTER COLUMN data types
    SRC->>DB: 8. alter_columns.py<br/>ADD ghost columns for new fields
    SRC->>DB: 9. dml_trigger_on_table.py<br/>CREATE/UPDATE DML triggers
    SRC->>DB: 10. update_timestamp.py<br/>Update metadata timestamp
    SRC->>SRC: 11. delete_tmp_schema.py<br/>Clean up tmp_schema directory
```

### Script Reference

| Step | Script | Purpose |
|------|--------|---------|
| 1 | `run_the_two_schemas.py` | Downloads Azure baseline; outputs `initial_schema.json`. On first run, creates baseline from current Mermaid. |
| 2 | `generate_new_schema.py` | Parses the Mermaid `.mmd` file; outputs `new_schema.json`. |
| 3 | `manage_schemas.py` | Diffs initial vs new schema; archives diff CSV to Azure Blob. Sets XCom flag if diff exists. |
| 4 | `schema_validation.py` | Validates all diffs; uploads `Validation_Report_*.csv` to Azure Blob. Gated by `ShortCircuitOperator`. |
| 5 | `schema_monitoring.py` | Collects evolution statistics; uploads to Azure Blob. |
| 6 | `create_tables.py` | Issues `CREATE TABLE` DDL for any tables in `new_schema` not in `initial_schema`. |
| 7 | `change_data_types.py` | Issues `ALTER COLUMN` for type changes between schemas. |
| 8 | `alter_columns.py` | Adds new columns as "ghost columns" to existing tables via `ALTER TABLE ... ADD COLUMN`. |
| 9 | `dml_trigger_on_table.py` | Creates or updates DML triggers for auditing. |
| 10 | `update_timestamp.py` | Updates the last-modified timestamp in metadata. |
| 11 | `delete_tmp_schema.py` | Removes the local `tmp_schema/` directory used during processing. |

### Schema Definition Format

Schemas are defined as **Mermaid ER diagrams** (`.mmd` files). This enables schema-as-code with visual tooling support.

```
erDiagram
    PRODUCT {
        string Product_ID PK
        string Product_Name
        ...
    }
    PRODUCT_LOCATION {
        string Product_Location_ID PK
        string Product_ID FK
        string Location_ID FK
        ...
    }
```

The current canonical dbo schema lives at:
`only_schema_evolution_dbo/schemas/schema_diagram.mmd`

---

## Orchestration

### Evolution from Azure DevOps to Airflow

```mermaid
timeline
    title Orchestration Evolution
    Early Phase : Azure DevOps YAML Pipelines
               : Manual per-pipeline execution
               : Sequential script calls in YAML steps
    Later Phase : Apache Airflow DAGs
               : PythonOperator wraps each script
               : ShortCircuitOperator gates schema validation
               : TriggerDagRunOperator enables orchestrator DAGs
               : Environment variable injection via Airflow Variables
```

### DAG Hierarchy

```mermaid
flowchart TD
    ORCH_CT4["orchestrator_CT4"]
    ORCH_HC["orchestrator_HC"]

    subgraph RAW["Raw Layer"]
        RAW_SCHEMA["raw_schema_CT4\n(schema-only)"]
        RAW_SCHEMA_HC["raw_schema_CT4_HC\n(schema-only)"]
        RAW_MASTER["raw_master_load\n(schema + master data)"]
        RAW_TRANS["raw_transactional_load\n(schema + demand/inventory/shipments)"]
    end

    subgraph DBO["dbo Layer"]
        DBO_SCHEMA["dbo_schema_CT4_RunDBO\n(schema-only)"]
        DBO_SCHEMA_HC["dbo_schema_CT4_RunDBO_HC\n(schema-only)"]
        DBO_MASTER["dbo_master_load\n(schema + product/location/supplier)"]
        DEMAND["transactional_demand"]
        INVENTORY["transactional_inventory"]
        REPLEN["transactional_replenishment_shipments"]
        TENDER["Tender_Job"]
        PR["Purchase_Requisition_Job"]
        PR_ITEM["Tender_PR_Item_PR_Item"]
        TENDER_PR["Tender_PR_Item_Tender"]
    end

    ORCH_CT4 --> RAW_SCHEMA
    ORCH_CT4 --> RAW_SCHEMA_HC
    ORCH_CT4 --> DBO_SCHEMA
    ORCH_CT4 --> DBO_SCHEMA_HC
    ORCH_CT4 --> RAW_MASTER
    ORCH_CT4 --> RAW_TRANS
    ORCH_CT4 --> DBO_MASTER
    ORCH_CT4 --> DEMAND
    ORCH_CT4 --> INVENTORY
    ORCH_CT4 --> REPLEN
    ORCH_CT4 --> TENDER
    ORCH_CT4 --> PR
    ORCH_CT4 --> PR_ITEM
    ORCH_CT4 --> TENDER_PR

    ORCH_HC -.->|"HC variants"| RAW_SCHEMA_HC
    ORCH_HC -.->|"HC variants"| DBO_SCHEMA_HC
```

> All DAGs execute serially using `TriggerDagRunOperator` with `wait_for_completion=True`, ensuring each stage completes before the next begins.

### Standard DAG Task Pattern

Every data-loading DAG follows the same three-phase task structure:

```mermaid
flowchart LR
    subgraph Phase1["Phase 1 — Schema"]
        T1["run_the_two_schemas"] --> T2["generate_new_schema"]
        T2 --> T3["manage_schemas"]
        T3 --> GATE{"diff\nexists?"}
        GATE -->|yes| T4["schema_validation"]
        GATE -->|no| T5["schema_monitoring"]
        T4 --> T5
    end
    subgraph Phase2["Phase 2 — Table DDL"]
        T6["create_tables"] --> T7["change_data_types"]
        T7 --> T8["alter_columns"]
        T8 --> T9["dml_trigger_on_table"]
    end
    subgraph Phase3["Phase 3 — Data Load"]
        T10["load data\n(table-specific)"] --> T11["update_timestamp"]
        T11 --> T12["delete_tmp_schema"]
    end
    Phase1 --> Phase2 --> Phase3
```

---

## Data Ingestion Pipeline

### Raw Schema Ingestion

- **Source:** Local files or Azure Blob (`transactional_tables/` container paths)
- **Target:** `raw` schema in Azure SQL
- **Entry DAGs:** `raw_master_load`, `raw_transactional_load`
- **Tables loaded:** `demand`, `inventory`, `replenishment_shipments`

### dbo Schema Ingestion

- **Source:** Azure Storage blobs
- **Target:** `dbo` schema in Azure SQL
- **Master tables:** `product`, `location`, `supplier`, `product_location`, `supplier_lane`
- **Transactional tables:** `demand`, `inventory`, `replenishment_shipments`
- **Procurement tables:** `tender`, `purchase_requisition`, `purchase_requisition_item`, `tender_purchase_requisition_item`

### CT4-to-PostgreSQL Pipeline (`data_ingestion/`)

A dedicated pipeline converts SAP/CT4 source data to PostgreSQL-compatible format for front-end consumption.

```bash
# Run the full pipeline
python main.py

# Run specific processing steps
python main.py --steps product location inventory demand

# Validate connectivity only
python main.py --validate-only
```

| Script | Handles |
|--------|---------|
| `process_product.py` | Product master data |
| `process_location.py` | Location hierarchy |
| `process_supplier.py` | Supplier master |
| `process_product_location.py` | Product-location relationships |
| `process_demand.py` | Demand history |
| `process_inventory.py` | Inventory snapshots |
| `process_lane.py` | Supply lanes |
| `process_product_group.py` | Product group hierarchy |
| `process_business_forecast.py` | Business forecast inputs |
| `postgresql_to_parquet.py` | PostgreSQL → Parquet export |
| `csv_forms_to_parquet.py` | Excel forms → Parquet |

---

## Demand Forecasting

The `demand_forecasting/` module is the **feature engineering boundary** between operational data and ML pipelines. It does not train models — it prepares structured datasets that ML models consume.

### Processing Pipeline

```mermaid
flowchart LR
    RAW["Raw Demand\nData (Azure SQL)"]
    CLEAN["demand_utils.py\nFilter, deduplicate, normalize"]
    UTIL["demand_utils.py\nAggregation, resampling"]
    NEW["new_features.py\nLag generation, rolling stats"]
    PART["partitioning_features.py\nTime-period partitioning"]
    PL["product_location_features.py\nProduct-location allocation %"]
    OUT["Parquet Export\n(Azure Blob)"]

    RAW --> CLEAN --> UTIL --> NEW --> PART --> PL --> OUT
```

### Feature Types Generated

| Feature Type | Script | Description |
|-------------|--------|-------------|
| Demand cleansing | `demand_utils.py` | Remove outliers, normalize units |
| Daily/weekly/monthly aggregation | `demand_utils.py` | Multi-granularity demand summaries |
| Continuous time series resampling | `demand_utils.py` | Fill gaps for uniform time axes |
| Active-product filtering | `demand_utils.py` | Exclude discontinued products |
| Lag features | `new_features.py` | Demand at t-1, t-7, t-14, t-30 |
| Rolling statistics | `new_features.py` | Rolling mean and std over windows |
| Time-period partitions | `partitioning_features.py` | Split by calendar periods |
| Product-location allocations | `product_location_features.py` | % demand per location per product |

### Output Contract

Outputs are Parquet files exported to Azure Blob Storage, consumed by downstream ML workflows. Model training and serving live outside this repository.

---

## External Integration

### Purpose

Different systems represent the same business entities differently. The integration layer handles accurate translation in both directions.

```mermaid
flowchart LR
    subgraph Internal["Internal\n(Azure SQL dbo schema)"]
        ENCODED["Encoded records\n(system-internal IDs)"]
    end
    subgraph External["External\n(PostgreSQL / Front-end)"]
        DECODED["Business-meaningful\nrecords"]
    end

    ENCODED -->|"decode\nreverse_process_*.py"| DECODED
    DECODED -->|"encode\nprocess_*.py"| ENCODED
    DECODED -->|"verify"| VERIFY["verify_reverse_processing.py\nsanity_check.py"]
```

### Key Scripts (`data_ingestion/`)

| Script | Direction | Purpose |
|--------|-----------|---------|
| `reverse_decode_utils.py` | Internal → External | Shared decode utilities |
| `reverse_process_*.py` | Internal → External | Per-entity reverse processing (7 scripts) |
| `verify_reverse_processing.py` | — | Validates reversibility of transformations |
| `sanity_check.py` | — | Cross-system data integrity check |
| `reverse_main.py` | — | Entry point for all reverse processing |

---

## Data Models

For the complete ER diagram and field-level table descriptions, see [data-models.md](data-models.md).

### Entity Groups at a Glance

```mermaid
flowchart LR
    subgraph Master["Master Data"]
        PRODUCT
        LOCATION
        SUPPLIER
        PRODUCT_LOCATION
        LANE
        PRODUCT_LANE
        SUPPLIER_LANE
    end

    subgraph Procurement["Procurement"]
        TENDER
        PURCHASE_REQUISITION
        PURCHASE_REQUISITION_ITEM
        TENDER_PURCHASE_REQUISITION_ITEM
        PURCHASE_ORDER
        PURCHASE_ORDER_ITEM
    end

    subgraph Contracts["Contracts"]
        SUPPLIER_CONTRACT
        SUPPLIER_CONTRACT_ITEM
    end

    subgraph Transactional["Transactional"]
        DEMAND
        INVENTORY
        REPLENISHMENT_SHIPMENTS
        SUPPLIER_SHIPMENTS
    end

    subgraph Planning["Planning & Analytics"]
        FORECAST
        INVENTORY_OPTIMIZATION_RESULTS
        SUPPLY_RESPONSE_RESULTS
        CUSTOMER
    end
```

---

## Environment Variants

Every DAG and ADO pipeline supports two environment variants, controlled entirely through environment variables — **no code changes needed to switch environments**.

| Variant | Suffix Convention | Airflow Variable Suffix | Notes |
|---------|-------------------|------------------------|-------|
| CT4 | `_CT4` | _(no suffix)_ | Primary customer environment |
| HC (HEDNO CT) | `_HC` | `_HC` | Secondary environment, same schema |

### How Environment Switching Works

```python
# DAGs use env_prefix="_HC" for the HC variant
for var_name in ENV_VAR_NAMES:
    airflow_key = f"{var_name}{env_prefix}"  # e.g. "DB_SERVER_HC"
    os.environ[var_name] = Variable.get(airflow_key)
    # Scripts always read "DB_SERVER" — fully environment-agnostic
```

---

## Configuration

### Required Environment Variables

| Variable | Description | Used By |
|----------|-------------|---------|
| `DB_SERVER` | Azure SQL server hostname | All SEP scripts |
| `DB_DATABASE` | Target database name | All SEP scripts |
| `DB_DRIVER` | ODBC driver string (e.g. `ODBC Driver 17 for SQL Server`) | pyodbc scripts |
| `DB_USER` | Database login user | All SEP scripts |
| `DB_PASSWORD` | Database password | All SEP scripts |
| `AZURE_CONNECTION_STRING` | Azure Blob Storage connection string | Schema scripts, parquet uploads |
| `CONTAINER_NAME` | Azure Blob container name (e.g. `schema-evolution`) | Schema scripts |
| `BUILD_SOURCESDIRECTORY` | Repo root path (falls back to `/opt/airflow/repo`) | All scripts |
| `TMP_SCHEMA_DIR` | Temp directory for schema JSON files | SEP scripts |
| `LOCAL_SCHEMA_DIR` | Override for local schema working directory | `schema_validation.py` |

### Config Resolution Order

Each script resolves configuration in this priority:

1. Existing `os.environ` value
2. Airflow Variable lookup (injected into `os.environ` on find)
3. Supplied default value

### Airflow Variables Convention

| Environment | Pattern | Example |
|-------------|---------|---------|
| CT4 | `<VAR_NAME>` | `DB_SERVER` |
| HC | `<VAR_NAME>_HC` | `DB_SERVER_HC` |

---

## Developer Guide

### Prerequisites

```bash
# Python 3.12 required
pip install -r requirements.txt
```

### Running the SEP Locally (without Airflow)

```bash
# Set environment variables
export DB_SERVER=<your-server>
export DB_DATABASE=<your-db>
export AZURE_CONNECTION_STRING=<your-connection-string>
export CONTAINER_NAME=schema-evolution
export BUILD_SOURCESDIRECTORY=$(pwd)

# Execute all 11 SEP steps in order
python only_schema_evolution_dbo/Scripts/schema_evolution_process/run_the_two_schemas.py
python only_schema_evolution_dbo/Scripts/schema_evolution_process/generate_new_schema.py
python only_schema_evolution_dbo/Scripts/schema_evolution_process/manage_schemas.py
python only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_validation.py
python only_schema_evolution_dbo/Scripts/schema_evolution_process/schema_monitoring.py
python only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/create_tables.py
python only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/change_data_types.py
python only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/alter_columns.py
python only_schema_evolution_dbo/Scripts/create_alter_datatypes_historical_data/dml_trigger_on_table.py
python only_schema_evolution_dbo/Scripts/load_restore_backup/update_timestamp.py
python only_schema_evolution_dbo/Scripts/schema_evolution_process/delete_tmp_schema.py
```

### Adding a New Table

1. Add the entity block to `only_schema_evolution_dbo/schemas/schema_diagram.mmd`
2. On next SEP run, `generate_new_schema.py` detects the new entity
3. `manage_schemas.py` produces a diff
4. `create_tables.py` issues `CREATE TABLE` DDL automatically
5. No manual SQL required

### Adding a New Column to an Existing Table

1. Add the field to the entity in `schema_diagram.mmd`
2. SEP detects the diff via `manage_schemas.py`
3. `alter_columns.py` adds it as a nullable ghost column via `ALTER TABLE ... ADD COLUMN`

### Running Tests

```bash
# Check installed dependencies
python dags/test_check_installed_dependencies.py

# Basic DAG validation
python dags/test_dag.py
```

---

## Documentation Index

| Document | Description |
|----------|-------------|
| [overview.md](overview.md) | High-level platform description |
| [architecture.md](architecture.md) | Five-layer architecture summary |
| [schema-evolution-process.md](schema-evolution-process.md) | SEP purpose and workflow steps |
| [raw-vs-dbo-sep.md](raw-vs-dbo-sep.md) | Differences between raw and dbo SEP |
| [airflow-orchestration.md](airflow-orchestration.md) | Airflow DAG patterns and roles |
| [azure-devops-history.md](azure-devops-history.md) | Legacy ADO pipeline history |
| [demand-forecasting.md](demand-forecasting.md) | Forecasting feature engineering |
| [encoding-decoding-and-reverse-processing.md](encoding-decoding-and-reverse-processing.md) | Interoperability layer |
| [postgres-frontend-integration.md](postgres-frontend-integration.md) | PostgreSQL sync and integration |
| [ml-handoff.md](ml-handoff.md) | Feature-engineering contract with ML |
| [folder-guide.md](folder-guide.md) | Per-folder purpose reference |
| **[data-models.md](data-models.md)** | **Complete ER diagram and table reference** |
| **[index.md](index.md)** | **This document — master reference** |
