# Architecture

## Architecture Layers

The repository is best understood as five connected layers.

### 1. Schema Definition and Schema Evolution
Schema changes are controlled through SEP workflows and, in some implementations, Mermaid `.mmd` schema definition files.

### 2. Ingestion
Raw files and Azure-based files are ingested into raw and dbo schema tables only after schema checks succeed.

### 3. Orchestration
Execution was first controlled through Azure DevOps pipelines and later through Airflow DAGs.

### 4. Forecasting Feature Engineering
Demand data is transformed into ML-ready feature datasets.

### 5. External Integration
Processed data is exchanged with PostgreSQL/front-end systems through translation, encoding/decoding, and reverse processing utilities.

## Core Architectural Strengths

- schema-aware ingestion
- controlled structural evolution
- separation of operational and analytical layers
- support for multiple data consumers
- backward-compatible repository organization