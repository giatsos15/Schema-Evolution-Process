# Schema Evolution Raw

This folder contains the raw-schema SEP implementation and Azure DevOps pipeline YAML files.

## Purpose

- validate raw schema compatibility before any data upload
- create or update raw-layer structures
- parse file-based inputs into raw schema tables
- support downstream mapping and population of dbo tables

## Azure DevOps pipelines

| File | Purpose |
|---|---|
| `raw_schema_evolution.yml` | Runs the full raw SEP |
| `raw_master_load.yml` | Loads master-data tables into the raw schema |

## Scripts structure

```
Scripts/
├── schema_evolution_process/   # 11-step SEP implementation (raw variant)
│   ├── run_the_two_schemas.py   # Step 1: compares existing vs new schema
│   ├── generate_new_schema.py   # Step 2: parses Mermaid diagram → schema JSON
│   ├── manage_schemas.py        # Step 3: applies schema baseline to Blob Storage
│   ├── schema_validation.py     # Step 4: validates schema compatibility
│   ├── schema_monitoring.py     # Step 5: monitors schema drift and reports
│   ├── schema_utils.py          # Shared SEP helpers
│   └── delete_tmp_schema.py     # Step 11: cleans up temporary schema artifacts
├── load_restore_backup/        # Table load and restore scripts (mirrors dbo variant)
├── connection/                 # DB connection helpers
├── azure/                      # Azure Blob utilities
├── create_alter_datatypes_historical_data/  # DDL steps for column changes
└── delete/                     # Cleanup scripts
```

Schema baselines are stored in Azure Blob Storage at `schemas/raw/baseline/latest_schema.json`.

For full SEP documentation see `docs/schema-evolution-process.md` and `docs/raw-vs-dbo-sep.md`.