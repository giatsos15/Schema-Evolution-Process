# Only Schema Evolution dbo

This folder contains the dbo-schema SEP implementation, Azure DevOps pipeline YAML files, and supporting scripts.

## Purpose

- manage dbo schema evolution through the 11-step SEP
- store the canonical Mermaid schema definition (source of truth for all structural DB changes)
- run table creation, column alteration, trigger, and timestamp steps
- load and validate master-data and transactional tables
- export processed tables to Azure Blob Storage as Parquet

## Mermaid schema — source of truth

The file `schemas/schema_diagram.mmd` is the canonical ER definition for the dbo layer.
The SEP parses this file in `generate_new_schema.py` to detect structural changes.
All schema modifications must start here.

## Azure DevOps pipelines

| File | Purpose |
|---|---|
| `only_dbo_schema_evolution.yml` | Runs the full dbo SEP |
| `master.yml` | Loads master-data tables |
| `product_location.yml` | Loads product-location data |
| `transactional.yml` | Loads transactional tables |
| `raw_load_transactional.yml` | Loads raw transactional data into dbo |
| `upload_tables_to_parquet.yml` | Exports dbo tables to Parquet in Azure Blob |
| `purchase_Requisition_Item_and_tender_purchase_requitision_item.yaml` | Loads PR items and tender-PR items |
| `tender_and_purchase_requitision.yaml` | Loads tender and purchase requisition data |

## Scripts structure

```
Scripts/
├── schema_evolution_process/   # 11-step SEP implementation
│   ├── run_the_two_schemas.py   # Step 1: compares existing vs new schema
│   ├── generate_new_schema.py   # Step 2: parses Mermaid diagram → schema JSON
│   ├── manage_schemas.py        # Step 3: applies schema baseline to Blob Storage
│   ├── schema_validation.py     # Step 4: validates schema compatibility
│   ├── schema_monitoring.py     # Step 5: monitors schema drift and reports
│   ├── schema_utils.py          # Shared SEP helpers
│   └── delete_tmp_schema.py     # Step 11: cleans up temporary schema artifacts
├── load_restore_backup/        # Table load, restore, and backup scripts
│   ├── load_data.py             # Generic table data loader
│   ├── load_validation.py       # Validates loaded data
│   ├── backup_data.py           # Backs up table data before changes
│   ├── restore_data.py          # Restores from backup
│   ├── master_tables_product.py       # Loads PRODUCT master data
│   ├── master_tables_location.py      # Loads LOCATION master data
│   ├── master_tables_supplier.py      # Loads SUPPLIER master data
│   ├── master_product_location.py     # Loads PRODUCT_LOCATION joins
│   ├── purchase_requisition.py        # Loads PURCHASE_REQUISITION
│   ├── purchase_requisition_item.py   # Loads PURCHASE_REQUISITION_ITEM
│   ├── demand.py                      # Loads DEMAND
│   ├── inventory.py                   # Loads INVENTORY
│   ├── replenishment_shipments.py     # Loads REPLENISHMENT_SHIPMENTS
│   ├── transactional_tables.py        # Loads all transactional tables
│   ├── raw_demand_upload.py           # Uploads raw demand data
│   ├── raw_inventory_upload.py        # Uploads raw inventory data
│   ├── raw_replenishment_shipments_upload.py  # Uploads raw replenishment data
│   ├── update_timestamp.py            # Updates row timestamps post-load
│   └── data_mapping.py                # Column mapping helpers
├── connection/                 # DB connection helpers
├── azure/                      # Azure Blob utilities
├── create_alter_datatypes_historical_data/  # DDL steps for column changes
└── delete/                     # Cleanup scripts
```

For full SEP documentation see `docs/schema-evolution-process.md` and `docs/raw-vs-dbo-sep.md`.