# CT4 to PostgreSQL Data Ingestion Pipeline

## Project Structure

```
data_ingestion/
├── main.py                               # Main pipeline orchestrator
├── utils.py                              # Shared DB + Blob utilities
├── csv_forms_to_parquet.py              # Excel-to-Parquet converter
├── forecast.py                           # Forecast data ingestion from Azure Blob
├── process_*.py                          # Forward processing modules (9 total)
├── reverse_main.py                       # Reverse pipeline orchestrator
├── reverse_decode_utils.py              # ID decode helpers
├── reverse_process_*.py                 # Reverse processing modules (7 total)
├── reverse_business_upload_by_product.py # Business forecast reverse upload
├── verify_reverse_processing.py         # Post-reverse verification
├── sanity_check.py                       # Data sanity checks
├── postgresql_to_parquet.py             # PostgreSQL snapshot to Parquet
├── Transactional_data.ipynb             # Notebook for transactional data load
├── MaintainLocationParentIDs.sql        # SQL maintenance script
├── ct4_to_postgresql.yml                # Azure DevOps pipeline (CT4 → PostgreSQL)
├── upload_to_ct_postgres.yml            # Azure DevOps pipeline (upload to CT PostgreSQL)
├── update_final_tables.yml              # Azure DevOps pipeline (final table updates)
└── README.md
```

---

## Quick Start

### Prerequisites

* Python 3.12
* PostgreSQL 12 or newer
* Azure SQL Database
* Azure Blob Storage
* Required Python packages:

```bash
pandas sqlalchemy psycopg2-binary azure-storage-blob pyarrow fastparquet openpyxl
```

### Installation

```bash
pip install -r data_ingestion_sap_stavros/requirements.txt
```

### Running the Pipeline

```bash
# Run complete pipeline
python main.py

# Run specific steps
python main.py --steps product location inventory demand

# Validate prerequisites only
python main.py --validate-only

# Convert Excel forms to Parquet
python csv_forms_to_parquet.py

# Upload tables to Azure Blob Storage
python upload_table_in_chunks_to_azure.py
```

---

## Script Overview

### main.py – Pipeline Orchestrator

Coordinates the execution of all processing modules.

Execution modes:

```bash
python main.py
python main.py --steps product location
python main.py --validate-only
```

Processing sequence:

1. Product Groups
2. Products
3. Locations
4. Location Hierarchy
5. Product-Location
6. Suppliers
7. Inventory
8. Demand
9. Business Forecast

Key features:

* Step-level error isolation
* Performance timing per module
* Logging for traceability
* Selective execution
* Resource cleanup

---

### csv_forms_to_parquet.py – Excel Converter

Converts Excel forms to Parquet format with type handling.

Conversion process:

1. Scans `forms/` directory for `.xlsx` files
2. Extracts the 'Data' sheet
3. Handles mixed types and coercion
4. Tries PyArrow, falls back to FastParquet, then strings
5. Logs conversion results

Key features:

* Multi-engine fallback
* Conversion statistics and logging
* Timestamped records

---

### Reverse Processing Modules (reverse_process_*.py)

Decode encoded IDs and push data back from Azure SQL to Azure Blob Storage.

| Module | Description |
| --- | --- |
| `reverse_process_product.py` | Decode and reverse-upload product data |
| `reverse_process_location.py` | Decode and reverse-upload location data |
| `reverse_process_lane.py` | Decode and reverse-upload lane data |
| `reverse_process_product_location.py` | Decode and reverse-upload product-location data |
| `reverse_process_supplier.py` | Decode and reverse-upload supplier data |
| `reverse_process_purchase_requisition.py` | Decode and reverse-upload purchase requisition data |
| `reverse_process_business_forecast.py` | Decode and reverse-upload business forecast data |

---

### reverse_main.py – Reverse Pipeline Orchestrator

Coordinates the execution of all `reverse_process_*.py` modules in the correct order.

---

### reverse_decode_utils.py – Decode Helpers

Shared utilities for decoding encoded identifiers back to original values before reverse upload.

---

### reverse_business_upload_by_product.py – Business Forecast Reverse Upload

Uploads decoded business forecast data to Azure Blob Storage partitioned by product.

---

### verify_reverse_processing.py – Post-reverse Verification

Runs SQL queries against the dbo tables to verify that the reverse processing applied correctly. Prints sample rows and update counts per table.

---

### forecast.py – Forecast Data Ingestion

Reads forecast parquet files from Azure Blob Storage and loads them into the Azure SQL database.

---

### sanity_check.py – Data Sanity Checks

Validates row counts, null rates, and referential integrity after ingestion.

---

### postgresql_to_parquet.py – PostgreSQL Snapshot to Parquet

Exports all tables in the `control_tower` PostgreSQL schema to individual Parquet files in Azure Blob Storage. Uses `NullPool` to avoid connection leaks during bulk export.

---

### Processing Modules (process_*.py)

Domain-specific processors for PostgreSQL ingestion.

| Module                     | Description            | Dependencies        |
| -------------------------- | ---------------------- | ------------------- |
| process_product_group      | Product categories     | -                   |
| process_product            | Product data           | Product groups      |
| process_location           | Location info          | -                   |
| process_location_hierarchy | Hierarchy mapping      | Locations           |
| process_product_location   | Product-location joins | Products, Locations |
| process_supplier           | Supplier master        | -                   |
| process_inventory          | Inventory levels       | Products, Locations |
| process_demand             | Historical demand      | Products, Locations |
| process_business_forecast  | Business forecasts     | Products, Locations |

---

## Configuration

### Environment Variables

| Variable | Description |
| --- | --- |
| `DB_CONNECTION_STRING` | Full SQLAlchemy connection string for Azure SQL (CT4) |
| `AZURE_CONNECTION_STRING` | Azure Blob Storage connection string |
| `AZURE_CONNECTION_STRING_CT4` | CT4-specific Azure Blob connection string |
| `AZURE_CONNECTION_STRING_GREDRG41` | ML/demand forecasting Azure Blob connection string |
| `PS_ENGINE_CONNECTION` | Full SQLAlchemy connection string for PostgreSQL front-end |
| `DB_SERVER` | Azure SQL server hostname (used by SEP scripts) |
| `DB_DATABASE` | Azure SQL database name |
| `DB_USER` | Azure SQL username |
| `DB_PASSWORD` | Azure SQL password |
| `DB_DRIVER` | ODBC driver name (default: `ODBC Driver 17 for SQL Server`) |

See `.env.example` in the repository root for a full reference template.

### SQLAlchemy Configuration

```python
pool_size=10
max_overflow=20
pool_timeout=30
pool_pre_ping=True
echo=True
```

---

## Error Handling

### Step Isolation

```python
def run_pipeline_step(step_function, step_name):
    try:
        step_function()
        return True
    except Exception:
        logger.error(f"{step_name} failed")
        return False
```

### Azure DevOps Handling

```yaml
- script: |
    python main.py || \
    (echo "Pipeline failed - continuing gracefully" && exit 0)
  displayName: "Run Pipeline"
```

### Excel Conversion Fallbacks

* Handles missing 'Data' sheets
* Manages file locks and encoding
* Tries multiple engines with validation

---

## Performance Optimization

* Chunked processing to reduce memory use
* Parallel uploads with `max_concurrency=4`
* Connection pooling (10 base + 20 overflow)
* Shared engines across modules
* No disk I/O (uses BytesIO)

---

## Monitoring

### Metrics

| Metric            | Description           |
| ----------------- | --------------------- |
| Step Success Rate | Completion percentage |
| Pipeline Duration | Target < 30 min       |
| Memory Footprint  | < 2 GB with chunking  |

### Conversion Stats Example

```
Total files: 15
Successful: 14
Failed: 1
Engine usage: pyarrow (10), fastparquet (3), fallback (1)
```

### Status Table

| Status          | Meaning                    |
| --------------- | -------------------------- |
| Completed       | All modules succeeded      |
| Partial Success | At least one module failed |
| Failed          | Pipeline didn't run        |

---

## Azure DevOps Pipeline

### File: `ct4_to_postgres.yml`

* Supports two environments
* Verifies ODBC and networking
* Executes each module sequentially
* Handles failures gracefully

---

## Troubleshooting

### Common Issues

| Issue              | Description                 | Fix                                |
| ------------------ | --------------------------- | ---------------------------------- |
| ODBC Driver Error  | Cannot connect to Azure SQL | Install MS ODBC 17                 |
| Network Block      | Can't reach server          | Verify IP whitelist step           |
| Data Type Conflict | Excel conversion fails      | Check for asterisks or mixed types |

### Debugging Steps

* Use `--validate-only`
* Review logs under `logs/`
* Test network with `nc -zv <host> 1433`

---

## Design Principles

* Modular: One domain per file
* Resilient: Step isolation
* Performant: Chunking and parallelism
* Observable: Logs and metrics

---

## Support

If issues persist:

* Check logs and Azure DevOps output
* Validate environment variables
* Review database credentials
* Test connectivity manually
