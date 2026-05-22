# Azure ML Parquet Utilities

This folder contains utilities for exporting database tables as Parquet files to Azure Blob Storage.

## Purpose

- export all tables from an Azure SQL database in compressed Parquet format
- support downstream analytical and ML consumption
- handle large tables through chunked upload logic

## Scripts

### `upload_table_in_chunks_to_azure.py`

Connects to Azure SQL, iterates over all tables, and uploads each one to a dedicated Azure Blob Storage container in chunks.

| Setting | Value |
|---|---|
| Chunk size | 100,000 rows |
| Parallel upload threads | 4 |
| Output format | Snappy-compressed Parquet |
| Container naming | one container per table (lowercase, underscores removed) |

**Environment variables required:** `AZURE_CONNECTION_STRING`

See `.env.example` in the repository root for a full reference template.