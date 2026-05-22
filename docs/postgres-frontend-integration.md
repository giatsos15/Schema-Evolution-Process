# PostgreSQL Front-End Integration

## Purpose

The repository includes logic for communication with a PostgreSQL front-end database.

## Responsibilities

- synchronize processed data with PostgreSQL
- move data from internal structures toward front-end-facing storage
- support reverse flows back into the platform where required
- ensure interoperability between internal/customer databases and the front-end layer

## Main implementation area

Most of this logic is located in:
- `data_ingestion_sap_stavros/`

## Typical operations

- export to PostgreSQL
- PostgreSQL to parquet conversion
- translation of domain values
- reverse synchronization
- verification of updates