# Raw vs dbo Schema Evolution Process

## Raw SEP

The raw SEP handles file-based ingestion into raw schema tables.

### Input source
Raw files placed into data-oriented folders.

### Goal
Parse source files into raw tables that can later be mapped into downstream structures.

### Characteristics
- file-based input
- schema checks before upload
- table creation/update support
- raw data landing and mapping support

## dbo SEP

The dbo SEP handles ingestion into dbo schema tables.

### Input source
Files typically delivered through Azure Storage.

### Goal
Populate structured dbo tables after verifying schema compatibility.

### Characteristics
- cloud/file delivery based input
- schema checks before upload
- controlled structural updates
- business-facing target table population

## Shared principle

Both processes follow the same key rule:

> No upload should occur before schema compatibility has been checked.