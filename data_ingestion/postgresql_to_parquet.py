import pandas as pd
import os
import logging
from datetime import datetime
from sqlalchemy import create_engine, text, inspect
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
import psycopg2
from sqlalchemy.pool import NullPool

# --------------------------------------------------------------------
# Setup logging
# --------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s',
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

# --------------------------------------------------------------------
# PostgreSQL connection configuration
# --------------------------------------------------------------------
user = ''
password = ''
host = ''
port = ''
database = ''

# Create connection string for psycopg2
pg_conn_string = f"host={host} port={port} dbname={database} user={user} password={password}"

# SQLAlchemy engine for inspection
connection_string = f'postgresql://{user}:{password}@{host}:{port}/{database}'
engine = create_engine(connection_string, poolclass=NullPool)
logger.info("PostgreSQL engine created successfully")

SCHEMA_NAME = 'control_tower'

# --------------------------------------------------------------------
# Tables we explicitly want to export
# --------------------------------------------------------------------
TARGET_TABLES = [
    "ct_location_hierarchy",
    "ct_purchase_requisition",
    "ct_product_subgroup_hierarchy",
    "ct_replenishment_shipments",
    "ct_product_lane",           
    "ct_supplier",
    "ct_lane",
    "ct_purchasing_office",
    "ct_supervision_area",
    "ct_tender",
    "ct_procurement_group",
    "ct_product_group",
    "ct_location",
    "ct_forecast",
    "ct_demand",
    "ct_product",
    "ct_product_location",
    "ct_product_subgroup",
    "ct_business_forecast",
    "ct_inventory",
]


def get_all_tables(engine, schema=SCHEMA_NAME):
    """Get all table names from the specified schema"""
    inspector = inspect(engine)
    tables = inspector.get_table_names(schema=schema)
    logger.info(f"Found {len(tables)} tables in schema '{schema}'")
    return tables


# Get all tables in schema and filter to TARGET_TABLES
all_tables = get_all_tables(engine, schema=SCHEMA_NAME)

tables = []
for t in TARGET_TABLES:
    if t in all_tables:
        tables.append(t)
    else:
        logger.warning(f"Table '{t}' not found in schema '{SCHEMA_NAME}', skipping.")

logger.info(f"Tables to be exported: {tables}")

# --------------------------------------------------------------------
# Create output directory with timestamp
# --------------------------------------------------------------------
timestamp = datetime.now().strftime("%y_%m_%d_%H%M")
output_dir = Path("./data_ingestion_sap_stavros/postgres")
output_dir.mkdir(parents=True, exist_ok=True)
logger.info(f"Output directory created: {output_dir}")


# --------------------------------------------------------------------
# Standard export function
# --------------------------------------------------------------------
def export_table_to_parquet(table_name, schema, output_dir):
    """Export a single table to parquet format using psycopg2."""
    try:
        logger.info(f"Exporting table: {table_name}")
        query = f'SELECT * FROM {schema}.{table_name}'
        
        # Create a new psycopg2 connection for pandas
        with psycopg2.connect(pg_conn_string) as conn:
            df = pd.read_sql(
                sql=query,
                con=conn
            )
            
        output_file = output_dir / f"{table_name}.parquet"
        df.to_parquet(output_file, index=False)
        logger.info(
            f"Successfully exported {table_name} with {len(df)} rows to {output_file}"
        )
        return True
    except Exception as e:
        logger.error(f"Failed to export table {table_name}: {e}")
        return False


# --------------------------------------------------------------------
# Export selected tables
# --------------------------------------------------------------------
successful_exports = []
failed_exports = []

for table in tables:
    success = export_table_to_parquet(table, SCHEMA_NAME, output_dir)
    if success:
        successful_exports.append(table)
    else:
        failed_exports.append(table)

logger.info("\nExport Summary:")
logger.info(f"Successful: {len(successful_exports)} tables")
logger.info(f"Failed: {len(failed_exports)} tables")

if failed_exports:
    logger.warning(f"Failed tables: {failed_exports}")


# --------------------------------------------------------------------
# Create backup metadata
# --------------------------------------------------------------------
def create_backup_metadata(output_dir, successful_exports):
    """Create metadata file with backup information"""
    try:
        metadata = {
            'backup_timestamp': datetime.now().isoformat(),
            'database_name': 'gred_rg41_control-tower',
            'schema': SCHEMA_NAME,
            'tables_exported': len(successful_exports),
            'exported_tables': successful_exports
        }

        # Get table row counts
        table_counts = {}
        for table in successful_exports:
            try:
                count_query = f'SELECT COUNT(*) as row_count FROM {SCHEMA_NAME}.{table}'
                with psycopg2.connect(pg_conn_string) as conn:
                    count_result = pd.read_sql(count_query, conn)
                table_counts[table] = int(count_result.iloc[0]['row_count'])
            except Exception as e:
                table_counts[table] = f"Error: {e}"

        metadata['table_row_counts'] = table_counts

        # Save metadata
        metadata_file = output_dir / "backup_metadata.json"
        pd.Series(metadata).to_json(metadata_file, indent=2)

        logger.info(f"Backup metadata saved to: {metadata_file}")

    except Exception as e:
        logger.error(f"Failed to create backup metadata: {e}")


# Create metadata file
if successful_exports:
    create_backup_metadata(output_dir, successful_exports)
else:
    logger.warning("No successful exports, skipping metadata creation")


# --------------------------------------------------------------------
# Verify parquet files
# --------------------------------------------------------------------
def verify_parquet_files(output_dir, successful_exports):
    """Verify that all exported parquet files can be read."""
    logger.info("\nVerifying exported parquet files...")

    verified_files = []
    failed_verifications = []

    for table in successful_exports:
        parquet_file = output_dir / f"{table}.parquet"

        try:
            df = pd.read_parquet(parquet_file)
            verified_files.append((table, len(df)))
            logger.info(f"✓ {table}: {len(df)} rows")
        except Exception as e:
            failed_verifications.append((table, str(e)))
            logger.error(f"✗ {table}: {e}")

    return verified_files, failed_verifications


# Verify exports
if successful_exports:
    verified_files, failed_verifications = verify_parquet_files(output_dir, successful_exports)

    logger.info("\nVerification Summary:")
    logger.info(f"Verified: {len(verified_files)} files")
    logger.info(f"Failed verification: {len(failed_verifications)} files")
else:
    logger.warning("No successful exports to verify")

# --------------------------------------------------------------------
# Clean up - close database connection
# --------------------------------------------------------------------
engine.dispose()
logger.info("Database connection closed")

# --------------------------------------------------------------------
# Final summary
# --------------------------------------------------------------------
logger.info(f"\n{'='*50}")
logger.info("BACKUP COMPLETED")
logger.info(f"{'='*50}")
logger.info(f"Backup location: {output_dir}")
logger.info(f"Total tables processed (requested): {len(TARGET_TABLES)}")
logger.info(f"Tables actually found in schema: {len(tables)}")
logger.info(f"Successfully exported: {len(successful_exports)}")
logger.info(f"Failed: {len(failed_exports)}")
logger.info(f"Backup timestamp: {timestamp}")
logger.info(f"{'='*50}")