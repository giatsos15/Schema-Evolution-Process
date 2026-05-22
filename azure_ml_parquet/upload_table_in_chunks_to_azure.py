from io import BytesIO  # can be removed if unused
import os
import base64
import re

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import create_engine
from azure.storage.blob import BlobServiceClient, BlobBlock, ContentSettings


def get_clean_connection_string() -> str:
    """
    Extract the SQLAlchemy connection string from env var DB_CONNECTION_STRING.

    Supports two forms:
    - Raw connection string, e.g.
      "mssql+pyodbc://user:pass@server:1433/db?driver=ODBC+Driver+17+for+SQL+Server"
    - Or something that wraps it like: 'create_engine("...")'
    """
    db_env_var = os.getenv("DB_CONNECTION_STRING", "")
    match = re.search(r'create_engine\("([^"]+)"', db_env_var)
    return match.group(1) if match else db_env_var


# --------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------
table_names = [
    "PRODUCT",
    "DEMAND",
    "INVENTORY",
    "REPLENISHMENT_SHIPMENTS",
    "LANE",
    "LOCATION",
    "SUPPLIER",
    "PURCHASE_REQUISITION",
    "PRODUCT_LOCATION",
    "export_products",
]

db_chunksize_rows = 100_000              # how many rows to fetch from SQL per chunk
blob_block_size_bytes = 8 * 1024 * 1024  # 8 MiB per staged Azure block

# --------------------------------------------------------------------
# Database connection (one-line SQLAlchemy URI from env)
# --------------------------------------------------------------------
db_connection_string = get_clean_connection_string()
if not db_connection_string:
    raise ValueError("DB_CONNECTION_STRING environment variable is required")

print(f"Using DB connection string (truncated): {db_connection_string[:80]}...")

engine = create_engine(db_connection_string)

# --------------------------------------------------------------------
# Azure Blob connection
# --------------------------------------------------------------------
azure_connection_string = os.environ["AZURE_CONNECTION_STRING"]
blob_service_client = BlobServiceClient.from_connection_string(azure_connection_string)


class BlockBlobStreamingSink:
    """
    A file-like sink that writes to Azure Block Blob using staged blocks.

    ParquetWriter will call .write() multiple times; we buffer up to `block_size`
    then stage each block, and finally commit block list on .close().
    """

    def __init__(
        self,
        blob_client,
        block_size: int = 8 * 1024 * 1024,
        content_type: str = "application/vnd.apache.parquet",
    ):
        self.blob_client = blob_client
        self.block_size = block_size
        self.buffer = bytearray()
        self.block_ids = []
        self.block_index = 0
        self.bytes_written = 0
        self.content_type = content_type
        self.closed = False

    def _next_block_id(self) -> str:
        raw = f"{self.block_index:08d}".encode("ascii")
        self.block_index += 1
        return base64.b64encode(raw).decode("ascii")

    def _stage(self, data: bytes):
        block_id = self._next_block_id()
        self.blob_client.stage_block(block_id=block_id, data=data)
        self.block_ids.append(BlobBlock(block_id=block_id))

    def write(self, b):
        if isinstance(b, memoryview):
            b = b.tobytes()
        elif not isinstance(b, (bytes, bytearray)):
            b = bytes(b)

        self.buffer.extend(b)

        # Stage full blocks
        while len(self.buffer) >= self.block_size:
            chunk = bytes(self.buffer[:self.block_size])
            self._stage(chunk)
            del self.buffer[:self.block_size]

        self.bytes_written += len(b)
        return len(b)

    def flush(self):
        # We intentionally defer committing the last partial block until close()
        return

    def tell(self):
        return self.bytes_written

    def close(self):
        if self.closed:
            return

        # Stage remaining tail as final block, if any
        if self.buffer:
            self._stage(bytes(self.buffer))
            self.buffer.clear()

        # Commit all staged blocks
        if self.block_ids:
            self.blob_client.commit_block_list(
                self.block_ids,
                content_settings=ContentSettings(content_type=self.content_type),
            )

        self.closed = True


# --------------------------------------------------------------------
# Main loop: read each table in chunks -> stream Parquet -> Azure Blob
# --------------------------------------------------------------------
for table_name in table_names:
    container_name = table_name.lower().replace("_", "")
    parquet_blob_name = f"{table_name.lower()}.parquet"

    # Ensure container exists (ignore "already exists" errors)
    try:
        blob_service_client.create_container(container_name)
        print(f"Container '{container_name}' created.")
    except Exception as e:
        print(
            f"Container '{container_name}' may already exist or failed to create: {e}"
        )

    blob_client = blob_service_client.get_blob_client(
        container=container_name,
        blob=parquet_blob_name,
    )

    # Overwrite existing blob if present
    try:
        blob_client.delete_blob()
        print(f"Existing blob '{parquet_blob_name}' in '{container_name}' deleted.")
    except Exception:
        # It's fine if it doesn't exist yet
        pass

    sql = f"SELECT * FROM dbo.{table_name}"
    first_chunk = True
    writer = None
    sink = None
    total_rows = 0

    print(f"Starting export of table '{table_name}'...")

    try:
        # 🔑 Use a raw DBAPI connection so pandas can call .cursor()
        conn = engine.raw_connection()
        try:
            for df_chunk in pd.read_sql_query(sql, conn, chunksize=db_chunksize_rows):
                if df_chunk is None or df_chunk.empty:
                    continue

                total_rows += len(df_chunk)

                if first_chunk:
                    # Infer schema from first chunk
                    schema = pa.Schema.from_pandas(df_chunk, preserve_index=False)
                    sink = BlockBlobStreamingSink(
                        blob_client,
                        block_size=blob_block_size_bytes,
                    )
                    writer = pq.ParquetWriter(
                        sink,
                        schema=schema,
                        compression="snappy",
                    )
                    first_chunk = False

                # Write chunk as a Parquet row group
                table = pa.Table.from_pandas(
                    df_chunk,
                    schema=schema,
                    preserve_index=False,
                )
                writer.write_table(table)
        finally:
            conn.close()

        if writer is not None:
            # Finalize Parquet and commit Azure blocks
            writer.close()
            sink.close()
            print(
                f"Wrote {total_rows} rows of '{table_name}' "
                f"to blob '{container_name}/{parquet_blob_name}'."
            )
        else:
            print(f"Table '{table_name}' appears empty; no blob written.")

    except Exception as e:
        print(f"Error while processing table '{table_name}': {e}")
        # Attempt to close/commit if partially written
        try:
            if writer is not None:
                writer.close()
        except Exception:
            pass
        try:
            if sink is not None:
                sink.close()
        except Exception:
            pass
        # Re-raise to fail the pipeline
        raise

# Clean up DB resources
engine.dispose()
print("All tables processed, engine disposed.")
