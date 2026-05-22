import os
import re
import json
import logging
import sys
from azure.storage.blob import BlobServiceClient
from azure.core.exceptions import ResourceNotFoundError
 
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

try:
    from airflow.sdk import Variable
except Exception:
    try:
        from airflow.models import Variable
    except Exception:
        Variable = None


def get_config_value(name, default=None):
    """
    Reads config in this order:
    1. Existing environment variable
    2. Airflow Variable
    3. Default value

    If found in Airflow Variables, also copies it into os.environ
    so other imported utilities can use os.environ normally.
    """
    value = os.environ.get(name)

    if value not in (None, ""):
        return value

    if Variable is not None:
        try:
            value = Variable.get(name)
            if value not in (None, ""):
                os.environ[name] = str(value)
                return str(value)
        except Exception:
            pass

    return default

DEFAULT_BASE_DIR = "/opt/airflow/repo" if os.path.exists("/opt/airflow/repo") else os.getcwd()

BASE_DIR = get_config_value("BUILD_SOURCESDIRECTORY", DEFAULT_BASE_DIR)

SCHEMA_FILE_PATH = get_config_value(
    "DBO_SCHEMA_MMD_PATH",
    os.path.join(BASE_DIR, "only_schema_evolution_dbo", "schemas", "schema_diagram.mmd")
)

TMP_DIR = get_config_value(
    "TMP_SCHEMA_DIR",
    os.path.join(BASE_DIR, "tmp_schema")
)

INITIAL_SCHEMA_JSON = os.path.join(TMP_DIR, "initial_schema.json")

BASELINE_BLOB_NAME = "schemas/dbo/baseline/latest_schema.json"

EXCLUDED_COLUMNS = {"LoadDate", "LoadBatchID", "InsertedAt", "UpdatedAt"}
 
def mermaid_to_json(content):
    entity_pattern = re.compile(r'(\w+)\s*{([^}]*)}', re.DOTALL)
    entities = entity_pattern.findall(content)
    json_list = []
 
    for entity_name, fields_block in entities:
        fields = fields_block.strip().split('\n')
 
        for field in fields:
            field = field.strip()
 
            if not field or field.startswith('%%'):
                continue
 
            match = re.match(r'(\w+)\s+(\w+)(?:\s+(PK|FK))?', field)
 
            if match:
                data_type, column_name, constraint = match.groups()
 
                if column_name in EXCLUDED_COLUMNS:
                    continue
 
                entry = {
                    "TABLE_NAME": entity_name,
                    "COLUMN_NAME": column_name,
                    "DATA_TYPE": data_type
                }
 
                if constraint == "PK":
                    entry["CONSTRAINT"] = "PRIMARY KEY"
                elif constraint == "FK":
                    entry["CONSTRAINT"] = "FOREIGN KEY"
 
                json_list.append(entry)
 
    if not json_list:
        logging.warning("No valid entities/columns parsed from mermaid content.")
 
    return json_list
 
 
def get_container_client():
    azure_connection_string = get_config_value("AZURE_CONNECTION_STRING")
    container = get_config_value("CONTAINER_NAME")

    if not azure_connection_string:
        logging.critical("Missing AZURE_CONNECTION_STRING")
        sys.exit(1)

    if not container:
        logging.critical("Missing CONTAINER_NAME")
        sys.exit(1)

    try:
        blob_service_client = BlobServiceClient.from_connection_string(azure_connection_string)
        return blob_service_client.get_container_client(container)
    except Exception as e:
        logging.critical(f"Failed to connect to Azure Blob Storage: {e}")
        sys.exit(1)
 
 
def download_baseline_schema():
    container_client = get_container_client()

    try:
        blob_client = container_client.get_blob_client(BASELINE_BLOB_NAME)
        data = blob_client.download_blob().readall()

        if not data:
            logging.warning(
                f"Baseline schema blob exists but is empty: {BASELINE_BLOB_NAME}. "
                "Treating this as first run."
            )
            return None

        text = data.decode("utf-8").strip()

        if not text:
            logging.warning(
                f"Baseline schema blob exists but contains only whitespace: {BASELINE_BLOB_NAME}. "
                "Treating this as first run."
            )
            return None

        try:
            baseline_schema = json.loads(text)
        except json.JSONDecodeError as e:
            logging.critical(
                f"Baseline schema blob exists but does not contain valid JSON: "
                f"{BASELINE_BLOB_NAME}. Error: {e}"
            )
            sys.exit(1)

        if not baseline_schema:
            logging.warning(
                f"Baseline schema JSON is empty: {BASELINE_BLOB_NAME}. "
                "Treating this as first run."
            )
            return None

        logging.info(f"Downloaded baseline schema from Azure Blob: {BASELINE_BLOB_NAME}")
        return baseline_schema

    except ResourceNotFoundError:
        logging.warning(f"Baseline schema not found in Azure Blob: {BASELINE_BLOB_NAME}")
        return None

    except Exception as e:
        logging.critical(f"Failed to download baseline schema from Azure Blob: {e}")
        sys.exit(1)
 
 
def create_initial_schema_from_current_mmd():
    if not os.path.exists(SCHEMA_FILE_PATH):
        logging.critical(f"Schema file not found: {SCHEMA_FILE_PATH}")
        sys.exit(1)
 
    with open(SCHEMA_FILE_PATH, "r", encoding="utf-8") as f:
        content = f.read()
 
    schema_json = mermaid_to_json(content)
 
    if not schema_json:
        logging.critical("Current Mermaid schema parsed as empty. Cannot create initial schema.")
        sys.exit(1)
 
    logging.info("Created initial schema from current Mermaid file because no Azure baseline exists.")
 
    return schema_json
 
 
def main():
    os.makedirs(TMP_DIR, exist_ok=True)
 
    baseline_schema = download_baseline_schema()
 
    if baseline_schema is None:
        logging.info("First run detected. Using current schema as initial schema.")
        initial_schema = create_initial_schema_from_current_mmd()
    else:
        initial_schema = baseline_schema
 
    with open(INITIAL_SCHEMA_JSON, "w", encoding="utf-8") as f:
        json.dump(initial_schema, f, indent=4, ensure_ascii=False)
 
    logging.info(f"Initial schema written to: {INITIAL_SCHEMA_JSON}")
 
 
if __name__ == "__main__":
    main()