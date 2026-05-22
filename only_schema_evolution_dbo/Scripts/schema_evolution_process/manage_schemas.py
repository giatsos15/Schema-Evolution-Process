import os
import json
import pandas as pd
import csv
import logging
import sys
from datetime import datetime
from azure.storage.blob import BlobServiceClient
from airflow.operators.python import get_current_context


logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

try:
    from airflow.sdk import Variable
except Exception:
    try:
        from airflow.models import Variable
    except Exception:
        Variable = None


def get_config_value(name, default=None):
    """`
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

TMP_DIR = get_config_value(
    "TMP_SCHEMA_DIR",
    os.path.join(BASE_DIR, "tmp_schema")
)

now_str = datetime.now().strftime("%Y%m%d_%H%M%S")

BASELINE_LATEST_BLOB = "schemas/dbo/baseline/latest_schema.json"
BASELINE_HISTORY_BLOB = f"schemas/dbo/baseline/history/schema_{now_str}.json"


def set_airflow_variable(name, value):
    """Push a value to XCom so downstream tasks can pull it."""
    get_current_context()["ti"].xcom_push(key=name, value=value)


def get_container_client():
    azure_connection_string = get_config_value("AZURE_CONNECTION_STRING")
    container = get_config_value("CONTAINER_NAME")

    if not azure_connection_string:
        logging.critical("Missing AZURE_CONNECTION_STRING")
        raise ValueError("Missing AZURE_CONNECTION_STRING")

    if not container:
        logging.critical("Missing CONTAINER_NAME")
        raise ValueError("Missing CONTAINER_NAME")

    blob_service_client = BlobServiceClient.from_connection_string(azure_connection_string)
    return blob_service_client.get_container_client(container)


def upload_blob_bytes(file_bytes, blob_name):
    container_client = get_container_client()
    container_client.upload_blob(name=blob_name, data=file_bytes, overwrite=True)
    logging.info(f"Uploaded blob: {blob_name}")


def upload_new_schema_as_baseline(new_schema_path, write_history=False):
    """
    Upload current new_schema.json to Azure Storage as the latest baseline schema.
    Optionally also upload a timestamped historical copy.
    """
    try:
        with open(new_schema_path, "rb") as f:
            file_bytes = f.read()

        upload_blob_bytes(file_bytes, BASELINE_LATEST_BLOB)

        if write_history:
            upload_blob_bytes(file_bytes, BASELINE_HISTORY_BLOB)

        logging.info("Uploaded new_schema.json as Azure baseline schema.")

    except Exception as e:
        logging.critical(f"Failed to upload new schema baseline: {e}")
        raise


def load_schema_to_df(json_path):
    """Load schema from JSON, validate columns, return DataFrame."""
    try:
        if not os.path.exists(json_path) or os.stat(json_path).st_size == 0:
            logging.warning(f"Schema file empty or missing: {json_path}")
            return pd.DataFrame(columns=["TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "CONSTRAINT"])

        with open(json_path, "r", encoding="utf-8") as f:
            data = json.load(f)

        if not data:
            logging.warning(f"Schema JSON empty: {json_path}")
            return pd.DataFrame(columns=["TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "CONSTRAINT"])

        df = pd.DataFrame(data)
        df.columns = [col.strip().upper() for col in df.columns]

        for required in ['TABLE_NAME', 'COLUMN_NAME', 'DATA_TYPE']:
            if required not in df.columns:
                logging.critical(f"Field {required} missing from schema: {json_path}")
                raise ValueError(f"The field {required} does not exist in the schema!")

        if 'CONSTRAINT' not in df.columns:
            df['CONSTRAINT'] = ''

        df['CONSTRAINT'] = df['CONSTRAINT'].fillna('').astype(str)

        return df

    except Exception as e:
        logging.error(f"Error loading schema {json_path}: {e}")
        raise


def main():
    prev_schema_path = os.path.join(TMP_DIR, "initial_schema.json")
    new_schema_path = os.path.join(TMP_DIR, "new_schema.json")
    excluded_columns = {'LoadDate', 'LoadBatchID', 'InsertedAt', 'UpdatedAt'}

    set_airflow_variable("SCHEMA_DIFF_CREATED", "false")

    try:
        if not (os.path.exists(prev_schema_path) and os.path.exists(new_schema_path)):
            logging.critical("One of the schema files is missing (initial_schema.json or new_schema.json).")
            raise FileNotFoundError("Missing required schema files.")

        df_prev = load_schema_to_df(prev_schema_path)
        df_new = load_schema_to_df(new_schema_path)

    except Exception as e:
        logging.critical(f"Failure loading schemas: {e}")
        sys.exit(1)

    try:
        df_prev = df_prev[~df_prev['COLUMN_NAME'].isin(excluded_columns)].copy()
        df_new = df_new[~df_new['COLUMN_NAME'].isin(excluded_columns)].copy()

        if df_prev.empty and df_new.empty:
            logging.warning("Both schemas are empty. No diff exists.")

            try:
                upload_new_schema_as_baseline(new_schema_path, write_history=False)
            except Exception:
                sys.exit(1)

            return

        df_prev['KEY'] = df_prev['TABLE_NAME'].astype(str) + '.' + df_prev['COLUMN_NAME'].astype(str)
        df_new['KEY'] = df_new['TABLE_NAME'].astype(str) + '.' + df_new['COLUMN_NAME'].astype(str)

        prev_keys = set(df_prev['KEY'])
        new_keys = set(df_new['KEY'])

        added = new_keys - prev_keys
        removed = prev_keys - new_keys

        diff_rows = []

        for key in added:
            row = df_new[df_new['KEY'] == key].iloc[0]
            diff_rows.append([
                "ADDED",
                key,
                "",
                "",
                row['DATA_TYPE'],
                row.get('CONSTRAINT', '')
            ])

        for key in removed:
            row = df_prev[df_prev['KEY'] == key].iloc[0]
            diff_rows.append([
                "REMOVED",
                key,
                row['DATA_TYPE'],
                row.get('CONSTRAINT', ''),
                "",
                ""
            ])

        common = new_keys & prev_keys

        for key in common:
            old_row = df_prev[df_prev['KEY'] == key].iloc[0]
            new_row = df_new[df_new['KEY'] == key].iloc[0]

            old_data_type = old_row['DATA_TYPE']
            new_data_type = new_row['DATA_TYPE']

            old_constraint = old_row.get('CONSTRAINT', '')
            new_constraint = new_row.get('CONSTRAINT', '')

            if old_data_type != new_data_type or old_constraint != new_constraint:
                diff_rows.append([
                    "CHANGED",
                    key,
                    old_data_type,
                    old_constraint,
                    new_data_type,
                    new_constraint
                ])

        if not diff_rows:
            logging.info("No schema differences detected, diff file will NOT be created/uploaded.")

            try:
                upload_new_schema_as_baseline(new_schema_path, write_history=False)
            except Exception as e:
                logging.critical(f"Failed to upload baseline schema although no differences found: {e}")
                sys.exit(1)

            set_airflow_variable("SCHEMA_DIFF_CREATED", "false")
            return

        os.makedirs(TMP_DIR, exist_ok=True)

        diff_csv_name = f'Differences_{now_str}.csv'
        diff_csv_path = os.path.join(TMP_DIR, diff_csv_name)

        try:
            with open(diff_csv_path, "w", encoding="utf-8-sig", newline='') as f:
                writer = csv.writer(f)
                writer.writerow([
                    "Type",
                    "Key",
                    "Old_DATA_TYPE",
                    "Old_CONSTRAINT",
                    "New_DATA_TYPE",
                    "New_CONSTRAINT"
                ])
                writer.writerows(diff_rows)

            logging.info(f"Diff saved locally as {diff_csv_path}")

        except Exception as e:
            logging.critical(f"Error writing diff file: {e}")
            raise

        try:
            with open(diff_csv_path, "rb") as f:
                file_bytes = f.read()

        except Exception as e:
            logging.critical(f"Error reading diff CSV for upload: {e}")
            raise

        try:
            diff_blob_name = f"schemas/{diff_csv_name}"

            upload_blob_bytes(file_bytes, diff_blob_name)

            logging.info(f"Uploaded {diff_csv_name} to Azure Storage as {diff_blob_name}.")

            upload_new_schema_as_baseline(new_schema_path, write_history=True)

            set_airflow_variable("SCHEMA_DIFF_CREATED", "true")
            set_airflow_variable("SCHEMA_DIFF_FILE", diff_csv_name)

        except Exception as e:
            logging.critical(f"Failed to upload {diff_csv_name} or baseline schema to Azure Storage: {e}")
            raise

    except Exception as e:
        logging.critical(f"Schema diff process failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()