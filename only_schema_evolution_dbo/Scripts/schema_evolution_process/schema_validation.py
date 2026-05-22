import os
import csv
import sys
import logging
from datetime import datetime
from azure.storage.blob import BlobServiceClient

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

SCHEMA_DIR = get_config_value(
    "LOCAL_SCHEMA_DIR",
    get_config_value("TMP_SCHEMA_DIR", os.path.join(BASE_DIR, "tmp_schema"))
)

DIFF_PREFIX = 'Differences_'
VALIDATION_PREFIX = 'Validation_Report_'

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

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
    container_client = blob_service_client.get_container_client(container)
except Exception as e:
    logging.critical(f"Failed to connect to Azure Blob Storage: {e}")
    sys.exit(1)


def download_all_diffs(local_dir):
    try:
        os.makedirs(local_dir, exist_ok=True)

        blob_list = container_client.list_blobs(name_starts_with="schemas/")

        for blob in blob_list:
            if blob.name.startswith("schemas/Differences_") and blob.name.endswith(".csv"):
                local_path = os.path.join(local_dir, os.path.basename(blob.name))

                if not os.path.exists(local_path):
                    with open(local_path, "wb") as f:
                        data = container_client.download_blob(blob.name)
                        f.write(data.readall())

                    logging.info(f"Downloaded blob '{blob.name}' to '{local_path}'")

    except Exception as e:
        logging.critical(f"Failed to download diffs from blob: {e}")
        raise


def upload_file_to_storage(local_path, blob_name):
    try:
        with open(local_path, "rb") as data:
            container_client.upload_blob(name=blob_name, data=data, overwrite=True)

        logging.info(f"Uploaded file '{local_path}' as blob '{blob_name}'")

    except Exception as e:
        logging.critical(f"Failed to upload file '{local_path}' to blob '{blob_name}': {e}")
        raise


def find_latest_csv(prefix, directory):
    try:
        files = [
            f for f in os.listdir(directory)
            if f.startswith(prefix) and f.endswith('.csv')
        ]

        if not files:
            raise FileNotFoundError(f"No CSV file with prefix '{prefix}' found in {directory}")

        files = sorted(files, reverse=True)

        return os.path.join(directory, files[0])

    except Exception as e:
        logging.critical(f"Failed to find latest CSV file: {e}")
        raise


def check_constraints(old_row, new_row):
    old_con = old_row.get('Old_CONSTRAINT', '').upper()
    new_con = new_row.get('New_CONSTRAINT', '').upper()

    if 'PRIMARY KEY' in old_con and 'PRIMARY KEY' not in new_con:
        return "CRITICAL: Removed PRIMARY KEY."

    if 'PRIMARY KEY' not in old_con and 'PRIMARY KEY' in new_con:
        return "INFO: Added PRIMARY KEY."

    if 'FOREIGN KEY' in old_con and 'FOREIGN KEY' not in new_con:
        return "WARNING: Removed FOREIGN KEY."

    if 'UNIQUE' in old_con and 'UNIQUE' not in new_con:
        return "WARNING: Removed UNIQUE constraint."

    return ""


def check_nullable_default(old_row, new_row):
    nullable_change = ""
    default_change = ""

    if 'NULLABLE' in old_row and 'NULLABLE' in new_row:
        if old_row['NULLABLE'] == 'YES' and new_row['NULLABLE'] == 'NO':
            if not new_row.get('DEFAULT', ''):
                nullable_change = "WARNING: Column is NOT NULL without default value."

    if 'DEFAULT' in old_row and 'DEFAULT' in new_row:
        if old_row['DEFAULT'] != new_row['DEFAULT']:
            default_change = "INFO: The default value has changed."

    return f"{nullable_change} {default_change}".strip()


def is_type_compatible(old_type, new_type):
    old_type = str(old_type).lower()
    new_type = str(new_type).lower()

    safe_casts = [
        ("int", "float"),
        ("int", "string"),
        ("float", "string"),
        ("date", "string"),
    ]

    if old_type == new_type:
        return "safe"

    if (old_type, new_type) in safe_casts:
        return "safe"

    if (new_type, old_type) in safe_casts:
        return "warning"

    return "critical"


def main():
    try:
        download_all_diffs(SCHEMA_DIR)
    except Exception:
        sys.exit(1)

    try:
        if len(sys.argv) > 1:
            latest_diff_csv = sys.argv[1]

            if not os.path.isabs(latest_diff_csv):
                latest_diff_csv = os.path.join(SCHEMA_DIR, latest_diff_csv)

            logging.info(f"Diff file from args: {latest_diff_csv}")
        else:
            latest_diff_csv = find_latest_csv(DIFF_PREFIX, SCHEMA_DIR)
            logging.info(f"Latest diff file found: {latest_diff_csv}")

    except Exception:
        sys.exit(1)

    try:
        with open(latest_diff_csv, encoding='utf-8-sig') as f:
            reader = csv.DictReader(f)

            if reader.fieldnames is None or 'Type' not in reader.fieldnames:
                logging.error(
                    f"The file {latest_diff_csv} does not have a 'Type' column! "
                    f"Found columns: {reader.fieldnames}"
                )
                sys.exit(1)

            diff_filename = os.path.basename(latest_diff_csv)

            if diff_filename.startswith(DIFF_PREFIX):
                timestamp = diff_filename[len(DIFF_PREFIX):].replace('.csv', '')
            else:
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

            os.makedirs(SCHEMA_DIR, exist_ok=True)

            validation_csv = os.path.join(
                SCHEMA_DIR,
                f"{VALIDATION_PREFIX}{timestamp}.csv"
            )

            validation_report = []

            excluded_columns = {'LoadDate', 'LoadBatchID', 'InsertedAt', 'UpdatedAt'}

            for row in reader:
                column_name = row["Key"].split('.')[-1]

                if column_name in excluded_columns:
                    continue

                check = ""

                if row["Type"] == "REMOVED":
                    check = "CRITICAL: Column/table deletion. Breaking change."

                elif row["Type"] == "CHANGED":
                    compat = is_type_compatible(
                        row.get("Old_DATA_TYPE", ""),
                        row.get("New_DATA_TYPE", "")
                    )

                    if compat == "safe":
                        check = "OK: Compatible type change."
                    elif compat == "warning":
                        check = "WARNING: Potential type incompatibility."
                    else:
                        check = "CRITICAL: Type incompatibility. Queries or data may break."

                    constraint_msg = check_constraints(row, row)
                    nullable_default_msg = check_nullable_default(row, row)

                    check = " ".join([
                        check,
                        constraint_msg,
                        nullable_default_msg
                    ]).strip()

                elif row["Type"] == "ADDED":
                    nullable_default_msg = check_nullable_default(
                        {'NULLABLE': 'YES', 'DEFAULT': ''},
                        row
                    )
                    check = f"OK: Column added. {nullable_default_msg}".strip()

                validation_report.append({**row, "Validation": check})

            if not validation_report:
                logging.info("No changes detected for validation.")
                sys.exit(0)

    except Exception as e:
        logging.critical(f"Failed to process diff file '{latest_diff_csv}': {e}")
        sys.exit(1)

    try:
        with open(validation_csv, "w", encoding="utf-8-sig", newline='') as f:
            writer = csv.DictWriter(f, fieldnames=list(validation_report[0].keys()))
            writer.writeheader()
            writer.writerows(validation_report)

        logging.info(f"Validation report created: {validation_csv}")

    except Exception as e:
        logging.critical(f"Failed to write validation report '{validation_csv}': {e}")
        sys.exit(1)

    try:
        upload_file_to_storage(
            local_path=validation_csv,
            blob_name=f"schemas/validation/{os.path.basename(validation_csv)}"
        )

    except Exception as e:
        logging.critical(f"Failed to upload validation report '{validation_csv}': {e}")
        sys.exit(1)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logging.critical(f"Fatal error in main: {e}")
        sys.exit(1)