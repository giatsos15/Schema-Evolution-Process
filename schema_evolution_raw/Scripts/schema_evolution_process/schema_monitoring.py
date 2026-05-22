import os
import sys
import logging
import pandas as pd
from azure.storage.blob import BlobServiceClient

BASE_DIR = os.environ.get("BUILD_SOURCESDIRECTORY", os.getcwd())

SCHEMA_DIR = os.environ.get(
    "LOCAL_SCHEMA_DIR",
    os.path.join(BASE_DIR, "schemas")
)

SUMMARY_FILE = os.path.join(SCHEMA_DIR, 'Schema_Evolution_Stats.csv')

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

try:
    azure_connection_string = os.environ['AZURE_CONNECTION_STRING']
    container = os.environ['CONTAINER_NAME']
except KeyError as e:
    logging.critical(f"Missing environment variable: {e}")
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

                    logging.info(f"Downloaded {blob.name} to {local_path}")

    except Exception as e:
        logging.critical(f"Failed to download differences files: {e}")
        raise


def upload_file_to_storage(local_path, blob_name):
    try:
        with open(local_path, "rb") as data:
            container_client.upload_blob(name=blob_name, data=data, overwrite=True)

        logging.info(f"Uploaded {local_path} as blob: {blob_name}")

    except Exception as e:
        logging.critical(f"Failed to upload file {local_path}: {e}")
        raise


def main():
    try:
        download_all_diffs(SCHEMA_DIR)
    except Exception:
        logging.critical("Download failed. Exiting.")
        sys.exit(1)

    try:
        diff_files = [
            f for f in os.listdir(SCHEMA_DIR)
            if f.startswith('Differences_') and f.endswith('.csv')
        ]

        if not diff_files:
            logging.warning("Differences_*.csv does not exist for monitoring.")
            sys.exit(0)

        summary = []

        for diff_file in sorted(diff_files):
            path = os.path.join(SCHEMA_DIR, diff_file)

            try:
                df = pd.read_csv(path)
            except Exception as e:
                logging.error(f"Problem reading {diff_file}: {e}")
                continue

            if df.empty:
                logging.info(f"{diff_file} it is empty or missing.")
                continue

            if 'Type' not in df.columns:
                logging.error(f"{diff_file} column 'Type', is missing.")
                continue

            stats = {
                'Migration': diff_file,
                'Added': (df['Type'] == 'ADDED').sum(),
                'Removed': (df['Type'] == 'REMOVED').sum(),
                'Changed': (df['Type'] == 'CHANGED').sum(),
                'Total': len(df)
            }

            summary.append(stats)

        if not summary:
            logging.warning("No valid Differences_*.csv files found for aggregation.")
            sys.exit(0)

        summary_df = pd.DataFrame(summary)
        summary_df = summary_df.sort_values(by='Migration')

        os.makedirs(SCHEMA_DIR, exist_ok=True)

        summary_df.to_csv(SUMMARY_FILE, index=False, encoding='utf-8-sig')

        logging.info(f"Schema evolution stats saved to {SUMMARY_FILE}")

        try:
            upload_file_to_storage(
                local_path=SUMMARY_FILE,
                blob_name=f"schemas/stats/{os.path.basename(SUMMARY_FILE)}"
            )

        except Exception:
            logging.critical("Failed uploading summary file. Exiting.")
            sys.exit(1)

    except Exception as e:
        logging.critical(f"Unexpected error in main processing: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()