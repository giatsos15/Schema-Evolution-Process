import logging
import json
import pandas as pd
import os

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

DEFAULT_TMP_DIR = get_config_value(
    "TMP_SCHEMA_DIR",
    os.path.join(BASE_DIR, "tmp_schema")
)


def load_schema_json_to_df(json_path):
    if not os.path.exists(json_path):
        logging.error(f"JSON file not found: {json_path}")
        raise FileNotFoundError(f"Json file {json_path} not found.")

    if os.stat(json_path).st_size == 0:
        logging.warning(f"JSON file is empty: {json_path}, returning empty DataFrame.")
        return pd.DataFrame(columns=["TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "CONSTRAINT"])

    with open(json_path, "r", encoding="utf-8") as f:
        try:
            obj = json.load(f)
        except json.JSONDecodeError as e:
            logging.error(f"Failed to parse JSON file {json_path}: {e}")
            return pd.DataFrame(columns=["TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "CONSTRAINT"])

    if not isinstance(obj, list) or not obj:
        logging.warning(f"JSON content in {json_path} is not a non-empty list, returning empty DataFrame.")
        return pd.DataFrame(columns=["TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "CONSTRAINT"])

    df = pd.DataFrame(obj)
    df.columns = [col.strip().upper() for col in df.columns]

    if 'CONSTRAINT' not in df.columns:
        df['CONSTRAINT'] = ''

    df['CONSTRAINT'] = df['CONSTRAINT'].fillna('').astype(str)

    logging.info(f"Loaded schema DataFrame from {json_path} with {len(df)} rows.")

    return df


def get_initial_schema_df(tmp_dir=DEFAULT_TMP_DIR):
    json_path = os.path.join(tmp_dir, "initial_schema.json")
    return load_schema_json_to_df(json_path)


def get_new_schema_df(tmp_dir=DEFAULT_TMP_DIR):
    json_path = os.path.join(tmp_dir, "new_schema.json")
    return load_schema_json_to_df(json_path)


def get_diff_schema_df(tmp_dir=DEFAULT_TMP_DIR):
    json_path = os.path.join(tmp_dir, "diff_schema.json")
    return load_schema_json_to_df(json_path)