import os
import json
import re
import logging
import sys

logging.basicConfig(level=logging.INFO)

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


def mermaid_to_json(content):
    try:
        entity_pattern = re.compile(r'(\w+)\s*{([^}]*)}', re.DOTALL)
        entities = entity_pattern.findall(content)

        if not entities:
            logging.warning("No entities found in mermaid content.")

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
                else:
                    raise ValueError(f"Malformed line in entity '{entity_name}': '{field}'")

        return json_list

    except Exception as e:
        logging.error(f"Error while parsing mermaid content: {e}")
        raise


def main():
    os.makedirs(TMP_DIR, exist_ok=True)

    json_path = os.path.join(TMP_DIR, "new_schema.json")

    try:
        if not os.path.exists(SCHEMA_FILE_PATH):
            logging.error(f"Schema file not found: {SCHEMA_FILE_PATH}")
            raise FileNotFoundError(f"Schema file not found: {SCHEMA_FILE_PATH}")

        with open(SCHEMA_FILE_PATH, "r", encoding="utf-8") as f:
            content = f.read()

        logging.info(f"Successfully read the schema file: {SCHEMA_FILE_PATH}")

    except Exception as e:
        logging.critical(f"Error reading schema file: {e}")
        raise

    try:
        json_schema = mermaid_to_json(content)

        if not json_schema:
            logging.warning("Parsed schema is empty! No entities were found.")
            raise ValueError("Parsed schema is empty!")

    except Exception as e:
        logging.critical(f"Parsing failed: {e}")
        raise

    try:
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(json_schema, f, indent=4, ensure_ascii=False)

        logging.info(f"The new schema was successfully written to: {json_path}")

    except Exception as e:
        logging.critical(f"Failed to write JSON schema to file: {e}")
        raise


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logging.critical(f"Fatal error: {e}")
        sys.exit(1)