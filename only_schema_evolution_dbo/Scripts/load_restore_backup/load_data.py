import os
import gc
import pandas as pd
from datetime import datetime
from pathlib import Path
from sqlalchemy import create_engine
from urllib.parse import quote_plus

schema = os.environ.get('schema')

def get_table_columns_from_db(table_name: str, engine) -> list:
    query = f"""
        SELECT COLUMN_NAME
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = '{schema}'
          AND TABLE_NAME = '{table_name.upper()}'
        ORDER BY ORDINAL_POSITION
    """
    df = pd.read_sql(query, engine)
    return df['COLUMN_NAME'].tolist()


def detect_encoding_separator(file_path, encodings_to_try, seps_to_try, verbose=True):
    for enc in encodings_to_try:
        for sep in seps_to_try:
            try:
                pd.read_csv(file_path, encoding=enc, sep=sep, engine="python", nrows=1)
                if verbose:
                    print(f"Detected encoding='{enc}', separator='{sep}'")
                return enc, sep
            except Exception as e:
                if verbose:
                    print(f"Failed to read with encoding='{enc}', sep='{sep}': {e}")
    return None, None


def process_csv_file(
        file_path: str,
        table_name: str,
        expected_cols: list,
        engine,
        chunksize: int = 100000,
        cleaned_path: str = None,
        add_timestamp: bool = False,
        timestamp_column: str = "updated_at",
        encodings_to_try: list = None,
        seps_to_try: list = None,
        verbose: bool = True
):
    # Defaults
    if encodings_to_try is None:
        encodings_to_try = ["utf-8-sig", "utf-8", "cp1253", "iso-8859-7", "cp1252", "latin1"]
    if seps_to_try is None:
        seps_to_try = ["°", ";", ","]

    if cleaned_path is not None:
        os.makedirs(os.path.dirname(cleaned_path) or ".", exist_ok=True)

    # Detect encoding and separator
    detected_encoding, detected_sep = detect_encoding_separator(file_path, encodings_to_try, seps_to_try, verbose)
    if detected_encoding is None or detected_sep is None:
        if verbose:
            print(f"Could not detect encoding/separator for file '{file_path}'. Skipping.")
        return False

    if verbose:
        print(f"Using encoding='{detected_encoding}', separator='{detected_sep}' for file '{file_path}'")

    loaded_rows = 0
    first_chunk = True
    success = True

    try:
        for chunk in pd.read_csv(
                file_path,
                encoding=detected_encoding,
                sep=detected_sep,
                engine="python",
                dtype=str,
                chunksize=chunksize
        ):
            if chunk.empty:
                if verbose:
                    print(f"Empty chunk in '{file_path}', skipping chunk.")
                continue

            loaded_rows += len(chunk)

            if verbose:
                print(f"Loaded chunk shape: {chunk.shape}")
                print(f"Columns in chunk: {list(chunk.columns)}")
                print(f"Preview:\n{chunk.head(3)}")

            # Keep only expected columns
            common_cols = [col for col in expected_cols if col in chunk.columns]
            if not common_cols:
                if verbose:
                    print(f"No matching columns found in chunk for table '{table_name}'. Skipping.")
                success = False
                break

            chunk = chunk[common_cols]

            if add_timestamp and timestamp_column not in chunk.columns:
                chunk[timestamp_column] = datetime.now()

            # Load chunk into the schema table
            chunk.to_sql(
                name=table_name,
                con=engine,
                schema=f"{schema}",
                if_exists="append",
                index=False
            )

            # Optionally save cleaned csv
            if cleaned_path:
                mode = 'w' if first_chunk else 'a'
                header = first_chunk
                chunk.to_csv(
                    cleaned_path,
                    encoding="utf-8",
                    index=False,
                    mode=mode,
                    header=header
                )

            first_chunk = False
            del chunk
            gc.collect()

        if loaded_rows == 0:
            if verbose:
                print(f"No data loaded from '{file_path}'. Possibly bad encoding or wrong separator.")
            return False

    except Exception as e:
        if verbose:
            print(f"Exception during processing file '{file_path}': {e}")
        return False

    if success and verbose:
        print(f"Completed loading '{file_path}' into table '{schema}.{table_name}'")

    return success


def load_all_files(load_order_path: str, base_data_path: str, connection_string: str, verbose: bool = True):
    engine = create_engine(connection_string)

    with open(load_order_path, "r") as f:
        lines = [line.strip() for line in f if line.strip() and not line.startswith("#")]

    for filename in lines:
        table_name = Path(filename).stem.upper()
        expected_cols = get_table_columns_from_db(table_name, engine)
        if not expected_cols:
            if verbose:
                print(f"Columns not found for table '{table_name}'. Skipping file '{filename}'.")
            continue

        file_path = os.path.join(base_data_path, filename)
        cleaned_path = os.path.join("cleaned", f"{table_name}_cleaned.csv")

        if verbose:
            print(f"\n--- Loading file '{filename}' into table '{schema}.{table_name}' ---")

        success = process_csv_file(
            file_path=file_path,
            table_name=table_name,
            expected_cols=expected_cols,
            engine=engine,
            cleaned_path=cleaned_path,
            verbose=verbose
        )

        if success:
            print(f"Finished loading '{filename}'")
        else:
            print(f"Failed loading '{filename}'")


if __name__ == "__main__":
    # Read environment variables
    DB_SERVER = os.environ["DB_SERVER"]
    DB_DATABASE = os.environ["DB_DATABASE"]
    DB_DRIVER = os.environ.get("DB_DRIVER", "ODBC Driver 17 for SQL Server")
    DB_USER = os.environ["DB_USER"]
    DB_PASSWORD = os.environ["DB_PASSWORD"]

    # Build ODBC connection string
    conn_str = (
        f"DRIVER={{{DB_DRIVER}}};"
        f"SERVER={DB_SERVER};"
        f"DATABASE={DB_DATABASE};"
        f"UID={DB_USER};"
        f"PWD={DB_PASSWORD};"
        f"TrustServerCertificate=yes;"
    )

    # Build SQLAlchemy connection string
    CONNECTION_STRING = f"mssql+pyodbc:///?odbc_connect={quote_plus(conn_str)}"

    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    BASE_DATA_PATH = os.path.normpath(os.path.join(BASE_DIR, "..", "..", "data"))
    LOAD_ORDER_FILE = os.path.join(BASE_DATA_PATH, "raw_load_order.txt")
    VERBOSE = True

    load_all_files(
        load_order_path=LOAD_ORDER_FILE,
        base_data_path=BASE_DATA_PATH,
        connection_string=CONNECTION_STRING,
        verbose=VERBOSE
    )
 