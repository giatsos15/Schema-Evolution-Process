import os
import json
import gc
import pandas as pd
from datetime import datetime
from pathlib import Path
from sqlalchemy import create_engine, text
import hashlib
import gc


def compute_row_hash(row, columns):
    """Compute MD5 hash for a row based on specified columns."""
    # Create a string representation of the row values
    row_values = []
    for col in columns:
        value = row[col] if pd.notnull(row[col]) else ''
        row_values.append(str(value))
    
    # Join all values and compute hash
    row_str = '|'.join(row_values)
    return hashlib.md5(row_str.encode('utf-8')).hexdigest()


def get_table_columns_from_db(table_name: str, engine) -> list:
    query = f"""
        SELECT COLUMN_NAME
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = 'raw' AND TABLE_NAME = '{table_name.upper()}'
        ORDER BY ORDINAL_POSITION
    """
    df = pd.read_sql(query, engine)
    return df['COLUMN_NAME'].tolist()


def get_primary_key_columns(table_name: str, engine) -> list:
    query = f"""
        SELECT c.COLUMN_NAME
        FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc
        INNER JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ccu ON tc.CONSTRAINT_NAME = ccu.CONSTRAINT_NAME
        INNER JOIN INFORMATION_SCHEMA.COLUMNS c ON c.TABLE_NAME = tc.TABLE_NAME AND c.COLUMN_NAME = ccu.COLUMN_NAME
        WHERE tc.TABLE_SCHEMA = 'raw' 
          AND tc.TABLE_NAME = '{table_name.upper()}'
          AND tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
        ORDER BY c.ORDINAL_POSITION
    """
    df = pd.read_sql(query, engine)
    return df['COLUMN_NAME'].tolist()


def detect_encoding_separator(file_path, encodings_to_try=None, seps_to_try=None, verbose=True):
    if encodings_to_try is None:
        encodings_to_try = ["utf-8-sig", "utf-8", "cp1253", "iso-8859-7", "cp1252", "latin1"]
    if seps_to_try is None:
        seps_to_try = [";", ","] 

    for enc in encodings_to_try:
        for sep in seps_to_try:
            try:
                pd.read_csv(file_path, encoding=enc, sep=sep, engine="python", nrows=5)
                if verbose:
                    print(f"Detected encoding='{enc}', separator='{sep}'")
                return enc, sep
            except Exception as e:
                if verbose:
                    print(f"Failed to read with encoding='{enc}', sep='{sep}': {e}")
    return None, None


def process_file(
        file_path: str,
        table_name: str,
        allowed_cols: list,
        engine,
        chunksize: int = 100_000,
        cleaned_path: str = None,
        add_timestamp: bool = False,
        timestamp_column: str = "updated_at",
        pk_columns: list = None,
        verbose: bool = True
):
    # Ανίχνευση encoding και separator
    detected_encoding, detected_sep = detect_encoding_separator(file_path, verbose=verbose)
    if detected_encoding is None or detected_sep is None:
        if verbose:
            print(f"Could not detect encoding/separator for file '{file_path}'. Skipping.")
        return None, 0  # σημαίνει αποτυχία φόρτωσης ή μηδεν γραμμές

    if verbose:
        print(f"Using encoding='{detected_encoding}', separator='{detected_sep}' for file '{file_path}'")

    # Φόρτωση ήδη υπάρχοντων primary keys από τη βάση ή δημιουργία hash table
    existing_pks_set = set()
    use_hash_deduplication = False
    
    if pk_columns:
        try:
            with engine.connect() as conn:
                cols_select = ", ".join(f"[{col}]" for col in pk_columns)
                query = f"SELECT {cols_select} FROM [raw].[{table_name}]"
                df_pks = pd.read_sql(query, con=conn)
                df_pks['pk_tuple'] = df_pks.apply(lambda row: tuple(row[col] if pd.notnull(row[col]) else "" for col in pk_columns), axis=1)
                existing_pks_set = set(df_pks['pk_tuple'])
                if verbose:
                    print(f"Loaded {len(existing_pks_set)} existing PK tuples for 'raw.{table_name}'.")
        except Exception as e:
            if verbose:
                print(f"Failed to load PKs from DB for 'raw.{table_name}': {e}")
    else:
        # No primary key, use hash-based deduplication
        use_hash_deduplication = True
        if verbose:
            print(f"No primary key defined for table '{table_name}'. Using hash-based deduplication.")
        
        # Check if hash table exists, create if not
        try:
            with engine.connect() as conn:
                # Check if hash table exists
                hash_table_name = f"{table_name}_hashes"
                check_table_query = f"""
                    SELECT COUNT(*) 
                    FROM INFORMATION_SCHEMA.TABLES 
                    WHERE TABLE_SCHEMA = 'raw' AND TABLE_NAME = '{hash_table_name}'
                """
                table_exists = conn.execute(text(check_table_query)).scalar()
                
                if not table_exists:
                    # Create hash table
                    create_table_query = f"""
                        CREATE TABLE [raw].[{hash_table_name}] (
                            id INT IDENTITY(1,1) PRIMARY KEY,
                            row_hash VARCHAR(32) NOT NULL,
                            created_at DATETIME DEFAULT GETDATE()
                        )
                    """
                    conn.execute(text(create_table_query))
                    conn.commit()
                    if verbose:
                        print(f"Created hash table 'raw.{hash_table_name}'")
                
                # Load existing hashes
                query = f"SELECT row_hash FROM [raw].[{hash_table_name}]"
                df_hashes = pd.read_sql(query, con=conn)
                existing_pks_set = set(df_hashes['row_hash'].tolist())
                if verbose:
                    print(f"Loaded {len(existing_pks_set)} existing hashes for 'raw.{table_name}'.")
        except Exception as e:
            if verbose:
                print(f"Failed to setup hash-based deduplication for 'raw.{table_name}': {e}")
            return None, 0

    total_rows_in_file = 0
    total_rows_inserted = 0
    first_chunk = True

    if cleaned_path is not None:
        os.makedirs(os.path.dirname(cleaned_path) or ".", exist_ok=True)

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
                    print(f"Empty chunk in '{file_path}', skipping.")
                continue

            total_rows_in_file += len(chunk)

            # Κρατάμε μόνο τις επιτρεπτές στήλες που υπάρχουν
            common_cols = [col for col in allowed_cols if col in chunk.columns]
            if not common_cols:
                if verbose:
                    print(f"No allowed columns found in chunk for '{table_name}'. Skipping chunk.")
                continue

            chunk = chunk[common_cols]

            # Φιλτράρισμα για νέες γραμμές
            if pk_columns:
                # Use primary key for deduplication
                missing_keys = [k for k in pk_columns if k not in chunk.columns]
                if missing_keys:
                    if verbose:
                        print(f"Chunk missing PK columns {missing_keys} for '{table_name}'. Skipping chunk.")
                    continue

                chunk['pk_tuple'] = chunk.apply(lambda row: tuple(row[col] if pd.notnull(row[col]) else "" for col in pk_columns), axis=1)
                chunk = chunk[~chunk['pk_tuple'].isin(existing_pks_set)]
                if chunk.empty:
                    if verbose:
                        print(f"No new rows to append in current chunk for '{table_name}'.")
                    continue

                existing_pks_set.update(chunk['pk_tuple'])
                chunk.drop(columns=['pk_tuple'], inplace=True)
            else:
                # Use hash-based deduplication
                chunk['row_hash'] = chunk.apply(lambda row: compute_row_hash(row, common_cols), axis=1)
                chunk = chunk[~chunk['row_hash'].isin(existing_pks_set)]
                if chunk.empty:
                    if verbose:
                        print(f"No new rows to append in current chunk for '{table_name}'.")
                    continue
                
                # Store new hashes for future deduplication
                new_hashes = chunk[['row_hash']].copy()
                new_hashes.to_sql(
                    name=f"{table_name}_hashes",
                    con=engine,
                    schema="raw",
                    if_exists="append",
                    index=False
                )
                
                existing_pks_set.update(new_hashes['row_hash'].tolist())
                chunk.drop(columns=['row_hash'], inplace=True)

            # Προσθήκη timestamp αν ζητείται και λείπει
            if add_timestamp and timestamp_column not in chunk.columns:
                chunk[timestamp_column] = datetime.now()

            # Εισαγωγή chunk στη βάση (στο schema raw)
            chunk.to_sql(
                name=table_name,
                con=engine,
                schema="raw",
                if_exists="append",
                index=False
            )
            total_rows_inserted += len(chunk)

            if verbose:
                print(f"Appended {len(chunk)} rows to 'raw.{table_name}'.")

            # Προαιρετική αποθήκευση csv
            if cleaned_path:
                mode = 'w' if first_chunk else 'a'
                header = first_chunk
                chunk.to_csv(cleaned_path, encoding='utf-8', index=False, mode=mode, header=header)
                first_chunk = False

            del chunk
            gc.collect()
    except Exception as e:
        if verbose:
            print(f"Exception during processing file '{file_path}': {e}")
        return None, 0

    return total_rows_in_file, total_rows_inserted


def main():
    # Ρυθμίσεις περιβάλλοντος και σύνδεσης
    db_server = os.environ["DB_SERVER"]
    db_database = os.environ["DB_DATABASE"]
    db_driver = os.environ["DB_DRIVER"]
    db_user = os.environ["DB_USER"]
    db_password = os.environ["DB_PASSWORD"]

    conn_str = (
        f"mssql+pyodbc://"
        f"{db_user}:{db_password}"
        f"@{db_server}/{db_database}?"
        f"driver={db_driver}&charset=utf8"
    )
    engine = create_engine(conn_str)

    data_folder = "./schema_evolution_raw/data"

    # Φόρτωσε το νέο schema από json (όπως το έχεις ήδη)
    with open("./tmp_schema/new_schema.json", "r", encoding="utf-8") as f:
        schema_json = json.load(f)

    # Δημιουργία λεξικού πίνακα -> επιτρεπτό columns
    schema_dict = {}
    for item in schema_json:
        table = item["TABLE_NAME"]
        column = item["COLUMN_NAME"]
        schema_dict.setdefault(table, []).append(column)

    results = []

    # Για κάθε αρχείο στον φάκελο
    for file_name in os.listdir(data_folder):
        name, ext = os.path.splitext(file_name)
        ext = ext.lower()
        if ext not in [".csv", ".xls", ".xlsx"]:
            continue

        table_name = name.upper()
        file_path = os.path.join(data_folder, file_name)

        if table_name not in schema_dict:
            print(f"Skipping {file_name}: no schema info.")
            continue

        # Διαβάζουμε τις στήλες του πίνακα
        allowed_columns = schema_dict[table_name]

        # Βρες primary key στήλες από DB
        pk_columns = get_primary_key_columns(table_name, engine)
        if not pk_columns:
            print(f"No primary key defined for table '{table_name}'. Append filtering OFF.")
            pk_columns = None
        else:
            print(f"Primary key columns for '{table_name}': {pk_columns}")

        # Διαδικασία load & append
        rows_in_file, rows_inserted = process_file(
            file_path=file_path,
            table_name=table_name,
            allowed_cols=allowed_columns,
            engine=engine,
            pk_columns=pk_columns,
            add_timestamp=False,
            verbose=True
        )

        if rows_in_file is None:
            print(f"Failed to process file {file_name}.")
            continue

        # Τώρα πάρε τον αριθμό γραμμών που έχει ο πίνακας μετά (count)
        try:
            with engine.connect() as conn:
                rows_in_db = conn.execute(text(f"SELECT COUNT(*) FROM [raw].[{table_name}]")).scalar()
        except Exception as e:
            print(f"Failed to get row count for '{table_name}': {e}")
            rows_in_db = None

        match = (rows_in_file == rows_in_db) if (rows_in_db is not None and rows_in_file is not None) else False

        results.append({
            "table": table_name,
            "file": file_name,
            "rows_in_file": rows_in_file,
            "rows_inserted": rows_inserted,
            "rows_in_db": rows_in_db,
            "match": match
        })

        print(f"Finished table '{table_name}': rows in file={rows_in_file}, inserted={rows_inserted}, rows in DB={rows_in_db}, match={match}")

    # Αποθήκευση report
    df_results = pd.DataFrame(results)
    df_results.to_csv("validation_report.csv", encoding="utf-8", index=False)
    print("\nValidation report saved to 'validation_report.csv'")


if __name__ == "__main__":
    main()
