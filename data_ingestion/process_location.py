# process_location.py
import pandas as pd
import os
import logging
from datetime import datetime
import time
import io
from sqlalchemy import text
from io import BytesIO

from utils import *

# Constants
BLOB_PREFIX = 'location'
TABLE_NAME = 'ct_location'
container_name = "location"

def encode_decode_from_text_id(df, source_col='id', pad=4):
    # Preserve original text id (normalized to pad length for comparison)
    df['id_original'] = df[source_col].fillna('').astype(str).str.strip().apply(lambda s: pad4(s) if pad == 4 else s)
    # Encode from original text id
    df['encoded_id'] = df['id_original'].apply(encode_id_hybrid)
    # Validate round-trip and pad decoded to desired length
    df['decoded_id_text'] = df.apply(lambda row: decode_id_hybrid(row['encoded_id'], row['id_original']), axis=1)
    df['decoded_id_text'] = df['decoded_id_text'].fillna('').astype(str).str.strip().apply(
        lambda s: pad4(s) if pad == 4 and s not in ('', '00') else s
    )
    # Match check
    df['match'] = df['id_original'] == df['decoded_id_text']
    # Set numeric BIGINT id
    df['id'] = pd.to_numeric(df['encoded_id'], errors='coerce').astype('Int64')
    return df

def _norm_pid(x):
    if pd.isna(x):
        return ''
    s = str(x).strip()
    try:
        if '.' in s and float(s).is_integer():
            s = str(int(float(s)))
    except Exception:
        pass
    return pad4(s)

def process_location():
    logging.info("Starting CT_LOCATION processing...")
    
    # Use Location_ID directly as the textual identifier (no 'code' column)
    location_mapping = {
        'Location_ID': 'id',
        'Location_Name1': 'name'
    }

    # Main processing logic
    start_time = time.time()
    
    engine = get_db_engine()
    blob_service_client = get_blob_service_client()
    
    with engine.connect() as conn:
        current_user = conn.execute(text("SELECT current_user")).scalar()
    logging.info(f"Current user: {current_user}")

    container_client = blob_service_client.get_container_client(container_name)

    # List blobs with the prefix
    blob_list = [
        blob for blob in container_client.list_blobs(name_starts_with=BLOB_PREFIX)
        if blob.name.endswith(".parquet") and blob.name.startswith("location") and not blob.name.startswith("product_location")
    ]

    if not blob_list:
        logging.error(f"No parquet files found in container '{container_name}' with prefix '{BLOB_PREFIX}'.")
        raise FileNotFoundError(f"No parquet files found in container '{container_name}' with prefix '{BLOB_PREFIX}'.")

    # Find the latest blob by last modified date
    latest_blob = max(blob_list, key=lambda b: b.last_modified)
    logging.info(f"Using parquet blob: {latest_blob.name}")

    # Download and read the Parquet file
    blob_client = container_client.get_blob_client(latest_blob.name)
    stream = BytesIO(blob_client.download_blob().readall())

    # Read and prepare main location data
    df = pd.read_parquet(stream, columns=list(location_mapping.keys()))
    df = df.rename(columns=location_mapping)
    df = df.reset_index(drop=True)

    # Normalize textual Location_ID for form joins (pad to 4 where digits)
    df['id_text'] = df['id'].fillna('').astype(str).str.strip().apply(pad4)

    # Initialize columns before form merges
    df['latitude'] = None
    df['longitude'] = None
    df['responsible_person_for_general_region'] = None

    # Load and process Form_Plant_Geolocation
    form_geolocation_path = os.path.join(FORMS_FOLDER, 'Form_Plant_Geolocation.parquet')
    if os.path.exists(form_geolocation_path):
        try:
            form_geolocation_df = pd.read_parquet(form_geolocation_path)
            logging.info(f"Form_Plant_Geolocation loaded: {form_geolocation_df.shape[0]} rows")

            text_columns = ['Plant ID', 'Warehouse Name', 'Supportive Data', 'General Region', 'Search value',
                            'Address', 'Number', 'Postal Code (With space)', 'Plant Name', 'City', 'Region',
                            'Plant Category (HEDNO)', 'General Region (HEDNO)', 'Postal Code', 'Address (HEDNO)',
                            'Number (HEDNO)', 'Min_Region Correct']
            for col in text_columns:
                if col in form_geolocation_df.columns:
                    form_geolocation_df[col] = form_geolocation_df[col].apply(clean_text_for_postgres)
                    form_geolocation_df[col] = form_geolocation_df[col].astype(str).str.strip()

            # Normalize Plant ID to 4-digit where applicable
            if 'Plant ID' in form_geolocation_df.columns:
                form_geolocation_df['Plant ID'] = form_geolocation_df['Plant ID'].apply(pad4)

            geo_map = {}
            for _, row in form_geolocation_df.iterrows():
                pid = str(row['Plant ID']).strip() if 'Plant ID' in row and pd.notna(row['Plant ID']) else None
                if pid:
                    geo_map[pid] = {
                        'latitude': row['Latitude'] if 'Latitude' in row and pd.notna(row['Latitude']) else None,
                        'longitude': row['Longitude'] if 'Longitude' in row and pd.notna(row['Longitude']) else None
                    }

            if geo_map:
                mask_series = df['id_text']  # normalized textual id
                for pid, geo in geo_map.items():
                    df.loc[mask_series == pid, 'latitude'] = geo['latitude']
                    df.loc[mask_series == pid, 'longitude'] = geo['longitude']

            plants_with_geo = (df['latitude'].notna() & df['longitude'].notna()).sum()
            logging.info(f"Geolocation data mapped: {plants_with_geo} locations have geolocation data")

        except Exception as e:
            logging.error(f"Failed to load Form_Plant_Geolocation: {e}")
    else:
        logging.warning("Form_Plant_Geolocation not found")

    # Load and process Form_Plant_Responsibles
    form_responsibles_path = os.path.join(FORMS_FOLDER, 'Form_Plant_Responsibles.parquet')
    if os.path.exists(form_responsibles_path):
        try:
            form_responsibles_df = pd.read_parquet(form_responsibles_path)
            form_responsibles_df.drop_duplicates(subset=['Plant_ID'], keep='first', inplace=True)
            logging.info(f"Form_Plant_Responsibles loaded: {form_responsibles_df.shape[0]} rows")

            # Normalize Plant_ID to clean 4-char string where digits
            if 'Plant_ID' in form_responsibles_df.columns:
                form_responsibles_df['Plant_ID'] = form_responsibles_df['Plant_ID'].apply(_norm_pid)

            text_columns = ['ERMIS_Region_ID', 'ERMIS_Region_Name', 'Responsible_Person_for_Region', 'Responsible_Person_for_General_Region']
            for col in text_columns:
                if col in form_responsibles_df.columns:
                    form_responsibles_df[col] = form_responsibles_df[col].apply(clean_text_for_postgres)
                    form_responsibles_df[col] = form_responsibles_df[col].astype(str).str.strip()

            resp_map = {}
            for _, row in form_responsibles_df.iterrows():
                pid = str(row['Plant_ID']).strip() if 'Plant_ID' in row and pd.notna(row['Plant_ID']) else None
                if pid:
                    resp_map[pid] = row.get('Responsible_Person_for_General_Region', None)

            if resp_map:
                mask_series = df['id_text']  # normalized textual id
                for pid, person in resp_map.items():
                    df.loc[mask_series == pid, 'responsible_person_for_general_region'] = person

            plants_with_responsible = df['responsible_person_for_general_region'].notna().sum()
            logging.info(f"Responsible persons mapped: {plants_with_responsible} locations have responsible persons")

        except Exception as e:
            logging.error(f"Failed to load Form_Plant_Responsibles: {e}")
            import traceback
            traceback.print_exc()
    else:
        logging.warning("Form_Plant_Responsibles not found")

    # Apply hybrid encoding to the normalized textual id -> numeric BIGINT id, with 4-char padding in decode
    logging.info("Encoding location IDs from textual Location_ID using hybrid encoder with 4-char padding...")
    df = encode_decode_from_text_id(df, source_col='id_text', pad=4)
    print("Location ID encoding validation (first 10 rows):")
    print(df[['id_original', 'encoded_id', 'decoded_id_text', 'match']].head(10))

    # Continue with location data processing
    desired_columns = ['name', 'latitude', 'longitude', 'responsible_person_for_general_region']
    now = datetime.now()
    df['created_on'] = now
    df['modified_on'] = now
    df['modified_by'] = current_user

    # Clean text columns in main data (do NOT clean numeric id)
    text_columns = ['name', 'responsible_person_for_general_region']
    for col in text_columns:
        if col in df.columns:
            df[col] = df[col].apply(clean_text_for_postgres)
            df[col] = df[col].astype(str).str.strip()
            df[col] = df[col].replace('', '')

    # Ensure numeric types for coordinates, and send None (NULL) where missing
    df['latitude'] = pd.to_numeric(df['latitude'], errors='coerce')
    df.loc[df['latitude'].isna(), 'latitude'] = None
    df['longitude'] = pd.to_numeric(df['longitude'], errors='coerce')
    df.loc[df['longitude'].isna(), 'longitude'] = None

    # Fetch existing rows (no 'code' usage)
    with engine.connect() as conn:
        existing_df = fetch_df(conn, f"""
            SELECT id, name, latitude, longitude, responsible_person_for_general_region, created_on, created_by
            FROM {SCHEMA}.{TABLE_NAME}
        """)
    existing_df['id'] = pd.to_numeric(existing_df['id'], errors='coerce').astype('Int64')
    if 'name' in existing_df.columns:
        existing_df['name'] = existing_df['name'].astype(str).str.strip()

    # Split new vs existing
    new_rows = df[~df['id'].isin(existing_df['id'])].copy()
    new_rows['created_by'] = current_user

    required_columns = ['id', 'name', 'latitude', 'longitude',
                        'responsible_person_for_general_region', 'created_on',
                        'modified_on', 'created_by', 'modified_by']
    for col in required_columns:
        if col not in new_rows.columns:
            if col in ['created_by', 'modified_by']:
                new_rows[col] = current_user
            else:
                new_rows[col] = None

    # Build updated rows (only if any desired column changed)
    updated_rows = []
    if not existing_df.empty:
        existing_indexed = existing_df.set_index('id')
        for _, row in df[df['id'].isin(existing_df['id'])].iterrows():
            existing_row = existing_indexed.loc[row['id']]
            changed = False
            for col in desired_columns:
                cur_val = row[col]
                ex_val = existing_row[col] if col in existing_row.index else None
                cur_norm = '' if cur_val is None or (isinstance(cur_val, float) and pd.isna(cur_val)) else str(cur_val).strip().lower()
                ex_norm = '' if ex_val is None or (isinstance(ex_val, float) and pd.isna(ex_val)) else str(ex_val).strip().lower()
                if cur_norm != ex_norm:
                    changed = True
                    break
            if changed:
                updated_row = row.copy()
                updated_row['created_on'] = existing_row.get('created_on', now)
                updated_row['modified_on'] = now
                updated_row['modified_by'] = current_user
                updated_row['created_by'] = existing_row.get('created_by', current_user)
                updated_rows.append(updated_row)

    updated_rows_df = pd.DataFrame(updated_rows)
    logging.info(f"New rows: {len(new_rows)}")
    logging.info(f"Updated rows: {len(updated_rows_df)}")

    # Insert new rows (no 'code' column) - NaN -> None handled by where(..., None)
    if not new_rows.empty:
        rows = new_rows[required_columns].where(pd.notnull(new_rows), None).to_dict(orient='records')
        with engine.begin() as conn:
            insert_stmt = text(f"""
                INSERT INTO {SCHEMA}.{TABLE_NAME}
                (id, name, latitude, longitude, responsible_person_for_general_region, created_on, modified_on, created_by, modified_by)
                VALUES (:id, :name, :latitude, :longitude, :responsible_person_for_general_region, :created_on, :modified_on, :created_by, :modified_by)
            """)
            conn.execute(insert_stmt, rows)
        logging.info(f"Inserted {len(rows)} new rows")

    # Update existing rows (ensure None sent for missing lat/long)
    if not updated_rows_df.empty:
        with engine.begin() as conn:
            for _, row in updated_rows_df.iterrows():
                update_stmt = text(f"""
                    UPDATE {SCHEMA}.{TABLE_NAME}
                    SET name = :name,
                        latitude = :latitude,
                        longitude = :longitude,
                        responsible_person_for_general_region = :responsible_person_for_general_region,
                        modified_on = :modified_on,
                        modified_by = :modified_by
                    WHERE id = :id
                """)
                conn.execute(update_stmt, {
                    'name': row['name'],
                    'latitude': None if (row['latitude'] is None or (isinstance(row['latitude'], float) and pd.isna(row['latitude']))) else row['latitude'],
                    'longitude': None if (row['longitude'] is None or (isinstance(row['longitude'], float) and pd.isna(row['longitude']))) else row['longitude'],
                    'responsible_person_for_general_region': row['responsible_person_for_general_region'],
                    'modified_on': row['modified_on'],
                    'modified_by': row['modified_by'],
                    'id': int(row['id']) if pd.notna(row['id']) else None
                })
        logging.info(f"Updated {len(updated_rows_df)} rows")

    logging.info("Location process completed successfully")

if __name__ == "__main__":
    process_location()