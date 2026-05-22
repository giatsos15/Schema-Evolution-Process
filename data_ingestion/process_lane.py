# process_location_hierarchy.py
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
TABLE_NAME = 'ct_lane'
container_name = "location"

def encoding_report(df, child_col='child_location_id', parent_col='parent_location_id'):
    child_encoded = df[child_col].notna().sum()
    parent_encoded = df[parent_col].notna().sum()
    total_rows = len(df)
    
    logging.info(f"[ENCODING CHECK] Child locations encoded: {child_encoded}/{total_rows}")
    logging.info(f"[ENCODING CHECK] Parent locations encoded: {parent_encoded}/{total_rows}")

def fast_bulk_upsert(new_rows, updated_rows_df, current_user, engine):
    with engine.begin() as conn:
        conn.execute(text(f"""
            DROP TABLE IF EXISTS temp_new_rows;
            CREATE TEMP TABLE temp_new_rows (
                id BIGINT,
                child_location_id BIGINT,
                parent_location_id BIGINT,
                created_on TIMESTAMP,
                modified_on TIMESTAMP,
                created_by TEXT,
                modified_by TEXT
            );
            DROP TABLE IF EXISTS temp_updated_rows;
            CREATE TEMP TABLE temp_updated_rows (
                id BIGINT,
                child_location_id BIGINT,
                parent_location_id BIGINT,
                modified_on TIMESTAMP,
                modified_by TEXT
            );
        """))

    if not new_rows.empty:
        new_rows = new_rows[['id','child_location_id','parent_location_id','created_on','modified_on','created_by','modified_by']]
        output = safe_dataframe_to_csv(new_rows, sep='\t')
        raw_conn = engine.raw_connection()
        try:
            cursor = raw_conn.cursor()
            cursor.copy_from(io.StringIO(output), 'temp_new_rows', sep='\t', null='\\\\N')
            raw_conn.commit()
            cursor.close()
        finally:
            raw_conn.close()
        logging.info("COPY new rows completed")

    if not updated_rows_df.empty:
        updated_rows_df = updated_rows_df[['id','child_location_id','parent_location_id','modified_on','modified_by']]
        output = safe_dataframe_to_csv(updated_rows_df, sep='\t')
        raw_conn = engine.raw_connection()
        try:
            cursor = raw_conn.cursor()
            cursor.copy_from(io.StringIO(output), 'temp_updated_rows', sep='\t', null='\\\\N')
            raw_conn.commit()
            cursor.close()
        finally:
            raw_conn.close()
        logging.info("COPY updated rows completed")

    if not new_rows.empty:
        with engine.begin() as conn:
            conn.execute(text(f"""
                INSERT INTO {SCHEMA}.{TABLE_NAME}
                (id, child_location_id, parent_location_id, created_on, modified_on, created_by, modified_by)
                SELECT id, child_location_id, parent_location_id, created_on, modified_on, created_by, modified_by
                FROM temp_new_rows;
            """))
        logging.info("Bulk INSERT completed")

    if not updated_rows_df.empty:
        with engine.begin() as conn:
            result = conn.execute(text(f"""
                UPDATE {SCHEMA}.{TABLE_NAME} AS dst
                SET child_location_id = t.child_location_id,
                    parent_location_id = t.parent_location_id,
                    modified_on = t.modified_on,
                    modified_by = t.modified_by
                FROM temp_updated_rows t
                WHERE dst.id = t.id;
                SELECT COUNT(*) FROM temp_updated_rows;
            """))
            updated_count = result.scalar() if result else 0
        logging.info(f"Bulk UPDATE: {updated_count} rows updated")

def norm_plant_id(x):
    if pd.isna(x) or x is None:
        return ''
    s = str(x).strip()
    try:
        if '.' in s and float(s).is_integer():
            s = str(int(float(s)))
    except Exception:
        pass
    return pad4(s)

def process_location_hierarchy():
    logging.info("Starting CT_LOCATION_HIERARCHY processing...")
    
    location_hierarchy_mapping = {
        'Location_ID': 'location_id',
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
    try:
        blob_list = [
            blob for blob in container_client.list_blobs(name_starts_with=BLOB_PREFIX)
            if blob.name.endswith(".parquet") and blob.name.startswith("location")
        ]
    except Exception as e:
        logging.error(f"Error listing blobs: {e}")
        return

    if not blob_list:
        logging.error(f"No parquet files found in container '{container_name}' with prefix '{BLOB_PREFIX}'.")
        raise FileNotFoundError(f"No parquet files found in container '{container_name}' with prefix '{BLOB_PREFIX}'.")

    # Find the latest blob by last modified date
    latest_blob = max(blob_list, key=lambda b: b.last_modified)
    logging.info(f"Using parquet blob: {latest_blob.name}")

    # Download and read the Parquet file
    blob_client = container_client.get_blob_client(latest_blob.name)
    stream = BytesIO(blob_client.download_blob().readall())

    # Read and rename
    df = pd.read_parquet(stream, columns=list(location_hierarchy_mapping.keys()))
    logging.info(f"Read {len(df)} rows from blob '{latest_blob.name}'")

    df = df.rename(columns=location_hierarchy_mapping)
    logging.info(f"Original columns: {df.columns.tolist()}")

    # Normalize incoming location ids
    df['location_id'] = df['location_id'].fillna('').astype(str).str.strip()

    # Create empty DataFrame for hierarchy relationships
    hierarchy_df = pd.DataFrame()

    # Parent plant ID from form (match on normalized location_id text pad (4))
    location_parent_id = os.path.join(FORMS_FOLDER, 'Form_Location_Parent_ID.parquet')
    if os.path.exists(location_parent_id):
        try:
            form_location_parent_id_df = pd.read_parquet(location_parent_id)
            
            # DROP ROWS WHERE Parent_Plant_ID IS NONE/NULL/EMPTY
            before_drop = len(form_location_parent_id_df)
            form_location_parent_id_df = form_location_parent_id_df[
                form_location_parent_id_df['Parent_Plant_ID'].notna() &
                (form_location_parent_id_df['Parent_Plant_ID'].astype(str).str.strip() != '') &
                (form_location_parent_id_df['Parent_Plant_ID'].astype(str).str.lower() != 'none') &
                (form_location_parent_id_df['Parent_Plant_ID'].astype(str).str.lower() != 'nan')
            ]
            after_drop = len(form_location_parent_id_df)
            logging.info(f"Dropped {before_drop - after_drop} rows with null/empty Parent_Plant_ID")
            
            # Normalize Plant_ID
            form_location_parent_id_df['Plant_ID'] = form_location_parent_id_df['Plant_ID'].apply(norm_plant_id)
            
            # Process Parent_Plant_ID - split by '.' and explode to create separate rows
            if 'Parent_Plant_ID' in form_location_parent_id_df.columns:
                # Convert to string and split by '.'
                form_location_parent_id_df['Parent_Plant_ID'] = form_location_parent_id_df['Parent_Plant_ID'].astype(str)
                
                # Split and explode to create separate rows for each parent
                form_location_parent_id_df['Parent_Plant_ID'] = form_location_parent_id_df['Parent_Plant_ID'].str.split('.')
                form_exploded = form_location_parent_id_df.explode('Parent_Plant_ID').reset_index(drop=True)
                
                # Normalize the parent plant IDs
                form_exploded['Parent_Plant_ID'] = form_exploded['Parent_Plant_ID'].apply(norm_plant_id)
                
                # Remove rows with empty parent plant IDs
                form_exploded = form_exploded[form_exploded['Parent_Plant_ID'] != '']
                
                # Encode child and parent location IDs
                form_exploded['child_location_id'] = form_exploded['Plant_ID'].apply(lambda x: encode_location_id(x, 4))
                form_exploded['parent_location_id'] = form_exploded['Parent_Plant_ID'].apply(lambda x: encode_location_id(x, 4))
                
                # Display sample data
                logging.info(f"Sample of form_exploded:\n{form_exploded.head(10)}")
                
                # Use this as our hierarchy DataFrame
                hierarchy_df = form_exploded[['child_location_id', 'parent_location_id']].copy()
                
                # Log the results
                total_relationships = len(hierarchy_df)
                unique_children = hierarchy_df['child_location_id'].nunique()
                unique_parents = hierarchy_df['parent_location_id'].nunique()
                logging.info(f"Parent Plant ID form: {total_relationships} relationships, {unique_children} unique children, {unique_parents} unique parents")
                
            else:
                logging.warning("Parent_Plant_ID column not found in Form_Location_Parent_ID")
                hierarchy_df = pd.DataFrame(columns=['child_location_id', 'parent_location_id'])
                
        except Exception as e:
            logging.error(f"Failed to load or process Parent Plant ID form: {e}")
            hierarchy_df = pd.DataFrame(columns=['child_location_id', 'parent_location_id'])
    else:
        logging.warning("Form_Location_Parent_ID.parquet not found - no parent plant IDs assigned")
        hierarchy_df = pd.DataFrame(columns=['child_location_id', 'parent_location_id'])

    # If we have hierarchy data, process it
    if not hierarchy_df.empty:
        # Drop rows where encoding failed
        before = len(hierarchy_df)
        hierarchy_df = hierarchy_df[hierarchy_df['child_location_id'].notna() & hierarchy_df['parent_location_id'].notna()].copy()
        after = len(hierarchy_df)
        if before - after > 0:
            logging.warning(f"Dropped {before - after} rows with missing encoded child or parent location IDs")
        
        # Create auto-incremented IDs for the hierarchy table
        with engine.connect() as conn:
            result = conn.execute(text(f"SELECT COALESCE(MAX(id), 0) FROM {SCHEMA}.{TABLE_NAME}"))
            max_existing_id = result.scalar()
        
        hierarchy_df['id'] = range(max_existing_id + 1, max_existing_id + 1 + len(hierarchy_df))

        # Add metadata
        now = datetime.now()
        hierarchy_df['created_on'] = now
        hierarchy_df['modified_on'] = now
        hierarchy_df['created_by'] = current_user
        hierarchy_df['modified_by'] = current_user
        
        # Final selection for upload
        final_columns = ['id', 'child_location_id', 'parent_location_id', 'created_on', 'modified_on', 'created_by', 'modified_by']
        hierarchy_df = hierarchy_df[final_columns]
        
        # Encoding report
        encoding_report(hierarchy_df)

        # Split into new vs updated using existing ct_location ids
        with engine.connect() as conn:
            existing_df = fetch_df(conn, f"SELECT id FROM {SCHEMA}.{TABLE_NAME}")
        existing_df['id'] = pd.to_numeric(existing_df['id'], errors='coerce').astype('Int64')

        new_rows = hierarchy_df[~hierarchy_df['id'].isin(existing_df['id'])].copy()
        updated_rows_df = hierarchy_df[hierarchy_df['id'].isin(existing_df['id'])].copy()

        logging.info(f"New rows: {len(new_rows)}, Updated rows: {len(updated_rows_df)}")

        # Bulk upsert
        fast_bulk_upsert(new_rows, updated_rows_df, current_user, engine)
        
        total_time = time.time() - start_time
        logging.info(f"Process completed in {total_time:.2f}s ({total_time/60:.2f} minutes)")
        logging.info(f"Successfully processed {len(hierarchy_df)} location hierarchy records")
    else:
        logging.warning("No location hierarchy data to process")

if __name__ == "__main__":
    process_location_hierarchy()