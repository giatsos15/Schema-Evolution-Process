# process_supplier.py
import pandas as pd
import os
import logging
from datetime import datetime
import time
import io
from sqlalchemy import text
from io import BytesIO

from utils import *

BLOB_PREFIX = 'supplier'
TABLE_NAME = 'ct_supplier'
container_name = "supplier"

def encode_supplier_id(text_id):
    """Encode supplier ID with padding"""
    if pd.isnull(text_id) or str(text_id).strip() == '':
        return None
    
    text_clean = str(text_id).strip()
    text_padded = pad4(text_clean)
    
    return encode_id_hybrid(text_padded)

def fast_bulk_upsert_supplier(new_rows, updated_rows_df, current_user, engine):
    with engine.begin() as conn:
        conn.execute(text(f"""
            DROP TABLE IF EXISTS temp_new_rows;
            CREATE TEMP TABLE temp_new_rows (
                id BIGINT,
                name TEXT,
                average_lead_time INTEGER,
                unit_of_measure TEXT,
                created_on TIMESTAMP,
                modified_on TIMESTAMP,
                created_by TEXT,
                modified_by TEXT
            );
            DROP TABLE IF EXISTS temp_updated_rows;
            CREATE TEMP TABLE temp_updated_rows (
                id BIGINT,
                name TEXT,
                average_lead_time INTEGER,
                unit_of_measure TEXT,
                modified_on TIMESTAMP,
                modified_by TEXT
            );
        """))

    if not new_rows.empty:
        new_rows = new_rows[['id', 'name', 'average_lead_time', 'unit_of_measure', 'created_on', 'modified_on', 'created_by', 'modified_by']]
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
        updated_rows_df = updated_rows_df[['id', 'name', 'average_lead_time', 'unit_of_measure', 'modified_on', 'modified_by']]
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
                (id, name, average_lead_time, unit_of_measure, created_on, modified_on, created_by, modified_by)
                SELECT id, name, average_lead_time, unit_of_measure, created_on, modified_on, created_by, modified_by
                FROM temp_new_rows;
            """))
        logging.info("Bulk INSERT completed")

    if not updated_rows_df.empty:
        with engine.begin() as conn:
            result = conn.execute(text(f"""
                UPDATE {SCHEMA}.{TABLE_NAME} AS dst
                SET name = t.name,
                    average_lead_time = t.average_lead_time,
                    unit_of_measure = t.unit_of_measure,
                    modified_on = t.modified_on,
                    modified_by = t.modified_by
                FROM temp_updated_rows t
                WHERE dst.id = t.id;
                SELECT COUNT(*) FROM temp_updated_rows;
            """))
            updated_count = result.scalar() if result else 0
        logging.info(f"Bulk UPDATE: {updated_count} rows updated")

def process_supplier():
    logging.info("Starting CT_SUPPLIER processing...")
    
    supplier_mapping = {
        'Supplier_ID': 'supplier_id',
        'Supplier_Name1': 'name'
    }

    start_time = time.time()
    engine = get_db_engine()
    blob_service_client = get_blob_service_client()
    
    with engine.connect() as conn:
        current_user = conn.execute(text("SELECT current_user")).scalar()
    logging.info(f"Current user: {current_user}")

    container_client = blob_service_client.get_container_client(container_name)

    blob_list = [
        blob for blob in container_client.list_blobs(name_starts_with=BLOB_PREFIX)
        if blob.name.endswith(".parquet") and blob.name.startswith("supplier")
    ]

    if not blob_list:
        logging.error(f"No parquet files found in container '{container_name}' with prefix '{BLOB_PREFIX}'.")
        raise FileNotFoundError(f"No parquet files found in container '{container_name}' with prefix '{BLOB_PREFIX}'.")

    latest_blob = max(blob_list, key=lambda b: b.last_modified)
    logging.info(f"Using parquet blob: {latest_blob.name}")

    blob_client = container_client.get_blob_client(latest_blob.name)
    stream = BytesIO(blob_client.download_blob().readall())

    df = pd.read_parquet(stream, columns=list(supplier_mapping.keys()))
    df = df.rename(columns=supplier_mapping)
    df = df.reset_index(drop=True)
    logging.info(f"Loaded {len(df)} supplier records from blob")

    df['supplier_id_clean'] = df['supplier_id'].fillna('').astype(str).str.strip().apply(pad4)

    form_supplier = os.path.join(FORMS_FOLDER, 'Form_Supplier_Avg_Lead_Time.parquet')
    form_data = None
    
    if os.path.exists(form_supplier):
        try:
            form_supplier_df = pd.read_parquet(form_supplier, columns=['Supplier_ID','Supplier_Name','Average_Lead_Time','Unit_of_Measure'])
            logging.info(f"Form_Supplier_Avg_Lead_Time loaded: {form_supplier_df.shape[0]} rows")
            
            form_supplier_df['supplier_id_clean'] = form_supplier_df['Supplier_ID'].fillna('').astype(str).str.strip().apply(pad4)
            
            form_data = form_supplier_df.set_index('supplier_id_clean')[['Average_Lead_Time', 'Unit_of_Measure']].to_dict('index')
            
            logging.info("=== SUPPLIER ID MATCHING REPORT ===")
            
            main_supplier_ids = set(df['supplier_id_clean'].unique())
            form_supplier_ids = set(form_supplier_df['supplier_id_clean'].unique())
            
            matched_ids = main_supplier_ids.intersection(form_supplier_ids)
            unmatched_main = main_supplier_ids - form_supplier_ids
            unmatched_form = form_supplier_ids - main_supplier_ids
            
            logging.info(f"Total unique supplier IDs in main data: {len(main_supplier_ids)}")
            logging.info(f"Total unique supplier IDs in form data: {len(form_supplier_ids)}")
            logging.info(f"Matched supplier IDs: {len(matched_ids)}")
            logging.info(f"Unmatched supplier IDs in main data: {len(unmatched_main)}")
            logging.info(f"Unmatched supplier IDs in form data: {len(unmatched_form)}")
            
            if matched_ids:
                sample_matches = list(matched_ids)[:10] 
                logging.info(f"Sample matched supplier IDs: {sample_matches}")

                for i, supplier_id in enumerate(list(matched_ids)[:5]):
                    main_info = df[df['supplier_id_clean'] == supplier_id][['supplier_id', 'name']].iloc[0]
                    form_info = form_supplier_df[form_supplier_df['supplier_id_clean'] == supplier_id][['Supplier_ID', 'Supplier_Name', 'Average_Lead_Time', 'Unit_of_Measure']].iloc[0]
                    logging.info(f"Match {i+1}:")
                    logging.info(f"  Main Data - ID: {main_info['supplier_id']}, Name: {main_info['name']}")
                    logging.info(f"  Form Data - ID: {form_info['Supplier_ID']}, Name: {form_info['Supplier_Name']}, Lead Time: {form_info['Average_Lead_Time']}, UOM: {form_info['Unit_of_Measure']}")

            if unmatched_main:
                sample_unmatched = list(unmatched_main)[:5]
                logging.info(f"Sample unmatched supplier IDs from main data: {sample_unmatched}")
                for supplier_id in sample_unmatched:
                    main_info = df[df['supplier_id_clean'] == supplier_id][['supplier_id', 'name']].iloc[0]
                    logging.info(f"  Unmatched - ID: {main_info['supplier_id']}, Name: {main_info['name']}")

            if unmatched_form:
                sample_unmatched = list(unmatched_form)[:5]
                logging.info(f"Sample unmatched supplier IDs from form data: {sample_unmatched}")
                for supplier_id in sample_unmatched:
                    form_info = form_supplier_df[form_supplier_df['supplier_id_clean'] == supplier_id][['Supplier_ID', 'Supplier_Name', 'Average_Lead_Time', 'Unit_of_Measure']].iloc[0]
                    logging.info(f"  Unmatched - ID: {form_info['Supplier_ID']}, Name: {form_info['Supplier_Name']}")
            
            logging.info("=== END MATCHING REPORT ===")
            
        except Exception as e:
            logging.error(f"Failed to load Form_Supplier_Avg_Lead_Time: {e}")
            form_data = None
    else:
        logging.warning("Form_Supplier_Avg_Lead_Time not found")
        form_data = None

    df['id'] = df['supplier_id_clean'].apply(encode_supplier_id)

    before_encode = len(df)
    df = df[df['id'].notna()].copy()
    after_encode = len(df)
    if before_encode - after_encode > 0:
        logging.warning(f"Dropped {before_encode - after_encode} rows with failed encoding")

    if form_data:
        df['average_lead_time'] = df['supplier_id_clean'].map(
            lambda x: form_data.get(x, {}).get('Average_Lead_Time')
        )
        df['unit_of_measure'] = df['supplier_id_clean'].map(
            lambda x: form_data.get(x, {}).get('Unit_of_Measure')
        )
        
        suppliers_with_lead_time = df['average_lead_time'].notna().sum()
        suppliers_with_uom = df['unit_of_measure'].notna().sum()
        logging.info(f"Form data assignment results:")
        logging.info(f"  Suppliers with lead time data: {suppliers_with_lead_time}/{len(df)}")
        logging.info(f"  Suppliers with unit of measure: {suppliers_with_uom}/{len(df)}")
        
    else:
        df['average_lead_time'] = None
        df['unit_of_measure'] = None
        logging.info("No form data available - setting lead time and UOM to NULL")

    now = datetime.now()
    df['created_on'] = now
    df['modified_on'] = now
    df['created_by'] = current_user
    df['modified_by'] = current_user
    df['average_lead_time'] = pd.to_numeric(df['average_lead_time'], errors='coerce').astype('Int64')
    
    final_columns = ['id', 'name', 'average_lead_time', 'unit_of_measure', 'created_on', 'modified_on', 'created_by', 'modified_by']
    final_df = df[final_columns].copy()
    
    with engine.connect() as conn:
        existing_df = fetch_df(conn, f"SELECT id FROM {SCHEMA}.{TABLE_NAME}")
    existing_df['id'] = pd.to_numeric(existing_df['id'], errors='coerce').astype('Int64')

    new_rows = final_df[~final_df['id'].isin(existing_df['id'])].copy()
    updated_rows_df = final_df[final_df['id'].isin(existing_df['id'])].copy()

    logging.info(f"New rows: {len(new_rows)}, Updated rows: {len(updated_rows_df)}")

    fast_bulk_upsert_supplier(new_rows, updated_rows_df, current_user, engine)

    total_time = time.time() - start_time
    logging.info(f"Process completed in {total_time:.2f}s ({total_time/60:.2f} minutes)")

if __name__ == "__main__":
    process_supplier()