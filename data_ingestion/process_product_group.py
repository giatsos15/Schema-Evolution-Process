# process_product_group.py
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
BLOB_PREFIX = 'product'
TABLE_NAME = 'ct_product_group'
container_name = "product"

def calculate_hierarchy_from_form_data(df):
    logging.info("Calculating hierarchy levels from form data...")
    
    def get_hierarchy_level(row):
        if 'Product Hierarchy L3' in row and pd.notna(row['Product Hierarchy L3']) and row['Product Hierarchy L3'] != 'UNKNOWN':
            return 4
        elif 'Product Hierarchy L2' in row and pd.notna(row['Product Hierarchy L2']) and row['Product Hierarchy L2'] != 'UNKNOWN':
            return 4
        elif 'Product Hierarchy L1' in row and pd.notna(row['Product Hierarchy L1']) and row['Product Hierarchy L1'] != 'UNKNOWN':
            return 4
        else:
            return 4
        
    df['hierarchy_level'] = df.apply(get_hierarchy_level, axis=1)
    
    logging.info(f"Hierarchy levels calculated: {df['hierarchy_level'].value_counts().to_dict()}")
    return df

def create_code_mapping_dict():
    mapping_dict = {}
    
    for i in range(0, 100):
        numeric_code = str(i)
        string_code = f"{i:03d}"
        mapping_dict[string_code] = numeric_code
        mapping_dict[numeric_code] = string_code
    
    specific_mappings = {
        '000': '0', '0': '000',
        '001': '1', '1': '001',
        '007': '7', '7': '007',
        '008': '8', '8': '008',
        '015': '15', '15': '015',
        '002': '2', '2': '002',
        '003': '3', '3': '003',
        '004': '4', '4': '004',
        '005': '5', '5': '005',
        '006': '6', '6': '006',
        '009': '9', '9': '009',
        '010': '10', '10': '010',
        '011': '11', '11': '011',
        '012': '12', '12': '012',
        '013': '13', '13': '013',
        '014': '14', '14': '014',
        '016': '16', '16': '016',
        '017': '17', '17': '017',
        '018': '18', '18': '018',
        '019': '19', '19': '019',
        '020': '20', '20': '020'
    }
    
    mapping_dict.update(specific_mappings)
    return mapping_dict

def map_codes_between_formats(code, mapping_dict, from_format='string_to_numeric'):
    if pd.isna(code) or code is None:
        return code
    
    code_str = str(code).strip()
    
    if from_format == 'string_to_numeric':
        return mapping_dict.get(code_str, code_str)
    else:
        return mapping_dict.get(code_str, code_str)

def fast_bulk_upsert_product_group(new_rows, updated_rows_df, current_user, engine):
    with engine.begin() as conn:
        conn.execute(text(f"""
            DROP TABLE IF EXISTS temp_new_rows;
            CREATE TEMP TABLE temp_new_rows (
                id BIGINT,
                name TEXT,
                parent_product_group_id BIGINT,
                hierarchy_level SMALLINT,
                criticality TEXT,
                default_lead_time TEXT,
                unit_of_measure TEXT,
                default_service_level TEXT,
                created_on TIMESTAMP,
                modified_on TIMESTAMP,
                created_by TEXT,
                modified_by TEXT
            );
            DROP TABLE IF EXISTS temp_updated_rows;
            CREATE TEMP TABLE temp_updated_rows (
                id BIGINT,
                name TEXT,
                parent_product_group_id BIGINT,
                hierarchy_level SMALLINT,
                criticality TEXT,
                default_lead_time TEXT,
                unit_of_measure TEXT,
                default_service_level TEXT,
                created_on TIMESTAMP,
                modified_on TIMESTAMP,
                created_by TEXT,
                modified_by TEXT
            );
        """))

    if not new_rows.empty:
        logging.info(f"Loading {len(new_rows)} new product group rows via COPY...")
        start_time = time.time()
        try:
            csv_data = safe_dataframe_to_csv(new_rows)
            output_bytes = BytesIO(csv_data.encode('utf-8'))
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                cursor.copy_from(output_bytes, 'temp_new_rows', null='\\\\N')
                raw_conn.commit()
                cursor.close()
                logging.info(f"COPY for new rows completed in {time.time() - start_time:.2f}s")
            except Exception as e:
                logging.error(f"COPY failed for new rows: {e}")
                raw_conn.rollback()
                alternative_bulk_insert_product_group(new_rows, 'new', current_user, engine)
            finally:
                raw_conn.close()
        except Exception as e:
            logging.error(f"Failed to prepare data for new rows: {e}")
            alternative_bulk_insert_product_group(new_rows, 'new', current_user, engine)
    
    if not updated_rows_df.empty:
        logging.info(f"Loading {len(updated_rows_df)} updated product group rows via COPY...")
        start_time = time.time()
        try:
            csv_data = safe_dataframe_to_csv(updated_rows_df)
            output_bytes = BytesIO(csv_data.encode('utf-8'))
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                cursor.copy_from(output_bytes, 'temp_updated_rows', null='\\\\N')
                raw_conn.commit()
                cursor.close()
                logging.info(f"COPY for updated rows completed in {time.time() - start_time:.2f}s")
            except Exception as e:
                logging.error(f"COPY failed for updated rows: {e}")
                raw_conn.rollback()
                alternative_bulk_insert_product_group(updated_rows_df, 'updated', current_user, engine)
            finally:
                raw_conn.close()
        except Exception as e:
            logging.error(f"Failed to prepare data for updated rows: {e}")
            alternative_bulk_insert_product_group(updated_rows_df, 'updated', current_user, engine)
    
    if not new_rows.empty:
        logging.info("Performing bulk INSERT for product groups...")
        start_time = time.time()
        with engine.begin() as conn:
            result = conn.execute(text(f"""
                INSERT INTO {SCHEMA}.{TABLE_NAME}
                (id, name, parent_product_group_id, hierarchy_level, criticality,
                 default_lead_time, unit_of_measure, default_service_level,
                 created_on, modified_on, created_by, modified_by)
                SELECT id, name, parent_product_group_id, hierarchy_level, criticality,
                       default_lead_time, unit_of_measure, default_service_level,
                       created_on, modified_on, created_by, modified_by
                FROM temp_new_rows;
            """))
            logging.info(f"Bulk INSERT completed in {time.time() - start_time:.2f}s")
    
    if not updated_rows_df.empty:
        logging.info("Performing bulk UPDATE for product groups...")
        start_time = time.time()
        with engine.begin() as conn:
            conn.execute(text(f"""
                UPDATE {SCHEMA}.{TABLE_NAME}
                SET name = t.name,
                    parent_product_group_id = t.parent_product_group_id,
                    hierarchy_level = t.hierarchy_level,
                    criticality = t.criticality,
                    default_lead_time = t.default_lead_time,
                    unit_of_measure = t.unit_of_measure,
                    default_service_level = t.default_service_level,
                    modified_on = t.modified_on,
                    modified_by = t.modified_by
                FROM temp_updated_rows t
                WHERE {SCHEMA}.{TABLE_NAME}.id = t.id;
            """))
            logging.info(f"Bulk UPDATE completed in {time.time() - start_time:.2f}s")

def alternative_bulk_insert_product_group(df, row_type, current_user, engine):
    logging.info(f"Using alternative bulk insert for {len(df)} {row_type} rows")
    
    required_columns = ['id', 'name', 'parent_product_group_id', 'hierarchy_level',
                        'criticality', 'default_lead_time', 'unit_of_measure',
                        'default_service_level', 'created_on', 'modified_on',
                        'created_by', 'modified_by']
    
    df_clean = df[required_columns].copy()
    for col in df_clean.columns:
        if df_clean[col].dtype == 'object':
            df_clean[col] = df_clean[col].apply(clean_text_for_postgres)
    rows = df_clean.where(pd.notnull(df_clean), None).to_dict(orient='records')
    
    with engine.begin() as conn:
        if row_type == 'new':
            insert_stmt = text(f"""
                INSERT INTO {SCHEMA}.{TABLE_NAME}
                (id, name, parent_product_group_id, hierarchy_level, criticality,
                 default_lead_time, unit_of_measure, default_service_level,
                 created_on, modified_on, created_by, modified_by)
                VALUES (:id, :name, :parent_product_group_id, :hierarchy_level, :criticality,
                       :default_lead_time, :unit_of_measure, :default_service_level,
                       :created_on, :modified_on, :created_by, :modified_by)
            """)
            conn.execute(insert_stmt, rows)
        else:
            for row in rows:
                update_stmt = text(f"""
                    UPDATE {SCHEMA}.{TABLE_NAME}
                    SET name = :name,
                        parent_product_group_id = :parent_product_group_id,
                        hierarchy_level = :hierarchy_level,
                        criticality = :criticality,
                        default_lead_time = :default_lead_time,
                        unit_of_measure = :unit_of_measure,
                        default_service_level = :default_service_level,
                        modified_on = :modified_on,
                        modified_by = :modified_by
                    WHERE id = :id
                """)
                conn.execute(update_stmt, row)
    
    logging.info(f"Alternative insert completed for {len(rows)} {row_type} rows")

def process_product_group():
    logging.info("Starting CT_PRODUCT_GROUP processing...")
    
    product_group_mapping = {
        'Product_Group_ID': 'id',
        'Product_Group_Name': 'name'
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
        if blob.name.endswith(".parquet") and blob.name.startswith("product") and not blob.name.startswith("product_location")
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

    try:
        df = pd.read_parquet(stream, columns=list(product_group_mapping.keys()))
        df = df.rename(columns=product_group_mapping)
        df.drop_duplicates(subset=['id'], keep='first', inplace=True)
        logging.info(f"Read {len(df)} product group rows")
    except Exception as e:
        logging.error(f"Failed to read parquet file: {e}")
        raise

    # Create code mapping dictionary
    code_mapping_dict = create_code_mapping_dict()

    # Load and merge Form_Product_Group_Hierarchy for hierarchy levels
    form_hierarchy_df = None
    form_hierarchy_path = os.path.join(FORMS_FOLDER, 'Form_Product_Group_Hierarchy.parquet')

    if os.path.exists(form_hierarchy_path):
        try:
            form_hierarchy_df = pd.read_parquet(form_hierarchy_path)
            logging.info(f"Form_Product_Group_Hierarchy loaded: {form_hierarchy_df.shape[0]} rows")
           
            if 'Product Group' in form_hierarchy_df.columns:
                form_hierarchy_df['Product Group'] = form_hierarchy_df['Product Group'].astype(str).str.strip()
                form_hierarchy_df['Product Group_Mapped'] = form_hierarchy_df['Product Group'].apply(
                    lambda x: map_codes_between_formats(x, code_mapping_dict, 'numeric_to_string')
                )
           
            # Clean text columns in form data
            text_columns = ['Product Group', 'Περιγραφή Ομάδας', 'Product Group Description', 'Product Hierarchy L1',
                           'Product Hierarchy L2', 'Product Hierarchy L3', 'σχόλια', 'έχουν εμφανιστεί ποτέ σε σύμβαση']
            for col in text_columns:
                if col in form_hierarchy_df.columns:
                    form_hierarchy_df[col] = form_hierarchy_df[col].apply(clean_text_for_postgres)
           
            # Merge form data based on MAPPED product group code
            df = df.merge(
                form_hierarchy_df,
                how='left',
                left_on='id',
                right_on='Product Group_Mapped'
            )
           
            if 'Product Group Description' in df.columns:
                df['name'] = df['Product Group Description'].where(
                    pd.notna(df['Product Group Description']) & (df['Product Group Description'] != ''),
                    df['name']
                )
           
            elif 'Περιγραφή Ομάδας' in df.columns:
                df['name'] = df['Περιγραφή Ομάδας'].where(
                    pd.notna(df['Περιγραφή Ομάδας']) & (df['Περιγραφή Ομάδας'] != ''),
                    df['name']
                )

            # Calculate hierarchy_level from form data
            df = calculate_hierarchy_from_form_data(df)
           
            df['parent_product_group_id'] = None
           
            # Drop form-specific columns
            form_cols_to_drop = ['Product Group', 'Product Group_Mapped', 'Περιγραφή Ομάδας', 'Product Group Description',
                               'Product Hierarchy L1', 'Product Hierarchy L2', 'Product Hierarchy L3',
                               'σχόλια', 'έχουν εμφανιστεί ποτέ σε σύμβαση']
            df = df.drop([col for col in form_cols_to_drop if col in df.columns], axis=1, errors='ignore')
           
        except Exception as e:
            logging.error(f"Failed to load or merge Form_Product_Group_Hierarchy: {e}")
            df['hierarchy_level'] = 1
            df['parent_product_group_id'] = None
    else:
        logging.warning("Form_Product_Group_Hierarchy not found, using default values")
        df['hierarchy_level'] = 1
        df['parent_product_group_id'] = None

    # Load and merge Form_Default_Lead_Time_&_Service_Level for service level columns
    form_service_level_df = None
    form_service_level_path = os.path.join(FORMS_FOLDER, 'Form_Default_Lead_Time_&_Service_Level.parquet')

    if os.path.exists(form_service_level_path):
        try:
            form_service_level_df = pd.read_parquet(form_service_level_path)
            logging.info(f"Form_Default_Lead_Time_&_Service_Level loaded: {form_service_level_df.shape[0]} rows")
           
            if 'Hierarchy' in form_service_level_df.columns:
                form_service_level_df['Hierarchy'] = form_service_level_df['Hierarchy'].astype(str).str.strip()
                form_service_level_df['Hierarchy_Mapped'] = form_service_level_df['Hierarchy'].apply(
                    lambda x: map_codes_between_formats(x, code_mapping_dict, 'numeric_to_string')
                )
           
            # Clean text columns in service level form
            text_columns = ['Hierarchy', 'Hierarchy Description', 'hierarchy Description 2', 'Wide Category', 'Hierarchy_Description', 'Default_Lead_Time', 'Unit_of_Measure', 'Default_Service_Level']
            for col in text_columns:
                if col in form_service_level_df.columns:
                    form_service_level_df[col] = form_service_level_df[col].apply(clean_text_for_postgres)
           
            # Merge service level data based on MAPPED product group code
            df = df.merge(
                form_service_level_df,
                how='left',
                left_on='id',
                right_on='Hierarchy_Mapped'
            )
           
            # Map form columns to database columns
            service_mapping = {
                'Default_Lead_Time': 'default_lead_time',
                'Unit_of_Measure': 'unit_of_measure',
                'Default_Service_Level': 'default_service_level'
            }
           
            for form_col, db_col in service_mapping.items():
                if form_col in df.columns:
                    df[db_col] = df[form_col].str.strip().replace('UNKNOWN', None)
                    if db_col == 'default_service_level' and pd.api.types.is_numeric_dtype(df[db_col]):
                        df[db_col] = df[db_col].astype(str)
                else:
                    df[db_col] = None
           
            # Use Hierarchy_Description as name if available
            if 'Hierarchy_Description' in df.columns:
                df['name'] = df['Hierarchy_Description'].where(
                    (pd.notna(df['Hierarchy_Description'])) &
                    (df['Hierarchy_Description'] != '') &
                    (df['name'].isna() | (df['name'] == 'UNKNOWN')),
                    df['name']
                )
                df['name'] = df['name'].replace('UNKNOWN', None)
           
            # Drop form-specific columns
            service_cols_to_drop = ['Hierarchy', 'Hierarchy_Mapped', 'Hierarchy Description', 'hierarchy Description 2', 'Wide Category', 'Hierarchy_Description', 'Default_Lead_Time', 'Unit_of_Measure', 'Default_Service_Level']
            df = df.drop([col for col in service_cols_to_drop if col in df.columns], axis=1, errors='ignore')
           
        except Exception as e:
            logging.error(f"Failed to load or merge Form_Default_Lead_Time_&_Service_Level: {e}")
            df['default_lead_time'] = None
            df['unit_of_measure'] = None
            df['default_service_level'] = None
    else:
        logging.warning("Form_Default_Lead_Time_&_Service_Level not found, using default values")
        df['default_lead_time'] = None
        df['unit_of_measure'] = None
        df['default_service_level'] = None

    # Load and merge Form_Criticality for criticality column
    form_criticality_df = None
    form_criticality_path = os.path.join(FORMS_FOLDER, 'Form_Criticality.parquet')

    if os.path.exists(form_criticality_path):
        try:
            form_criticality_df = pd.read_parquet(form_criticality_path)
            logging.info(f"Form_Criticality loaded: {form_criticality_df.shape[0]} rows")
           
            if 'Hierarchy' in form_criticality_df.columns:
                form_criticality_df['Hierarchy'] = form_criticality_df['Hierarchy'].astype(str).str.strip()
                form_criticality_df['Hierarchy_Mapped'] = form_criticality_df['Hierarchy'].apply(
                    lambda x: map_codes_between_formats(x, code_mapping_dict, 'numeric_to_string')
                )
           
            # Clean text columns in criticality form
            text_columns = ['Hierarchy', 'Hierarchy Description', 'hierarchy Description 2', 'Wide Category', 'Hierarchy_Description', 'Criticality']
            for col in text_columns:
                if col in form_criticality_df.columns:
                    form_criticality_df[col] = form_criticality_df[col].apply(clean_text_for_postgres)
           
            # Merge criticality data based on MAPPED product group code
            df = df.merge(
                form_criticality_df[['Hierarchy', 'Hierarchy_Mapped', 'Criticality']],
                how='left',
                left_on='id',
                right_on='Hierarchy_Mapped'
            )
           
            # Set criticality from form, default to 'UNKNOWN' if not found
            df['criticality'] = df['Criticality'].replace('UNKNOWN', None)
           
            # Drop form-specific columns
            df = df.drop(['Criticality', 'Hierarchy', 'Hierarchy_Mapped'], axis=1, errors='ignore')
           
        except Exception as e:
            logging.error(f"Failed to load or merge Form_Criticality: {e}")
            df['criticality'] = 'UNKNOWN'
    else:
        logging.warning("Form_Criticality not found, using default criticality")
        df['criticality'] = 'UNKNOWN'

    now = datetime.now()
    df['created_on'] = now
    df['modified_on'] = now
    df['modified_by'] = current_user

    # Encode and decode ids using hybrid method
    df = encode_decode_id_columns(df)
    print(df[['id', 'encoded_id', 'decoded_id', 'match']].head(10))
    df['id'] = df['encoded_id']

    text_columns = ['name', 'criticality', 'default_lead_time', 'unit_of_measure', 'default_service_level']
    for col in text_columns:
        if col in df.columns:
            df[col] = df[col].apply(clean_text_for_postgres)
            df[col] = df[col].str.strip().replace('UNKNOWN', None)

    logging.info(f"Processed product group dataframe shape: {df.shape}")

    logging.info("Fetching existing product group data...")
    with engine.connect() as conn:
        existing_df = fetch_df(conn, f"SELECT id FROM {SCHEMA}.{TABLE_NAME}")

    existing_df['id'] = pd.to_numeric(existing_df['id'], errors='coerce').astype('Int64')

    new_rows = df[~df['id'].isin(existing_df['id'])].copy()
    new_rows['created_by'] = current_user

    updated_rows_df = df[df['id'].isin(existing_df['id'])].copy()
    updated_rows_df['created_by'] = current_user

    logging.info(f"New product group rows: {len(new_rows)}")
    logging.info(f"Updated product group rows: {len(updated_rows_df)}")

    required_columns = ['id', 'name', 'parent_product_group_id', 'hierarchy_level',
                        'criticality', 'default_lead_time', 'unit_of_measure',
                        'default_service_level', 'created_on', 'modified_on',
                        'created_by', 'modified_by']

    for df_temp in [new_rows, updated_rows_df]:
        for col in required_columns:
            if col not in df_temp.columns:
                if col in ['created_by', 'modified_by']:
                    df_temp[col] = current_user
                elif col == 'created_on' or col == 'modified_on':
                    df_temp[col] = now
                elif col == 'hierarchy_level':
                    df_temp[col] = 1
                elif col == 'parent_product_group_id':
                    df_temp[col] = None
                else:
                    df_temp[col] = None

    new_rows = new_rows[required_columns].where(pd.notnull(new_rows), None)
    updated_rows_df = updated_rows_df[required_columns].where(pd.notnull(updated_rows_df), None)
   
    fast_bulk_upsert_product_group(new_rows, updated_rows_df, current_user, engine)

    total_time = time.time() - start_time
    logging.info(f"Product group process completed in {total_time:.2f}s")

if __name__ == "__main__":
    process_product_group()