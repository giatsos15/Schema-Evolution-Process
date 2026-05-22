import pandas as pd
import logging
import os
from sqlalchemy import create_engine, text
from utils import xor_encoder, base_encoder, pad3, pad4

# --- Reverse Decoding Functions ---

def decode_id_reverse(encoded_val):
    """
    Reverse decode encoded IDs back to original text format
    Attempts both encoding methods to find the correct original value
    """
    if pd.isna(encoded_val) or encoded_val is None:
        return ""
    
    try:
        # Try Base decoder first
        decoded = base_encoder.decode(int(encoded_val))
        if decoded and decoded.strip():
            return decoded.strip()
    except Exception:
        pass
    
    try:
        # Try XOR decoder as fallback
        decoded = xor_encoder.decode(int(encoded_val))
        if decoded and decoded.strip():
            return decoded.strip()
    except Exception:
        pass
    
    # If both fail, return empty string
    return ""

def decode_dataframe_ids(df, id_columns):
    """
    Decode multiple ID columns in a DataFrame
    """
    df_decoded = df.copy()
    
    for col_config in id_columns:
        col_name = col_config['column']
        pad_length = col_config.get('pad_length', None)
        
        if col_name in df_decoded.columns:
            # Decode the IDs
            df_decoded[f'{col_name}_decoded'] = df_decoded[col_name].apply(decode_id_reverse)
            
            # Remove padding if specified
            if pad_length:
                df_decoded[f'{col_name}_decoded'] = df_decoded[f'{col_name}_decoded'].apply(
                    lambda x: x.lstrip('0') if x and x != '0'*pad_length else x
                )
    
    return df_decoded

def create_reverse_mapping(parquet_file, id_columns, output_columns=None):
    """
    Create a mapping from encoded IDs to original values from Parquet files
    """
    # Read the Parquet file
    df = pd.read_parquet(parquet_file)
    
    # Decode IDs
    df_decoded = decode_dataframe_ids(df, id_columns)
    
    # Select output columns
    if output_columns is None:
        output_columns = []
        for col_config in id_columns:
            col_name = col_config['column']
            output_columns.extend([col_name, f'{col_name}_decoded'])
    
    # Filter only columns that exist in the DataFrame
    existing_columns = [col for col in output_columns if col in df_decoded.columns]
    
    return df_decoded[existing_columns]

def get_parquet_path(table_name):
    """Get full parquet file path for a table"""
    parquet_base_path = os.getenv('PARQUET_BASE_PATH', 'postgres')
    
    # Get the directory where the script is running from
    script_dir = os.path.dirname(os.path.abspath(__file__))
    
    # Build absolute path
    absolute_path = os.path.join(script_dir, parquet_base_path, f"ct_{table_name}.parquet")
    
    return absolute_path

# Table configurations
TABLE_CONFIGS = {
    'product_group': {
        'parquet_file': get_parquet_path('product_group'),
        'id_columns': [
            {'column': 'id', 'pad_length': None}
        ],
        'output_columns': ['id', 'id_decoded', 'default_lead_time', 'unit_of_measure']
    },
    'product': {
        'parquet_file': get_parquet_path('product'), 
        'id_columns': [
            {'column': 'id', 'pad_length': 3}
        ],
        'output_columns': ['id', 'id_decoded', 'criticality', 'forecast_weight']
    },
    'location': {
        'parquet_file': get_parquet_path('location'),
        'id_columns': [
            {'column': 'id', 'pad_length': 4}
        ],
        'output_columns': ['id', 'id_decoded', 'name', 'latitude', 'longitude', 'responsible_person_for_general_region']
    },
    'product_location': {
        'parquet_file': get_parquet_path('product_location'),
        'id_columns': [
            {'column': 'product_id', 'pad_length': 3},
            {'column': 'location_id', 'pad_length': 4}
        ]
    },
    'lane': {
        'parquet_file': get_parquet_path('lane'),
        'id_columns': [
            {'column': 'origin_location_id', 'pad_length': 4},
            {'column': 'destination_location_id', 'pad_length': 4}
        ]
    },
    'supplier': {
        'parquet_file': get_parquet_path('supplier'),
        'id_columns': [
            {'column': 'id', 'pad_length': 4}
        ],
        'output_columns': ['id', 'id_decoded', 'name', 'average_lead_time', 'unit_of_measure']
    },
    'purchase_requisition': {
        'parquet_file': get_parquet_path('purchase_requisition'),
        'id_columns': [
            {'column': 'id', 'pad_length': None}  
        ],
        'output_columns': ['id', 'id_decoded', 'description', 'business_process']
    }
}

def get_decoded_mapping(table_name):
    """Get decoded mapping for a specific table"""
    if table_name not in TABLE_CONFIGS:
        raise ValueError(f"Unknown table: {table_name}. Available: {list(TABLE_CONFIGS.keys())}")
    
    config = TABLE_CONFIGS[table_name]
    return create_reverse_mapping(
        config['parquet_file'],
        config['id_columns'],
        config.get('output_columns')
    )

# --- Display and Validation Functions ---

def display_decoding_sample(df, original_col, decoded_col, sample_size=10):
    """Display sample of original vs decoded values"""
    if original_col in df.columns and decoded_col in df.columns:
        sample_df = df[[original_col, decoded_col]].head(sample_size).copy()
        sample_df['match_check'] = sample_df[decoded_col].notna()
        logging.info(f"🔍 {original_col} → {decoded_col} Sample:")
        logging.info(f"\n{sample_df.to_string(index=False)}")
        logging.info(f"✅ Valid decodes: {sample_df['match_check'].sum()}/{len(sample_df)}")
        logging.info("-" * 80)
        return sample_df
    return None

def validate_decoding_quality(df, id_columns):
    """Validate the quality of decoding process"""
    logging.info("📊 DECODING QUALITY VALIDATION")
    logging.info("=" * 80)
    
    total_rows = len(df)
    validation_results = {}
    
    for col_config in id_columns:
        col_name = col_config['column']
        decoded_col = f'{col_name}_decoded'
        
        if decoded_col in df.columns:
            valid_count = df[decoded_col].notna().sum()
            empty_count = (df[decoded_col] == '').sum()
            null_count = df[decoded_col].isna().sum()
            
            validation_results[col_name] = {
                'total': total_rows,
                'valid': valid_count,
                'empty': empty_count,
                'null': null_count,
                'success_rate': (valid_count / total_rows) * 100
            }
            
            logging.info(f"📈 {col_name}:")
            logging.info(f"   ✅ Valid: {valid_count}/{total_rows} ({validation_results[col_name]['success_rate']:.2f}%)")
            logging.info(f"   ⚠️  Empty: {empty_count}")
            logging.info(f"   ❌ Null: {null_count}")
    
    logging.info("=" * 80)
    return validation_results

def compare_source_target(source_df, target_df, key_columns, sample_size=5):
    """Compare source and target data for validation"""
    logging.info("🔄 SOURCE vs TARGET COMPARISON")
    logging.info("=" * 80)
    
    for key_col in key_columns:
        if key_col in source_df.columns and key_col in target_df.columns:
            source_sample = source_df[key_col].dropna().unique()[:sample_size]
            target_sample = target_df[key_col].dropna().unique()[:sample_size]
            
            logging.info(f"📋 {key_col}:")
            logging.info(f"   Source: {list(source_sample)}")
            logging.info(f"   Target: {list(target_sample)}")
            logging.info("")
    
    logging.info("=" * 80)

def reverse_norm_plant_id(x):
    """
    Reverse normalize plant ID - convert decoded string back to original format
    This is the reverse of norm_plant_id in utils.py
    """
    if pd.isna(x) or x is None or x == '':
        return ''
    s = str(x).strip()
    # Remove leading zeros that were added during normalization
    return s.lstrip('0') if s != '0' * len(s) else s

# --- Database Configuration for Reverse Processing ---

def get_target_db_engine():
    """
    Get database engine for target database using complete connection string from environment
    """
    connection_string = os.getenv('DB_CONNECTION_STRING', '')
    
    if not connection_string:
        raise ValueError("DB_CONNECTION_STRING environment variable is required")
    
    logging.info("Using DB_CONNECTION_STRING for database connection")
    
    # Create engine with optimized settings
    engine = create_engine(
        connection_string,
        fast_executemany=True,
        pool_pre_ping=True,
        pool_recycle=3600,
        connect_args={
            'timeout': 30,
            'login_timeout': 30
        }
    )
    
    return engine

def fetch_target_df(conn, sql):
    """Execute SQL query on target database and return results as DataFrame"""
    result = conn.execute(text(sql))
    return pd.DataFrame(result.fetchall(), columns=result.keys())

# --- Reverse Processing Configuration ---

REVERSE_PROCESSING_CONFIG = {
    'batch_size': int(os.getenv('REVERSE_BATCH_SIZE', '1000')),
    'max_retries': int(os.getenv('REVERSE_MAX_RETRIES', '3')),
    'retry_delay': int(os.getenv('REVERSE_RETRY_DELAY', '5')),
    'chunk_size': int(os.getenv('REVERSE_CHUNK_SIZE', '10000'))
}

def get_reverse_config():
    """Get reverse processing configuration with environment overrides"""
    config = REVERSE_PROCESSING_CONFIG.copy()
    
    # Allow environment overrides
    if os.getenv('REVERSE_BATCH_SIZE'):
        config['batch_size'] = int(os.getenv('REVERSE_BATCH_SIZE'))
    if os.getenv('REVERSE_CHUNK_SIZE'):
        config['chunk_size'] = int(os.getenv('REVERSE_CHUNK_SIZE'))
    
    return config

def validate_reverse_environment():
    """Validate that all required environment variables for reverse processing are set"""
    if not os.getenv('DB_CONNECTION_STRING'):
        logging.error("❌ DB_CONNECTION_STRING environment variable is required")
        return False
    
    # Check parquet base path
    if not os.getenv('PARQUET_BASE_PATH'):
        logging.warning("PARQUET_BASE_PATH not set, using default 'postgres'")
    
    logging.info("✅ All required environment variables are set")
    return True

# Initialize reverse environment validation on import
if __name__ != "__main__":
    validate_reverse_environment()