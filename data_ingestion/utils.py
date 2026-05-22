import pandas as pd
import os
import logging
from datetime import datetime
from sqlalchemy import create_engine, text
import numpy as np
from io import BytesIO, StringIO
from azure.storage.blob import BlobServiceClient
import time
import re
from urllib.parse import quote_plus
import sys

# --- Logging setup ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s',
    handlers=[logging.StreamHandler()]
)

# --- Database Configuration ---
def get_db_engine():
    # Use environment variables from Azure DevOps pipeline
    user = ''
    password = ''
    host = ''
    port = ''
    database = ''
    
    logging.info(f"Connecting to database: {host}:{port}/{database}")
    return create_engine(f'postgresql://{user}:{password}@{host}:{port}/{database}')

# --- Azure Storage Configuration ---
def get_blob_service_client():
    # Use environment variable from Azure DevOps pipeline or fallback
    azure_connection_string = ''

    
    logging.info("Initializing Azure Blob Service Client")
    return BlobServiceClient.from_connection_string(azure_connection_string)

# --- Common Helper Functions ---
def fetch_df(conn, sql):
    """Execute SQL query and return results as DataFrame"""
    result = conn.execute(text(sql))
    return pd.DataFrame(result.fetchall(), columns=result.keys())

def clean_text_for_postgres(text_value):
    """Clean and sanitize text for safe PostgreSQL insertion"""
    if pd.isna(text_value) or text_value is None:
        return None
    try:
        text_str = str(text_value)
        # Remove problematic characters
        text_str = text_str.replace('\x90', '')
        text_str = text_str.replace('\x00', '')  
        text_str = text_str.replace('\\\\', '\\\\\\\\')  
        text_str = re.sub(r'[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]', '', text_str)
        # Handle encoding issues
        text_str = text_str.encode('utf-8', errors='replace').decode('utf-8')
        text_str = text_str.replace('�', ' ')
        # Limit length for database constraints
        if len(text_str) > 10000:
            text_str = text_str[:10000]
        return text_str
    except Exception as e:
        logging.warning(f"Error cleaning text '{text_value}': {e}")
        return "INVALID_ENCODING"

def safe_dataframe_to_csv(df, sep='\t'):
    """Convert DataFrame to CSV format safe for PostgreSQL COPY"""
    output = StringIO()
    for col in df.columns:
        if df[col].dtype == 'object':
            df[col] = df[col].apply(clean_text_for_postgres)
    df.to_csv(output, sep=sep, header=False, index=False, na_rep='\\\\N')
    return output.getvalue()

def pad3(s):
    """Pad numeric string to 3 digits with leading zeros"""
    if s is None:
        return ''
    s = str(s).strip()
    return s.zfill(3) if s.isdigit() and s != '' else s

def pad4(s):
    """Pad numeric string to 4 digits with leading zeros"""
    if s is None:
        return ''
    s = str(s).strip()
    return s.zfill(4) if s.isdigit() and s != '' else s

# --- Encoder/Decoder Classes ---
class SimpleXOREncoderDecoder:
    """Simple XOR-based encoder/decoder for ID obfuscation"""
    def __init__(self, key: str):
        self.key = key

    def encode(self, text: str) -> int:
        bytes_text = text.encode('utf-8')
        bytes_key = self.key.encode('utf-8')
        xored = bytes([b ^ bytes_key[i % len(bytes_key)] for i, b in enumerate(bytes_text)])
        return int.from_bytes(xored, byteorder='big')

    def decode(self, bigint_val: int) -> str:
        if bigint_val == 0:
            return ""
        xored_bytes = bigint_val.to_bytes((bigint_val.bit_length() + 7) // 8, byteorder='big')
        bytes_key = self.key.encode('utf-8')
        decoded_bytes = bytes([b ^ bytes_key[i % len(bytes_key)] for i, b in enumerate(xored_bytes)])
        return decoded_bytes.decode('utf-8', errors='ignore')

class BaseEncoderDecoder:
    """Base-N encoder/decoder for numeric IDs with character validation"""
    def __init__(self, key: str):
        self.key = key
        self.charset = "0123456789_ "
        self.base = len(self.charset)
    
    def encode(self, text: str) -> int:
        encoded = 0
        for char in text:
            if char not in self.charset:
                raise ValueError(f"Invalid character: {char}")
            encoded = encoded * self.base + self.charset.index(char)
        key_num = sum(ord(c) for c in self.key)
        return encoded ^ key_num
    
    def decode(self, bigint_val: int) -> str:
        key_num = sum(ord(c) for c in self.key)
        encoded = bigint_val ^ key_num
        
        if encoded == 0:
            return self.charset[0]
            
        chars = []
        while encoded > 0:
            encoded, remainder = divmod(encoded, self.base)
            chars.append(self.charset[remainder])
        
        return ''.join(reversed(chars))

# Create encoders with secure keys
xor_encoder = SimpleXOREncoderDecoder("mysecretkey")
base_encoder = BaseEncoderDecoder("mysecretkey")

def encode_id_hybrid(text):
    """Hybrid encoder that tries base encoder first, falls back to XOR"""
    if pd.isnull(text) or text == '':
        return xor_encoder.encode('')
    text = str(text)
    try:
        return base_encoder.encode(text)
    except ValueError:
        logging.info(f"Fallback to XOR encoder for '{text}'")
        return xor_encoder.encode(text)

def decode_id_hybrid(encoded_val, original_text):
    """Hybrid decoder that attempts both decoding methods"""
    text = str(original_text) if original_text is not None else ''
    base_possible = all(c in base_encoder.charset for c in text)
    if base_possible:
        try:
            return base_encoder.decode(encoded_val)
        except Exception:
            pass
    try:
        return xor_encoder.decode(encoded_val)
    except Exception:
        return None

def encode_decode_id_columns(df):
    """Encode ID columns and validate round-trip decoding"""
    df['encoded_id'] = df['id'].apply(encode_id_hybrid)
    df['decoded_id'] = df.apply(lambda row: decode_id_hybrid(row['encoded_id'], row['id']), axis=1)
    df['decoded_id'] = df['decoded_id'].fillna('').astype(str).apply(lambda x: x if x in ('', '00') else x.zfill(3))
    df['id_str'] = df['id'].fillna('').astype(str).apply(lambda x: x.zfill(3) if x else x)
    df['match'] = df['id_str'] == df['decoded_id']
    df.drop(columns=['id_str'], inplace=True)
    return df

def encode_location_id(text_id, pad_len=4):
    """Encode location ID with padding"""
    if pd.isnull(text_id) or str(text_id).strip() == '':
        return None
    
    text_clean = str(text_id).strip()
    if pad_len == 3:
        text_padded = pad3(text_clean)
    elif pad_len == 4:
        text_padded = pad4(text_clean)
    else:
        text_padded = text_clean
    
    return encode_id_hybrid(text_padded)

def encode_decode_text_id(df, source_col, pad_len):
    """
    Generic function to encode/decode text IDs with padding validation
    
    Args:
        df: DataFrame containing the column to encode
        source_col: Name of the column to encode
        pad_len: Padding length (3 for products, 4 for locations/suppliers)
    """
    # Preserve original text id
    df[f'{source_col}_text'] = df[source_col].fillna('').astype(str).str.strip()
    
    # Pad normalized text
    if pad_len == 3:
        df[f'{source_col}_text_pad'] = df[f'{source_col}_text'].apply(lambda s: pad3(s) if s not in ('', '00') else s)
    elif pad_len == 4:
        df[f'{source_col}_text_pad'] = df[f'{source_col}_text'].apply(lambda s: pad4(s) if s not in ('', '00') else s)
    else:
        df[f'{source_col}_text_pad'] = df[f'{source_col}_text']
    
    # Encode
    df[f'encoded_{source_col}'] = df[f'{source_col}_text_pad'].apply(encode_id_hybrid)
    
    # Decode for validation
    df[f'decoded_{source_col}_text'] = df.apply(
        lambda r: decode_id_hybrid(r[f'encoded_{source_col}'], r[f'{source_col}_text_pad']), 
        axis=1
    )
    
    # Apply padding to decoded text
    if pad_len == 3:
        df[f'decoded_{source_col}_text'] = df[f'decoded_{source_col}_text'].fillna('').astype(str).str.strip().apply(
            lambda s: pad3(s) if s not in ('', '00') else s
        )
    elif pad_len == 4:
        df[f'decoded_{source_col}_text'] = df[f'decoded_{source_col}_text'].fillna('').astype(str).str.strip().apply(
            lambda s: pad4(s) if s not in ('', '00') else s
        )
    
    # Match flag for validation
    df[f'{source_col}_match'] = df[f'{source_col}_text_pad'] == df[f'decoded_{source_col}_text']
    
    # Final numeric id (BIGINT)
    df[source_col] = pd.to_numeric(df[f'encoded_{source_col}'], errors='coerce').astype('Int64')
    
    return df

def encoding_report(df, col1_name='product_id', col2_name='location_id'):
    """
    Generic encoding validation report for any two columns
    
    Args:
        df: DataFrame with encoded columns
        col1_name: First column name for reporting
        col2_name: Second column name for reporting
    """
    # Column 1 report
    col1_total = int((df[f'{col1_name}_text_pad'].astype(str).str.strip() != '').sum())
    col1_ok = int(df[f'{col1_name}_match'].sum())
    logging.info(f"[ENCODING CHECK] {col1_name.title()} IDs matched: {col1_ok}/{col1_total} ({(col1_ok/col1_total*100 if col1_total else 100):.2f}%)")
    
    if col1_total - col1_ok > 0:
        logging.warning(f"{col1_name.title()} mismatches sample:\n" + 
                       df.loc[(df[f'{col1_name}_text_pad'].astype(str).str.strip() != '') & ~df[f'{col1_name}_match'],
                             [f'{col1_name}_text', f'{col1_name}_text_pad', f'encoded_{col1_name}', f'decoded_{col1_name}_text']].head(10).to_string(index=False))
    
    # Column 2 report
    col2_total = int((df[f'{col2_name}_text_pad'].astype(str).str.strip() != '').sum())
    col2_ok = int(df[f'{col2_name}_match'].sum())
    logging.info(f"[ENCODING CHECK] {col2_name.title()} IDs matched: {col2_ok}/{col2_total} ({(col2_ok/col2_total*100 if col2_total else 100):.2f}%)")
    
    if col2_total - col2_ok > 0:
        logging.warning(f"{col2_name.title()} mismatches sample:\n" + 
                       df.loc[(df[f'{col2_name}_text_pad'].astype(str).str.strip() != '') & ~df[f'{col2_name}_match'],
                             [f'{col2_name}_text', f'{col2_name}_text_pad', f'encoded_{col2_name}', f'decoded_{col2_name}_text']].head(10).to_string(index=False))

def norm_plant_id(x):
    """
    Normalize plant ID by converting to string, handling floats, and padding to 4 digits
    
    Args:
        x: Input plant ID (can be string, int, float, etc.)
    
    Returns:
        str: Normalized 4-digit plant ID string
    """
    if pd.isna(x) or x is None:
        return ''
    s = str(x).strip()
    try:
        # Handle float values that represent integers (e.g., 123.0 -> 123)
        if '.' in s and float(s).is_integer():
            s = str(int(float(s)))
    except Exception:
        pass
    return pad4(s)

# Constants
FORMS_FOLDER = './forms'
SCHEMA = 'control_tower'

# Pipeline configuration
PIPELINE_CONFIG = {
    'max_retries': 3,
    'retry_delay': 5,
    'chunk_size': 10000,
    'timeout': 300
}

def validate_environment():
    """Validate that all required environment variables are set"""
    required_vars = ['DB_USER', 'DB_PASSWORD', 'DB_HOST', 'DB_PORT', 'DB_NAME']
    missing_vars = [var for var in required_vars if not os.getenv(var)]
    
    if missing_vars:
        logging.warning(f"Missing environment variables: {missing_vars}")
        logging.warning("Using fallback values from utils.py")
    else:
        logging.info("All required environment variables are set")
    
    # Check Azure connection string
    if not os.getenv('AZURE_CONNECTION_STRING'):
        logging.warning("AZURE_CONNECTION_STRING not set, using fallback")
    
    return len(missing_vars) == 0

def get_pipeline_config():
    """Get pipeline configuration with environment overrides"""
    config = PIPELINE_CONFIG.copy()
    
    # Allow environment overrides
    if os.getenv('PIPELINE_MAX_RETRIES'):
        config['max_retries'] = int(os.getenv('PIPELINE_MAX_RETRIES'))
    if os.getenv('PIPELINE_CHUNK_SIZE'):
        config['chunk_size'] = int(os.getenv('PIPELINE_CHUNK_SIZE'))
    
    return config

# Initialize environment validation on import
if __name__ != "__main__":
    validate_environment()