import os
import re
import sys
from datetime import datetime
from azure.storage.blob import BlobServiceClient



def sanitize_blob_name(blob_name, default='blob'):
    """Sanitizes a blob name (single segment) to be Azure Blob Storage compatible."""
    if blob_name is None:
        return default
    blob_name = str(blob_name)
    # Remove all invalid chars per Azure Rules
    invalid_chars = r'<>:"/\\|?*'
    for char in invalid_chars:
        blob_name = blob_name.replace(char, '_')
    # Remove leading/trailing spaces and dots
    blob_name = blob_name.strip(' .')
    # Remove consecutive slashes/dots (but Azure only enforces for paths, not names)
    blob_name = re.sub(r'\.{2,}', '.', blob_name)
    blob_name = re.sub(r'_{2,}', '_', blob_name)
    # Azure does not allow empty names
    if not blob_name:
        blob_name = default
    return blob_name

def sanitize_blob_path(path, default_dir='data', default_file='file'):
    """Sanitizes a full blob path (dir/name) to be Azure Storage compatible. Returns (dir, name)."""
    if not path:
        return default_dir, default_file
    if '/' not in path:
        return default_dir, sanitize_blob_name(path, default_file)
    parts = path.split('/')
    dir_part = sanitize_blob_name('/'.join(parts[:-1]), default_dir)
    file_part = sanitize_blob_name(parts[-1], default_file)
    # Remove duplicate slashes, double dots
    dir_part = re.sub(r'/{2,}', '/', dir_part)
    dir_part = re.sub(r'\.{2,}', '.', dir_part)
    return dir_part, file_part


azure_connection_string = os.environ.get('AZURE_CONNECTION_STRING', None)
container_name = os.environ.get('CONTAINER_NAME', None)
print(f"DEBUG: AZURE_CONNECTION_STRING value: '{azure_connection_string}'", file=sys.stderr)
print(f"DEBUG: CONTAINER_NAME value: '{container_name}'", file=sys.stderr)
if not azure_connection_string or not container_name:
    print("FATAL: Missing required environment variables (AZURE_CONNECTION_STRING, CONTAINER_NAME)", file=sys.stderr)
    sys.exit(1)
blob_service_client = BlobServiceClient.from_connection_string(azure_connection_string)
container_client = blob_service_client.get_container_client(container_name)



def upload_file_to_storage(file_bytes, file_name, blob_dir, archive_prefix=None):
    """Uploads file_bytes as a blob to Storage, safely archiving old versions if needed."""
    if not file_bytes:
        raise ValueError("No file_bytes provided")
    if not file_name:
        print("WARNING: Uploading with empty file_name, will use 'file'", file=sys.stderr)
        file_name = 'file'
    if not blob_dir:
        print("WARNING: Uploading to empty blob_dir, will use 'data'", file=sys.stderr)
        blob_dir = 'data'
    if archive_prefix is None:
        archive_prefix = 'archive'

    # Sanitize all parts and test printing the actual value seen by Azure
    blob_dir = sanitize_blob_name(blob_dir, 'data')
    file_name = sanitize_blob_name(file_name, 'file')
    archive_prefix = sanitize_blob_name(archive_prefix, 'archive')
    blob_path = f"{blob_dir}/{file_name}"

    # Debug: Print the actual blob_path and file_bytes before upload
    print(f"DEBUG: FILE_BYTES TYPE: {type(file_bytes)}", file=sys.stderr)
    print(f"DEBUG: FILE_BYTES CONTENT (first 100 bytes): {file_bytes[:100]}", file=sys.stderr)
    print(f"DEBUG: blob_path TYPE: {type(blob_path)}", file=sys.stderr)
    print(f"DEBUG: RAW blob_path VALUE: '{blob_path}'", file=sys.stderr)
    print(f"DEBUG: SANITIZED blob_dir={blob_dir}, file_name={file_name}", file=sys.stderr)

    # Extra cleaning on blob_path to catch invisible or special characters
    blob_path_clean = str(blob_path)
    blob_path_clean = re.sub(r'[^\x20-\x7E]', '_', blob_path_clean)  # Replace non-ASCII, control, etc.
    blob_path_clean = blob_path_clean.strip()
    print(f"DEBUG: CLEANED blob_path: '{blob_path_clean}'", file=sys.stderr)

    # List existing blobs for archive logic
    try:
        existing = [b.name for b in container_client.list_blobs(name_starts_with=blob_dir + "/")]
        print(f"DEBUG: Found {len(existing)} blobs under {blob_dir}/", file=sys.stderr)
    except Exception as e:
        print(f"ERROR: Failed to list blobs for {blob_dir}/: {str(e)}", file=sys.stderr)
        existing = []

    # Archive if needed
    if blob_path in existing:
        now = datetime.now().strftime("%Y%m%d_%H%M%S")
        archive_path = f"{blob_dir}/archive/{archive_prefix}_{now}/{file_name}"
        print(f"DEBUG: Archiving previous blob at {archive_path}", file=sys.stderr)
        source_blob = container_client.get_blob_client(blob_path)
        dest_blob = container_client.get_blob_client(archive_path)
        try:
            dest_blob.start_copy_from_url(source_blob.url)
            source_blob.delete_blob()
            print(f"DEBUG: Archived {blob_path} to {archive_path}", file=sys.stderr)
        except Exception as e:
            print(f"ERROR: Archive failed for {blob_path}: {str(e)}", file=sys.stderr)

    # Upload the final blob (using the cleaned path)
    try:
        container_client.upload_blob(name=blob_path_clean, data=file_bytes, overwrite=True)
        print(f"SUCCESS: Uploaded to {blob_path_clean}", file=sys.stderr)
    except Exception as e:
        print(f"FATAL: Failed to upload {blob_path_clean}: {str(e)}", file=sys.stderr)
        print(f"FATAL: Additional encoding info: {type(e), e}", file=sys.stderr)
        print(f"FATAL: The actual blob path passed to upload_blob: '{blob_path_clean}'", file=sys.stderr)
        print(f"FATAL: Example of raw file_bytes: {file_bytes[:100]}", file=sys.stderr)
        raise

def upload_sql_script_to_storage(sql_content, script_name, blob_dir="Sql_Scripts", archive_prefix=None):
    """Uploads SQL script as blob to Azure Storage, optionally under archive."""
    if not sql_content:
        raise ValueError("No SQL content provided")
    if not script_name:
        print("WARNING: Uploading SQL with empty script_name", file=sys.stderr)
        script_name = 'script'
    if not blob_dir:
        print("WARNING: Uploading to empty blob_dir", file=sys.stderr)
        blob_dir = 'Sql_Scripts'
    if archive_prefix is None:
        archive_prefix = 'archive'
    
    # Sanitize all parts
    blob_dir = sanitize_blob_name(blob_dir, 'Sql_Scripts')
    script_name = sanitize_blob_name(script_name, 'script')
    archive_prefix = sanitize_blob_name(archive_prefix, 'archive')
    if archive_prefix:
        now = datetime.now().strftime("%Y%m%d_%H%M%S")
        blob_path = f"{blob_dir}/archive/{archive_prefix}_{now}/{script_name}"
    else:
        blob_path = f"{blob_dir}/{script_name}"
    print(f"DEBUG: SANITIZED SQL upload: {blob_path}", file=sys.stderr)
    
    file_bytes = sql_content.encode('utf-8-sig')
    try:
        container_client.upload_blob(name=blob_path, data=file_bytes, overwrite=True)
        print(f"SUCCESS: SQL uploaded to {blob_path}", file=sys.stderr)
    except Exception as e:
        print(f"FATAL: Failed to upload SQL {blob_path}: {str(e)}", file=sys.stderr)
        raise

def get_blob_text(blob_path):
    """Returns text content of a blob."""
    blob_client = container_client.get_blob_client(blob_path)
    try:
        data = blob_client.download_blob().readall()
        return data.decode('utf-8-sig')
    except Exception as e:
        print(f"ERROR: Failed to download {blob_path}: {str(e)}", file=sys.stderr)
        raise

def get_blob_bytes(blob_path):
    """Returns bytes content of a blob."""
    blob_client = container_client.get_blob_client(blob_path)
    try:
        return blob_client.download_blob().readall()
    except Exception as e:
        print(f"ERROR: Failed to download bytes from {blob_path}: {str(e)}", file=sys.stderr)
        raise


if __name__ == "__main__":
    # Test sanitize
    tests = [
        None, '', ' ', '   ', 'a b c',
        'a<b:c>d?e*f/g/h', 'a/b/c/d', 'a/.///b/../c',
        'schemas', 'Differences_20250722.csv', 'script.sql'
    ]
    for test in tests:
        print(f"'{test}' -> '{sanitize_blob_name(test)}'")
    # Test path sanitize
    print(sanitize_blob_path('a/b/c'), sanitize_blob_path('a<b/c>d'), sanitize_blob_path('  '))
