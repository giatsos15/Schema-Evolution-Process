import os
import pandas as pd
import numpy as np
import logging
from datetime import datetime

def setup_logging():
    """Set up logging configuration"""
    # Create logs directory if it doesn't exist
    logs_dir = os.path.join(os.getcwd(), 'logs')
    os.makedirs(logs_dir, exist_ok=True)
    
    # Create log filename with timestamp
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_filename = os.path.join(logs_dir, f'forms_conversion_{timestamp}.log')
    
    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler(log_filename),
            logging.StreamHandler()  # Also print to console
        ]
    )
    
    return logging.getLogger(__name__)

def handle_data_type_issues(df, logger):
    """Handle data type conversion issues in DataFrame"""
    try:
        # Create a copy to avoid modifying the original during iteration
        df_fixed = df.copy()
        
        # Try to identify and fix problematic columns
        for column in df_fixed.columns:
            # Check if column has mixed data types or problematic characters
            if df_fixed[column].dtype == 'object':
                # Try to identify if this is supposed to be numeric but has special characters
                sample_values = df_fixed[column].dropna().head(10)
                if not sample_values.empty:
                    # Check if values contain asterisks or other non-numeric characters in numeric-looking columns
                    if any(sample_values.astype(str).str.contains(r'[*]', na=False)):
                        logger.warning(f"Column '{column}' contains '*' characters - converting to string")
                        df_fixed[column] = df_fixed[column].astype(str)
                    else:
                        # Try to convert to numeric, coercing errors to NaN
                        converted = pd.to_numeric(df_fixed[column], errors='coerce')
                        if not converted.isna().all():  # If at least some values converted successfully
                            # Check how many values failed to convert
                            failed_count = converted.isna().sum()
                            total_count = len(converted)
                            if failed_count > 0:
                                logger.warning(f"Column '{column}': {failed_count}/{total_count} values couldn't be converted to numeric, keeping as string")
                                df_fixed[column] = df_fixed[column].astype(str)
                            else:
                                df_fixed[column] = converted
        return df_fixed
    except Exception as e:
        logger.warning(f"Error in data type handling: {str(e)}. Using original dataframe.")
        return df

def convert_forms_excel_to_parquet():
    # Set up logging
    logger = setup_logging()
    
    # Get the current working directory
    current_directory = os.getcwd()
    
    # Define the forms folder path
    forms_folder = os.path.join(current_directory, 'data_ingestion_sap_stavros/forms')
    
    logger.info("Starting Excel to Parquet conversion process")
    logger.info(f"Current directory: {current_directory}")
    logger.info(f"Forms folder: {forms_folder}")
    
    # Check if forms folder exists
    if not os.path.exists(forms_folder):
        logger.error(f"Forms folder not found: {forms_folder}")
        logger.error("Please create a 'forms' folder and place Excel files in it")
        return
    
    # Get all Excel files in the forms folder
    excel_files = [f for f in os.listdir(forms_folder) if f.endswith('.xlsx')]
    
    if not excel_files:
        logger.warning("No Excel files found in the forms folder")
        return
    
    logger.info(f"Found {len(excel_files)} Excel files to process: {excel_files}")
    
    # Statistics tracking
    stats = {
        'total_files': len(excel_files),
        'successful_conversions': 0,
        'failed_conversions': 0,
        'successful_files': [],
        'failed_files': [],
        'files_with_warnings': [],
        'start_time': datetime.now(),
        'engine_stats': {'pyarrow': 0, 'fastparquet': 0, 'string_fallback': 0}
    }
    
    # Process each Excel file
    for excel_file in excel_files:
        file_processed_successfully = False
        file_warnings = []
        
        try:
            # Construct full file paths
            excel_file_path = os.path.join(forms_folder, excel_file)
            
            logger.info(f"Processing: {excel_file}")
            
            # Check if file exists and is accessible
            if not os.path.isfile(excel_file_path):
                logger.warning(f"File not found or not accessible: {excel_file_path}")
                stats['failed_conversions'] += 1
                stats['failed_files'].append((excel_file, "File not found or inaccessible"))
                continue
            
            # Read the 'Data' sheet from the Excel file
            logger.info(f"Reading 'Data' sheet from: {excel_file}")
            df = pd.read_excel(excel_file_path, sheet_name='Data')
            
            # Log basic info about the dataframe
            logger.info(f"Successfully loaded {excel_file}: {len(df)} rows, {len(df.columns)} columns")
            
            # Log column information
            logger.info(f"Columns in {excel_file}: {list(df.columns)}")
            logger.info(f"Data types in {excel_file}:")
            for col in df.columns:
                logger.info(f"  - {col}: {df[col].dtype}")
            
            # Handle data type issues before conversion
            logger.info(f"Checking for data type issues in {excel_file}")
            df_fixed = handle_data_type_issues(df, logger)
            
            # Create parquet filename (same name but with .parquet extension)
            parquet_filename = os.path.splitext(excel_file)[0] + '.parquet'
            parquet_file_path = os.path.join(forms_folder, parquet_filename)
            
            # Save as parquet file with different engines if needed
            conversion_method = None
            try:
                logger.info(f"Attempting to save as parquet: {parquet_filename}")
                df_fixed.to_parquet(parquet_file_path, index=False, engine='pyarrow')
                logger.info(f"✓ Successfully converted using pyarrow: {excel_file} -> {parquet_filename}")
                conversion_method = 'pyarrow'
                stats['engine_stats']['pyarrow'] += 1
                
            except Exception as parquet_error:
                logger.warning(f"PyArrow failed for {excel_file}: {str(parquet_error)}. Trying fastparquet...")
                try:
                    df_fixed.to_parquet(parquet_file_path, index=False, engine='fastparquet')
                    logger.info(f"✓ Successfully converted using fastparquet: {excel_file} -> {parquet_filename}")
                    conversion_method = 'fastparquet'
                    stats['engine_stats']['fastparquet'] += 1
                    file_warnings.append(f"Used fastparquet engine due to pyarrow failure")
                    
                except Exception as fastparquet_error:
                    logger.warning(f"Fastparquet also failed for {excel_file}: {str(fastparquet_error)}. Trying with string conversion...")
                    # Last resort: convert everything to string
                    df_string = df_fixed.astype(str)
                    df_string.to_parquet(parquet_file_path, index=False)
                    logger.info(f"✓ Successfully converted with string conversion: {excel_file} -> {parquet_filename}")
                    conversion_method = 'string_fallback'
                    stats['engine_stats']['string_fallback'] += 1
                    file_warnings.append(f"Used string conversion fallback due to engine failures")
            
            stats['successful_conversions'] += 1
            stats['successful_files'].append((excel_file, conversion_method, file_warnings))
            file_processed_successfully = True
            
            if file_warnings:
                stats['files_with_warnings'].append(excel_file)
            
        except KeyError as e:
            error_msg = f"Sheet 'Data' not found: {str(e)}"
            logger.error(f"❌ {error_msg}")
            stats['failed_conversions'] += 1
            stats['failed_files'].append((excel_file, error_msg))
        except PermissionError as e:
            error_msg = f"Permission error: {str(e)}"
            logger.error(f"❌ {error_msg}")
            stats['failed_conversions'] += 1
            stats['failed_files'].append((excel_file, error_msg))
        except Exception as e:
            error_msg = f"Unexpected error: {str(e)}"
            logger.error(f"❌ {error_msg}")
            stats['failed_conversions'] += 1
            stats['failed_files'].append((excel_file, error_msg))
    
    # Calculate processing time
    stats['end_time'] = datetime.now()
    stats['processing_time'] = stats['end_time'] - stats['start_time']
    
    # Summary log with detailed statistics
    logger.info("=" * 70)
    logger.info("CONVERSION SUMMARY AND STATISTICS")
    logger.info("=" * 70)
    
    # Basic statistics
    success_rate = (stats['successful_conversions'] / stats['total_files']) * 100
    logger.info(f"📊 BASIC STATISTICS:")
    logger.info(f"   Total files processed: {stats['total_files']}")
    logger.info(f"   ✅ Successful conversions: {stats['successful_conversions']}")
    logger.info(f"   ❌ Failed conversions: {stats['failed_conversions']}")
    logger.info(f"   📈 Success rate: {success_rate:.1f}%")
    logger.info(f"   ⏱️  Processing time: {stats['processing_time']}")
    
    # Engine statistics
    logger.info(f"🔧 ENGINE STATISTICS:")
    for engine, count in stats['engine_stats'].items():
        if count > 0:
            percentage = (count / stats['successful_conversions']) * 100 if stats['successful_conversions'] > 0 else 0
            logger.info(f"   {engine}: {count} files ({percentage:.1f}%)")
    
    # Successful files details
    if stats['successful_files']:
        logger.info(f"✅ SUCCESSFULLY CONVERTED FILES ({len(stats['successful_files'])}):")
        for file_name, engine, warnings in stats['successful_files']:
            warning_text = " [with warnings]" if warnings else ""
            logger.info(f"   ✓ {file_name} → {file_name.replace('.xlsx', '.parquet')} (using {engine}){warning_text}")
    
    # Files with warnings
    if stats['files_with_warnings']:
        logger.info(f"⚠️  FILES WITH WARNINGS ({len(stats['files_with_warnings'])}):")
        for file_name in stats['files_with_warnings']:
            # Find the specific warnings for this file
            for success_file, engine, warnings in stats['successful_files']:
                if success_file == file_name and warnings:
                    logger.info(f"   ⚠️  {file_name}:")
                    for warning in warnings:
                        logger.info(f"      - {warning}")
    
    # Failed files details
    if stats['failed_files']:
        logger.info(f"❌ FAILED CONVERSIONS ({len(stats['failed_files'])}):")
        for file_name, error_reason in stats['failed_files']:
            logger.info(f"   ❌ {file_name}: {error_reason}")
    
    # Final status
    logger.info("=" * 70)
    if stats['successful_conversions'] == stats['total_files']:
        logger.info("🎉 SUCCESS: All files converted successfully!")
    elif stats['successful_conversions'] > 0:
        logger.info(f"⚠️  PARTIAL SUCCESS: {stats['successful_conversions']}/{stats['total_files']} files converted")
    else:
        logger.error("💥 FAILURE: No files were converted successfully")
    
    logger.info("Check the log file for detailed information")

# Run the function
if __name__ == "__main__":
    convert_forms_excel_to_parquet()