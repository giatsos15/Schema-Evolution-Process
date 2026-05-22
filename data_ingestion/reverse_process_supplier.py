import pandas as pd
import logging
from sqlalchemy import text
from reverse_decode_utils import (
    decode_dataframe_ids, 
    display_decoding_sample, 
    validate_decoding_quality,
    get_target_db_engine,
    fetch_target_df,
    get_reverse_config,
    get_parquet_path
)

def reverse_process_supplier():
    """Reverse decode supplier data from PostgreSQL to target database"""
    
    # Get configuration
    config = get_reverse_config()
    batch_size = config['batch_size']
    
    # Get database engine
    engine = get_target_db_engine()
    
    try:
        logging.info("STARTING SUPPLIER REVERSE PROCESSING")
        logging.info("=" * 80)

        # Load supplier data
        logging.info("STEP 1: Loading supplier data...")
        parquet_path = get_parquet_path('supplier')
        
        supplier_df = pd.read_parquet(
            parquet_path, 
            columns=['id', 'name', 'average_lead_time', 'unit_of_measure']
        )
        
        logging.info(f"Sample data:\n{supplier_df.head(10).to_string()}")
        logging.info(f"Original supplier shape: {supplier_df.shape}")

        # Decode the IDs
        logging.info("STEP 2: Decoding supplier IDs...")
        supplier_df = decode_dataframe_ids(supplier_df, [
            {'column': 'id', 'pad_length': 4}  # Assuming supplier IDs are 4-digit like locations
        ])
        
        # Display decoding samples
        display_decoding_sample(supplier_df, 'id', 'id_decoded')
        validate_decoding_quality(supplier_df, [{'column': 'id', 'pad_length': 4}])

        with engine.begin() as conn:
            # Fetch current supplier data
            logging.info("STEP 3: Fetching target database data...")
            df_target = fetch_target_df(conn, "SELECT Supplier_ID FROM dbo.SUPPLIER")
            logging.info(f"Target database records: {len(df_target)}")

            # Merge with decoded data
            logging.info("STEP 4: Merging data...")
            df_joined = pd.merge(
                df_target,
                supplier_df,
                left_on='Supplier_ID',
                right_on='id_decoded',
                how='inner'
            )
            
            logging.info(f"After merge - matched records: {len(df_joined)}")

            # Data quality check
            logging.info("STEP 5: Data quality check...")
            null_counts = df_joined[['average_lead_time', 'unit_of_measure']].isnull().sum()
            logging.info("Null value counts:")
            for col, count in null_counts.items():
                logging.info(f"   {col}: {count} nulls")

            # Prepare update data
            logging.info("STEP 6: Update preparation...")
            logging.info(f"Total rows to update: {len(df_joined)}")
            
            update_data = []
            for _, row in df_joined.iterrows():
                unit_of_measure = row['unit_of_measure'] if pd.notna(row['unit_of_measure']) else None
                average_lead_time = row['average_lead_time'] if pd.notna(row['average_lead_time']) else None
                
                update_data.append({
                    'unit_of_measure': unit_of_measure, 
                    'average_lead_time': average_lead_time,
                    'supplier_id': row['Supplier_ID']  
                })

            # Execute batch update
            if update_data:
                logging.info("STEP 7: Executing update...")
                update_sql = """
                    UPDATE dbo.SUPPLIER 
                    SET Supplier_Avg_Lead_Time_UoM = :unit_of_measure,
                        Supplier_Avg_Lead_Time = :average_lead_time
                    WHERE Supplier_ID = :supplier_id
                """
                
                # Batch update with error handling
                total_batches = (len(update_data) + batch_size - 1) // batch_size
                successful_updates = 0
                failed_updates = 0
                
                for batch_num in range(total_batches):
                    start_idx = batch_num * batch_size
                    end_idx = min(start_idx + batch_size, len(update_data))
                    batch = update_data[start_idx:end_idx]
                    
                    logging.info(f"   Processing batch {batch_num + 1}/{total_batches} ({len(batch)} records)")
                    
                    try:
                        # Execute batch update
                        result = conn.execute(text(update_sql), batch)
                        successful_updates += len(batch)
                        logging.info(f"   ✅ Batch {batch_num + 1} completed successfully")
                        
                    except Exception as e:
                        logging.error(f"   ❌ Batch {batch_num + 1} failed: {e}")
                        failed_updates += len(batch)
                        
                        # Fallback: try individual updates for failed batch
                        logging.info(f"   Attempting individual updates for failed batch...")
                        individual_success = 0
                        for record in batch:
                            try:
                                conn.execute(text(update_sql), record)
                                individual_success += 1
                            except Exception as ind_error:
                                logging.error(f"      Failed to update Supplier_ID {record['supplier_id']}: {ind_error}")
                                continue
                        
                        successful_updates += individual_success
                        failed_updates += (len(batch) - individual_success)
                
                logging.info(f"SUCCESS: Updated {successful_updates} records, Failed: {failed_updates}")
                
                if failed_updates > 0:
                    logging.warning(f"⚠️  {failed_updates} records failed to update")
                    
                # Print update summary
                logging.info("📊 UPDATE SUMMARY:")
                logging.info(f"   Average Lead Time values updated: {df_joined['average_lead_time'].notna().sum()}")
                logging.info(f"   Unit of Measure values updated: {df_joined['unit_of_measure'].notna().sum()}")
            else:
                logging.info("No records to update")

        logging.info("✅ Supplier reverse processing completed successfully!")
        logging.info("=" * 80)
        return True
        
    except Exception as e:
        logging.error(f"❌ Supplier processing failed: {e}")
        return False
    finally:
        engine.dispose()

if __name__ == "__main__":
    reverse_process_supplier()