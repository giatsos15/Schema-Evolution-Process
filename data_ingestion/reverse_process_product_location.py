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

def reverse_process_product_location():
    """Reverse decode product_location data from PostgreSQL to target database"""
    
    # Get configuration
    config = get_reverse_config()
    batch_size = config['batch_size']
    
    # Get database engine
    engine = get_target_db_engine()
    
    try:
        logging.info("STARTING PRODUCT_LOCATION REVERSE PROCESSING")
        logging.info("=" * 80)

        # Load product_location data
        logging.info("STEP 1: Loading product_location data...")
        parquet_path = get_parquet_path('product_location')
        
        product_location_df = pd.read_parquet(
            parquet_path, 
            columns=['location_id', 'product_id', 'holding_cost', 'location_processing_time', 'unit_of_measure']
        )
        
        logging.info(f"Sample data:\n{product_location_df.head(10).to_string()}")
        logging.info(f"Original product_location shape: {product_location_df.shape}")

        # Decode the IDs
        logging.info("STEP 2: Decoding product and location IDs...")
        product_location_df = decode_dataframe_ids(product_location_df, [
            {'column': 'product_id', 'pad_length': 3},
            {'column': 'location_id', 'pad_length': 4}
        ])
        
        # Display decoding samples
        display_decoding_sample(product_location_df, 'product_id', 'product_id_decoded')
        display_decoding_sample(product_location_df, 'location_id', 'location_id_decoded')
        validate_decoding_quality(product_location_df, [
            {'column': 'product_id', 'pad_length': 3},
            {'column': 'location_id', 'pad_length': 4}
        ])
        
        # Create composite ID for matching
        logging.info("STEP 3: Creating composite keys...")
        product_location_df['product_location_id'] = (
            product_location_df['product_id_decoded'].astype(str) + '_' + 
            product_location_df['location_id_decoded'].astype(str)
        )

        with engine.begin() as conn:
            # Fetch current product_location data
            logging.info("STEP 4: Fetching target database data...")
            df_target = fetch_target_df(conn, "SELECT Product_Location_ID FROM dbo.PRODUCT_LOCATION")
            logging.info(f"Target database records: {len(df_target)}")

            # Merge with decoded data
            logging.info("STEP 5: Merging data...")
            df_joined = pd.merge(
                df_target,
                product_location_df,
                left_on='Product_Location_ID',
                right_on='product_location_id',
                how='inner'
            )
            
            logging.info(f"After merge - matched records: {len(df_joined)}")

            # Data quality check
            logging.info("STEP 6: Data quality check...")
            null_counts = df_joined[['holding_cost', 'location_processing_time', 'unit_of_measure']].isnull().sum()
            logging.info("Null value counts:")
            for col, count in null_counts.items():
                logging.info(f"   {col}: {count} nulls")

            # Prepare update data
            logging.info("STEP 7: Update preparation...")
            logging.info(f"Total rows to update: {len(df_joined)}")
            
            update_data = []
            for _, row in df_joined.iterrows():
                unit_of_measure = row['unit_of_measure'] if pd.notna(row['unit_of_measure']) else None
                holding_cost = row['holding_cost'] if pd.notna(row['holding_cost']) else None
                location_processing_time = row['location_processing_time'] if pd.notna(row['location_processing_time']) else None
                
                update_data.append({
                    'unit_of_measure': unit_of_measure, 
                    'holding_cost': holding_cost,
                    'location_processing_time': location_processing_time,
                    'product_location_id': row['Product_Location_ID']  
                })

            # Execute batch update
            if update_data:
                logging.info("STEP 8: Executing update...")
                update_sql = """
                    UPDATE dbo.PRODUCT_LOCATION 
                    SET Location_Processing_Time_UoM = :unit_of_measure,
                        Holding_Cost = :holding_cost,
                        Location_Processing_Time = :location_processing_time
                    WHERE Product_Location_ID = :product_location_id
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
                                logging.error(f"      Failed to update Product_Location_ID {record['product_location_id']}: {ind_error}")
                                continue
                        
                        successful_updates += individual_success
                        failed_updates += (len(batch) - individual_success)
                
                logging.info(f"SUCCESS: Updated {successful_updates} records, Failed: {failed_updates}")
                
                if failed_updates > 0:
                    logging.warning(f"⚠️  {failed_updates} records failed to update")
            else:
                logging.info("No records to update")

        logging.info("Product_Location reverse processing completed successfully!")
        logging.info("=" * 80)
        return True
        
    except Exception as e:
        logging.error(f"❌ Product_Location processing failed: {e}")
        return False
    finally:
        engine.dispose()

if __name__ == "__main__":
    reverse_process_product_location()