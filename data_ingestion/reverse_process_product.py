import pandas as pd
import logging
from sqlalchemy import text
from reverse_decode_utils import (
    get_decoded_mapping, 
    display_decoding_sample, 
    validate_decoding_quality, 
    compare_source_target,
    get_target_db_engine,
    fetch_target_df,
    get_reverse_config
)

def reverse_process_product():
    """Reverse decode product data from PostgreSQL to target database"""
    
    # Get configuration
    config = get_reverse_config()
    batch_size = config['batch_size']
    
    # Get database engine
    engine = get_target_db_engine()
    
    try:
        logging.info("🚀 STARTING PRODUCT REVERSE PROCESSING")
        logging.info("=" * 80)

        # Get and display decoded product mapping (for criticality)
        logging.info("📦 STEP 1: Loading and decoding product data for criticality...")
        product_mapping = get_decoded_mapping('product')
        logging.info(f"📊 Product mapping shape: {product_mapping.shape}")
        logging.info(f"📊 Product mapping columns: {list(product_mapping.columns)}")
        
        display_decoding_sample(product_mapping, 'id', 'id_decoded')
        validate_decoding_quality(product_mapping, [{'column': 'id', 'pad_length': 3}])

        # Get and display decoded product group mapping (for default_lead_time and unit_of_measure)
        logging.info("📦 STEP 2: Loading and decoding product group data...")
        product_group_mapping = get_decoded_mapping('product_group')
        logging.info(f"📊 Product group mapping shape: {product_group_mapping.shape}")
        logging.info(f"📊 Product group mapping columns: {list(product_group_mapping.columns)}")
        
        display_decoding_sample(product_group_mapping, 'id', 'id_decoded')
        validate_decoding_quality(product_group_mapping, [{'column': 'id', 'pad_length': None}])

        # Apply padding to product group decoded IDs to make them 3 digits
        logging.info("📦 STEP 3: Applying padding to product group IDs...")
        product_group_mapping['id_decoded_padded'] = product_group_mapping['id_decoded'].apply(
            lambda x: str(x).zfill(3) if x and str(x).strip() else x
        )
        
        logging.info("Sample of padded product group IDs:")
        logging.info(f"\n{product_group_mapping[['id', 'id_decoded', 'id_decoded_padded']].head(10).to_string()}")

        with engine.begin() as conn:
            # Fetch current target database data
            logging.info("📦 STEP 4: Fetching target database data...")
            df_target = fetch_target_df(conn, "SELECT Product_ID, Product_Group_ID FROM dbo.PRODUCT")
            logging.info(f"📊 Target database records: {len(df_target)}")
            
            # Ensure Product_Group_ID in target is also properly formatted as 3-digit strings
            df_target['Product_Group_ID'] = df_target['Product_Group_ID'].apply(
                lambda x: str(x).zfill(3) if x and str(x).strip() else x
            )
            
            logging.info("Sample target Product_Group_IDs:")
            logging.info(f"\n{df_target[['Product_ID', 'Product_Group_ID']].head(10).to_string()}")

            # First merge: Join target with product group mapping to get default_lead_time and unit_of_measure
            logging.info("📦 STEP 5: Merging with product group data...")
            df_with_product_group = pd.merge(
                df_target,
                product_group_mapping[['id_decoded_padded', 'default_lead_time', 'unit_of_measure']].rename(
                    columns={'id_decoded_padded': 'decoded_product_group_id'}
                ),
                left_on='Product_Group_ID',
                right_on='decoded_product_group_id',
                how='inner'
            )
            
            logging.info(f"📊 After product group merge - matched records: {len(df_with_product_group)}")
            
            # Show merge results
            if len(df_with_product_group) > 0:
                logging.info("Sample merge results (product group):")
                logging.info(f"\n{df_with_product_group[['Product_ID', 'Product_Group_ID', 'decoded_product_group_id', 'default_lead_time', 'unit_of_measure']].head(10).to_string()}")

            # Second merge: Join with product mapping to get criticality
            logging.info("📦 STEP 6: Merging with product data for criticality and forecast_weight...")
            df_final = pd.merge(
                df_with_product_group,
                product_mapping[['id_decoded', 'criticality', 'forecast_weight']].rename(
                    columns={'id_decoded': 'decoded_product_id', 'forecast_weight': 'Forecast_Weight'}
                ),
                left_on='Product_ID',
                right_on='decoded_product_id',
                how='inner'
            )
            
            logging.info(f"📊 After product merge - final matched records: {len(df_final)}")
            
            # Show final merge results
            if len(df_final) > 0:
                logging.info("Sample final merge results:")
                logging.info(f"\n{df_final[['Product_ID', 'decoded_product_id', 'Product_Group_ID', 'decoded_product_group_id', 'criticality', 'default_lead_time', 'unit_of_measure']].head(10).to_string()}")

            # Data quality check
            logging.info("📦 STEP 7: Data quality check...")
            null_counts = df_final[['criticality', 'default_lead_time', 'unit_of_measure']].isnull().sum()
            logging.info("Null value counts:")
            for col, count in null_counts.items():
                logging.info(f"   {col}: {count} nulls")

            # Compare source vs target
            logging.info("📦 STEP 8: Data comparison...")
            compare_source_target(
                product_group_mapping, 
                df_final, 
                ['id_decoded_padded', 'decoded_product_group_id']
            )

            # Prepare update data
            logging.info("📦 STEP 9: Update preparation...")
            logging.info(f"📊 Total rows to update: {len(df_final)}")
            
            logging.info("Sample data to update:")
            sample_cols = ['Product_ID', 'Product_Group_ID', 'criticality', 'default_lead_time', 'unit_of_measure']
            logging.info(f"\n{df_final[sample_cols].head().to_string()}")

            update_data = []
            for _, row in df_final.iterrows():
                update_data.append({
                    'product_id': row['Product_ID'],
                    'criticality': row['criticality'] if pd.notna(row['criticality']) else '',
                    'default_lead_time': row['default_lead_time'] if pd.notna(row['default_lead_time']) else 0,
                    'unit_of_measure': row['unit_of_measure'] if pd.notna(row['unit_of_measure']) else '',
                    'forecast_weight': row['Forecast_Weight'] if pd.notna(row['Forecast_Weight']) else 0
                })

            # Execute batch update
            if update_data:
                logging.info("📦 STEP 10: Executing update...")
                update_sql = """
                    UPDATE dbo.PRODUCT 
                    SET Criticality = :criticality,
                        Lead_Time_Default = :default_lead_time,
                        Lead_Time_Default_UoM = :unit_of_measure,
                        Forecast_Weight = :forecast_weight
                    WHERE Product_ID = :product_id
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
                                logging.error(f"      Failed to update Product_ID {record['product_id']}: {ind_error}")
                                continue
                        
                        successful_updates += individual_success
                        failed_updates += (len(batch) - individual_success)
                
                logging.info(f"✅ Successfully updated {successful_updates} records, Failed: {failed_updates}")
                
                if failed_updates > 0:
                    logging.warning(f"⚠️  {failed_updates} records failed to update")
                
                # Print summary
                logging.info("📊 UPDATE SUMMARY:")
                logging.info(f"   Criticality values updated: {df_final['criticality'].notna().sum()}")
                logging.info(f"   Default Lead Time values updated: {df_final['default_lead_time'].notna().sum()}")
                logging.info(f"   Unit of Measure values updated: {df_final['unit_of_measure'].notna().sum()}")
            else:
                logging.info("No records to update")

        logging.info("🎉 Product reverse processing completed successfully!")
        logging.info("=" * 80)
        return True
        
    except Exception as e:
        logging.error(f"❌ Product processing failed: {e}")
        return False
    finally:
        engine.dispose()

if __name__ == "__main__":
    reverse_process_product()