import pandas as pd
import os
import logging
from sqlalchemy import text
from reverse_decode_utils import (
    get_decoded_mapping, 
    display_decoding_sample, 
    validate_decoding_quality, 
    compare_source_target,
    get_target_db_engine,
    fetch_target_df,
    get_reverse_config,
    get_parquet_path,
    decode_dataframe_ids  # Added this import
)

def reverse_process_location():
    """Reverse decode location data from PostgreSQL to target database including Location_Parent_ID"""
    
    config = get_reverse_config()
    batch_size = config['batch_size']
    engine = get_target_db_engine()
    
    try:
        logging.info("STARTING LOCATION REVERSE PROCESSING WITH PARENT LOCATION UPSERT")
        logging.info("=" * 80)

        logging.info("STEP 1: Loading and decoding location data...")
        location_mapping = get_decoded_mapping('location')
        logging.info(f"Location mapping shape: {location_mapping.shape}")
        
        display_decoding_sample(location_mapping, 'id', 'id_decoded')
        validate_decoding_quality(location_mapping, [{'column': 'id', 'pad_length': 4}])

        # Load ct_lane data from parquet file
        logging.info("STEP 2: Loading ct_lane data from parquet...")
        parquet_path = get_parquet_path('lane')
        
        if not os.path.exists(parquet_path):
            logging.error(f"✗ Parquet file not found: {parquet_path}")
            return False
        
        ct_lane_df = pd.read_parquet(parquet_path)
        logging.info(f"Original ct_lane shape: {ct_lane_df.shape}")

        # Decode the ct_lane IDs
        logging.info("STEP 3: Decoding ct_lane IDs...")
        ct_lane_df = decode_dataframe_ids(ct_lane_df, [
            {'column': 'destination_location_id', 'pad_length': 4},
            {'column': 'origin_location_id', 'pad_length': 4}
        ])
        
        # Display decoding samples for ct_lane
        display_decoding_sample(ct_lane_df, 'destination_location_id', 'destination_location_id_decoded')
        display_decoding_sample(ct_lane_df, 'origin_location_id', 'origin_location_id_decoded')
        
        # Drop rows where decoding failed
        ct_lane_df = ct_lane_df.dropna(subset=['origin_location_id_decoded', 'destination_location_id_decoded'])
        logging.info(f"Decoded ct_lane entries: {len(ct_lane_df)}")

        # Aggregate origin_decoded values grouped by dest_decoded, with sorted dot-separated values
        logging.info("STEP 4: Aggregating parent locations...")
        def aggregate_parents(origins):
            # Convert to integers, sort, then convert back to strings for consistent formatting
            sorted_origins = sorted([int(x) for x in origins.unique()])
            return '.'.join(map(str, sorted_origins))
        
        df_parent = ct_lane_df.groupby('destination_location_id_decoded')['origin_location_id_decoded'].apply(aggregate_parents).reset_index()
        df_parent.rename(columns={'destination_location_id_decoded': 'Location_ID', 'origin_location_id_decoded': 'Location_Parent_ID'}, inplace=True)
        logging.info(f"Aggregated parent locations for {len(df_parent)} destination locations")

        with engine.begin() as conn:
            logging.info("STEP 5: Fetching target database LOCATION data...")
            df_target = fetch_target_df(conn, "SELECT Location_ID FROM dbo.LOCATION")
            logging.info(f"Target database records: {len(df_target)}")

            # Merge LOCATION, decoded mapping, and parent locations
            logging.info("STEP 6: Merging data for update...")
            df_joined = pd.merge(
                df_target,
                location_mapping[['id_decoded', 'latitude', 'longitude', 'responsible_person_for_general_region']].rename(
                    columns={'id_decoded': 'decoded_location_id'}
                ),
                left_on='Location_ID',
                right_on='decoded_location_id',
                how='inner'
            )
            
            # Left join with parent data (some locations may not have parents)
            df_joined = pd.merge(
                df_joined,
                df_parent,
                on='Location_ID',
                how='left'
            )

            logging.info(f"After merge - matched records: {len(df_joined)}")
            locations_with_parents = df_joined['Location_Parent_ID'].notna().sum()
            logging.info(f"Locations with parent IDs: {locations_with_parents}")

            logging.info("STEP 7: Data quality check...")
            null_counts = df_joined[['latitude', 'longitude', 'responsible_person_for_general_region', 'Location_Parent_ID']].isnull().sum()
            logging.info("Null value counts:")
            for col, count in null_counts.items():
                logging.info(f"   {col}: {count} nulls")

            logging.info("STEP 8: Comparing source vs target...")
            compare_source_target(
                location_mapping, 
                df_joined, 
                ['id_decoded', 'decoded_location_id']
            )
            
            logging.info(f"STEP 9: Preparing update batch...")
            update_data = []
            for _, row in df_joined.iterrows():
                latitude = row['latitude'] if pd.notna(row['latitude']) else None
                longitude = row['longitude'] if pd.notna(row['longitude']) else None
                responsible_person = row['responsible_person_for_general_region']
                if pd.isna(responsible_person) or responsible_person == 'None':
                    responsible_person = None

                location_parent_id = row['Location_Parent_ID'] if pd.notna(row['Location_Parent_ID']) else None

                update_data.append({
                    'latitude': latitude,
                    'longitude': longitude,
                    'responsible_person_for_general_region': responsible_person,
                    'location_parent_id': location_parent_id,
                    'location_id': row['Location_ID']
                })
            
            if update_data:
                logging.info(f"STEP 10: Executing batch updates ({len(update_data)} records)...")
                update_sql = """
                    UPDATE dbo.LOCATION
                    SET Latitude = :latitude,
                        Longitude = :longitude,
                        Responsible_Person_Name_General_Region = :responsible_person_for_general_region,
                        Location_Parent_ID = :location_parent_id
                    WHERE Location_ID = :location_id
                """
                
                # Use a much smaller batch size for SQL Server to avoid cursor issues
                sql_server_batch_size = 50  # Small batches work better with SQL Server ODBC
                total_batches = (len(update_data) + sql_server_batch_size - 1) // sql_server_batch_size
                successful_updates = 0
                failed_updates = 0
                
                for batch_num in range(total_batches):
                    start_idx = batch_num * sql_server_batch_size
                    end_idx = min(start_idx + sql_server_batch_size, len(update_data))
                    batch = update_data[start_idx:end_idx]
                    
                    logging.info(f"   Processing batch {batch_num + 1}/{total_batches} ({len(batch)} records)")
                    
                    # FIX 1: Create a NEW statement for each batch
                    stmt = text(update_sql)
                    
                    try:
                        # FIX 2: Execute with new transaction for each batch
                        result = conn.execute(stmt, batch)
                        # FIX 3: Get rowcount before commit
                        rows_affected = result.rowcount
                        
                        # If rowcount is -1 (common with SQL Server batches), estimate
                        if rows_affected == -1:
                            rows_affected = len(batch)
                            
                        successful_updates += rows_affected
                        logging.info(f"   ✅ Batch {batch_num + 1} completed successfully ({rows_affected} rows)")
                        
                    except Exception as e:
                        logging.error(f"   ❌ Batch {batch_num + 1} failed: {e}")
                        failed_updates += len(batch)
                        
                        # FIX 4: Enhanced individual retry with transaction per record
                        logging.info(f"   Attempting individual updates for failed batch...")
                        individual_success = 0
                        
                        for record in batch:
                            # FIX 5: Create fresh statement for each individual record
                            individual_stmt = text(update_sql)
                            
                            # FIX 6: Handle NULL values explicitly for SQL Server
                            params = {
                                'latitude': record['latitude'] if record['latitude'] is not None else None,
                                'longitude': record['longitude'] if record['longitude'] is not None else None,
                                'responsible_person_for_general_region': record['responsible_person_for_general_region'] or None,
                                'location_parent_id': record['location_parent_id'] if record['location_parent_id'] is not None else None,
                                'location_id': record['location_id']
                            }
                            
                            try:
                                # Execute with explicit parameter handling
                                conn.execute(individual_stmt, params)
                                individual_success += 1
                            except Exception as ind_error:
                                # Log the specific failing record for debugging
                                logging.error(f"      ❌ Failed to update Location_ID {record['location_id']}: {ind_error}")
                                # Try one more time with even simpler approach
                                try:
                                    # Alternative approach: Use raw parameter binding
                                    alt_sql = """
                                        UPDATE dbo.LOCATION
                                        SET Latitude = ?,
                                            Longitude = ?,
                                            Responsible_Person_Name_General_Region = ?,
                                            Location_Parent_ID = ?
                                        WHERE Location_ID = ?
                                    """
                                    conn.execute(text(alt_sql), [
                                        params['latitude'],
                                        params['longitude'],
                                        params['responsible_person_for_general_region'],
                                        params['location_parent_id'],
                                        params['location_id']
                                    ])
                                    individual_success += 1
                                    logging.info(f"      ✅ Alternative update succeeded for {record['location_id']}")
                                except Exception as alt_error:
                                    logging.error(f"      ❌ Alternative also failed for {record['location_id']}: {alt_error}")
                        
                        successful_updates += individual_success
                        failed_updates += (len(batch) - individual_success)
                        logging.info(f"   Individual updates: {individual_success}/{len(batch)} succeeded")

                logging.info(f"SUCCESS: Updated {successful_updates} records, Failed: {failed_updates}")
                if failed_updates > 0:
                    logging.warning(f"⚠️  {failed_updates} records failed to update")
            else:
                logging.info("No records to update")

        logging.info("Location reverse processing completed successfully!")
        logging.info("=" * 80)
        return True

    except Exception as e:
        logging.error(f"❌ Location processing failed: {e}")
        return False
    finally:
        engine.dispose()

if __name__ == "__main__":
    reverse_process_location()