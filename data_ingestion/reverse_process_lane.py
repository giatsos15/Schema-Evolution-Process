import pandas as pd
import os
from sqlalchemy import text
import logging
from reverse_decode_utils import (
    decode_dataframe_ids, 
    display_decoding_sample, 
    validate_decoding_quality,
    get_target_db_engine,
    fetch_target_df,
    get_reverse_config,
    get_parquet_path
)

def boolean_to_yes_no(boolean_value):
    """
    Convert boolean values to YES/NO for Lane_Priority_Rank column.
    Returns 'YES' for True, 'NO' for False, None for null/None.
    """
    logging.debug(f"Converting value: {boolean_value}, type: {type(boolean_value)}")
    
    if pd.isna(boolean_value) or boolean_value is None:
        logging.debug(f"-> Return None (null)")
        return None
    
    # Check for string representations
    if isinstance(boolean_value, str):
        bool_str = boolean_value.strip().upper()
        logging.debug(f"String value detected: {bool_str}")
        if bool_str in ['TRUE', 'T', 'YES', 'Y', '1']:
            logging.debug(f"-> Return YES")
            return 'YES'
        elif bool_str in ['FALSE', 'F', 'NO', 'N', '0']:
            logging.debug(f"-> Return NO")
            return 'NO'
        else:
            logging.debug(f"-> Return None (unrecognized string)")
            return None
    # Check for numeric values
    elif isinstance(boolean_value, (int, float)):
        logging.debug(f"Numeric value detected: {boolean_value}")
        if boolean_value == 1:
            logging.debug(f"-> Return YES")
            return 'YES'
        elif boolean_value == 0:
            logging.debug(f"-> Return NO")
            return 'NO'
        else:
            logging.debug(f"-> Return None (unrecognized number)")
            return None
    # Check for actual boolean
    elif boolean_value == True:
        logging.debug(f"-> Return YES (True)")
        return 'YES'
    elif boolean_value == False:
        logging.debug(f"-> Return NO (False)")
        return 'NO'
    else:
        logging.debug(f"-> Return None (unknown type)")
        return None

def reverse_process_lane():
    """Reverse decode lane data from PostgreSQL to target database"""
    
    # Get configuration
    config = get_reverse_config()
    batch_size = config['batch_size']
    
    # Get database engine
    engine = get_target_db_engine()
    
    try:
        logging.info("STARTING LANE REVERSE PROCESSING")
        logging.info("=" * 80)

        # Load lane data
        logging.info("STEP 1: Loading lane data...")
        parquet_path = get_parquet_path('lane')
        
        if not os.path.exists(parquet_path):
            logging.error(f"✗ Parquet file not found: {parquet_path}")
            return False
        
        lane_df = pd.read_parquet(
            parquet_path, 
            columns=['origin_location_id', 'destination_location_id', 'unit_of_measure', 'transportation_time', 'priority_flag']
        )
        
        logging.info(f"Original lane shape: {lane_df.shape}")
        logging.info(f"Priority flag distribution: {lane_df['priority_flag'].value_counts().to_dict()}")

        # Decode the IDs
        logging.info("STEP 2: Decoding lane IDs...")
        lane_df = decode_dataframe_ids(lane_df, [
            {'column': 'destination_location_id', 'pad_length': 4},
            {'column': 'origin_location_id', 'pad_length': 4}
        ])
        
        # Display decoding samples
        display_decoding_sample(lane_df, 'destination_location_id', 'destination_location_id_decoded')
        display_decoding_sample(lane_df, 'origin_location_id', 'origin_location_id_decoded')
        validate_decoding_quality(lane_df, [
            {'column': 'destination_location_id', 'pad_length': 4},
            {'column': 'origin_location_id', 'pad_length': 4}
        ])
        
        # Create composite ID for matching
        logging.info("STEP 3: Creating composite keys...")
        lane_df['lane_id'] = (
            lane_df['origin_location_id_decoded'].astype(str) + '_' + 
            lane_df['destination_location_id_decoded'].astype(str)
        )

        # Convert priority_flag boolean to YES/NO for target database
        logging.info("STEP 4: Converting priority_flag to YES/NO format...")
        lane_df['lane_priority_rank'] = lane_df['priority_flag'].apply(boolean_to_yes_no)
        
        # Log the conversion results
        priority_stats = lane_df['lane_priority_rank'].value_counts()
        logging.info(f"Lane_Priority_Rank distribution: {priority_stats.to_dict()}")

        with engine.begin() as conn:
            # Fetch current lane data
            logging.info("STEP 5: Fetching target database data...")
            df_target = fetch_target_df(conn, "SELECT Lane_ID FROM dbo.LANE")
            logging.info(f"Target database records: {len(df_target)}")

            # Identify existing and new lanes
            logging.info("STEP 6: Identifying existing and new lanes...")
            existing_lane_ids = set(df_target['Lane_ID'])
            lane_df['exists_in_target'] = lane_df['lane_id'].isin(existing_lane_ids)
            
            existing_lanes = lane_df[lane_df['exists_in_target']]
            new_lanes = lane_df[~lane_df['exists_in_target']]
            
            logging.info(f"Existing lanes to update: {len(existing_lanes)}")
            logging.info(f"New lanes to insert: {len(new_lanes)}")

            # UPDATE EXISTING RECORDS
            if len(existing_lanes) > 0:
                logging.info("STEP 7: Updating existing records...")
                update_data = []
                for _, row in existing_lanes.iterrows():
                    update_data.append({
                        'unit_of_measure': row['unit_of_measure'] if pd.notna(row['unit_of_measure']) else None,
                        'transportation_time': row['transportation_time'] if pd.notna(row['transportation_time']) else None,
                        'lane_priority_rank': row['lane_priority_rank'],
                        'lane_id': row['lane_id']  
                    })

                # Execute batch update
                update_sql = """
                    UPDATE dbo.LANE 
                    SET Transportation_Time_UoM = :unit_of_measure,
                        Transportation_Time = :transportation_time,
                        Lane_Priority_Rank = :lane_priority_rank
                    WHERE Lane_ID = :lane_id
                """
                
                for i in range(0, len(update_data), batch_size):
                    batch = update_data[i:i + batch_size]
                    conn.execute(text(update_sql), batch)
                
                logging.info(f"SUCCESS: Updated {len(update_data)} records")
            else:
                logging.info("No existing records to update")

            # INSERT NEW RECORDS
            if len(new_lanes) > 0:
                logging.info("STEP 8: Inserting new records...")
                insert_data = []
                for _, row in new_lanes.iterrows():
                    insert_data.append({
                        'origin_location_id': row['origin_location_id_decoded'],
                        'destination_location_id': row['destination_location_id_decoded'],
                        'lane_id': row['lane_id'],
                        'unit_of_measure': row['unit_of_measure'] if pd.notna(row['unit_of_measure']) else None,
                        'transportation_time': row['transportation_time'] if pd.notna(row['transportation_time']) else None,
                        'lane_priority_rank': row['lane_priority_rank']
                    })

                # Execute batch insert
                insert_sql = """
                    INSERT INTO dbo.LANE 
                    (Lane_ID, Origin_Location_ID, Destination_Location_ID, Transportation_Time_UoM, Transportation_Time, Lane_Priority_Rank)
                    VALUES 
                    (:lane_id, :origin_location_id, :destination_location_id, :unit_of_measure, :transportation_time, :lane_priority_rank)
                """
                
                for i in range(0, len(insert_data), batch_size):
                    batch = insert_data[i:i + batch_size]
                    conn.execute(text(insert_sql), batch)
                
                logging.info(f"SUCCESS: Inserted {len(insert_data)} new records")
            else:
                logging.info("No new records to insert")

            # ==============================================================
            # STEP 9: EXECUTE STORED PROCEDURE AFTER LANE PROCESSING
            # ==============================================================
            logging.info("STEP 9: Executing stored procedure dbo.sp_Update_Location_Parent_ID...")
            
            try:
                # Execute the stored procedure
                conn.execute(text("EXEC dbo.sp_Update_Location_Parent_ID"))
                logging.info("✅ Stored procedure 'dbo.sp_Update_Location_Parent_ID' executed successfully")
                
            except Exception as proc_error:
                logging.error(f"❌ Failed to execute stored procedure: {proc_error}")
                
                # Decide based on your requirements:
                # Option 1: If procedure is critical, raise the error
                # raise proc_error
                
                # Option 2: If procedure is optional, log and continue
                logging.warning("⚠️  Continuing despite procedure execution failure")
                # Optionally return False to indicate partial failure
                # return False

        logging.info("Lane reverse processing completed successfully!")
        logging.info(f"Summary: {len(existing_lanes)} updated, {len(new_lanes)} inserted")
        logging.info("=" * 80)
        return True
        
    except Exception as e:
        logging.error(f"❌ Lane processing failed: {e}")
        return False
    finally:
        engine.dispose()

if __name__ == "__main__":
    reverse_process_lane()
    