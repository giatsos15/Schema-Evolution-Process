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

def reverse_process_purchase_requisition():
    """
    Reverse decode purchase requisition data from ct_purchase_requisition
    and update dbo.PURCHASE_REQUISITION.

    - Source parquet/table: ct_purchase_requisition
      (via get_decoded_mapping('purchase_requisition'))
    - Decoded key: id_decoded  (original PR_ID)
    - Target table: dbo.PURCHASE_REQUISITION
      * Join on PR_ID = id_decoded
      * Update:
          - PR_Description   <- description
          - Business_Process <- business_process
    """
    
    # Get configuration
    config = get_reverse_config()
    batch_size = config['batch_size']
    
    # Get database engine
    engine = get_target_db_engine()
    
    try:
        logging.info("🚀 STARTING PURCHASE REQUISITION REVERSE PROCESSING")
        logging.info("=" * 80)

        # STEP 1: Load and decode mapping from ct_purchase_requisition
        logging.info("📜 STEP 1: Loading and decoding purchase requisition data...")
        pr_mapping = get_decoded_mapping('purchase_requisition')
        
        logging.info(f"📊 PR mapping shape: {pr_mapping.shape}")
        logging.info(f"📊 PR mapping columns: {list(pr_mapping.columns)}")
        
        # Show decoding sample id -> id_decoded
        display_decoding_sample(pr_mapping, 'id', 'id_decoded')
        
        # Validate decoding quality (no padding removal here)
        validate_decoding_quality(pr_mapping, [{'column': 'id', 'pad_length': None}])
        
        # Log a small sample of text fields
        sample_cols = [c for c in ['id', 'id_decoded', 'description', 'business_process'] if c in pr_mapping.columns]
        if sample_cols:
            logging.info("Sample from purchase requisition mapping:")
            logging.info("\n" + pr_mapping[sample_cols].head(10).to_string())
        else:
            logging.warning("Expected columns 'description' and 'business_process' not all found in mapping!")

        with engine.begin() as conn:
            # STEP 2: Fetch target PURCHASE_REQUISITION data
            logging.info("🏛️ STEP 2: Fetching target PURCHASE_REQUISITION data...")
            df_target = fetch_target_df(conn, """
                SELECT PR_ID, PR_Description, Business_Process 
                FROM dbo.PURCHASE_REQUISITION
            """)
            logging.info(f"📊 Target PURCHASE_REQUISITION records: {len(df_target)}")
            logging.info("Sample target rows:")
            logging.info("\n" + df_target.head(10).to_string())

            # STEP 3: Prepare mapping for join: use decoded PR_ID
            logging.info("🔗 STEP 3: Preparing mapping data for join on PR_ID...")
            
            missing_cols = [col for col in ['id_decoded', 'description', 'business_process'] if col not in pr_mapping.columns]
            if missing_cols:
                logging.warning(f"⚠️ Mapping is missing expected columns: {missing_cols}")
            
            # For the join, we map:
            #   decoded id -> original PR_ID
            pr_mapping_for_join = pr_mapping[['id_decoded', 'description', 'business_process']].copy()
            pr_mapping_for_join.rename(columns={
                'id_decoded': 'decoded_pr_id',
                'description': 'New_PR_Description',
                'business_process': 'New_Business_Process'
            }, inplace=True)

            logging.info("Sample mapping before join:")
            logging.info("\n" + pr_mapping_for_join.head(10).to_string())

            # STEP 4: Join target PRs with decoded mapping
            logging.info("🤝 STEP 4: Merging target with purchase requisition mapping on PR_ID...")
            
            # If PR_ID is numeric and id_decoded is string, this still works as long as
            # underlying values are equivalent; convert to string if needed.
            df_target['PR_ID_str'] = df_target['PR_ID'].astype(str).str.strip()
            pr_mapping_for_join['decoded_pr_id_str'] = pr_mapping_for_join['decoded_pr_id'].astype(str).str.strip()
            
            df_final = pd.merge(
                df_target,
                pr_mapping_for_join,
                left_on='PR_ID_str',
                right_on='decoded_pr_id_str',
                how='inner'
            )
            
            logging.info(f"📊 After merge - matched records: {len(df_final)}")

            if len(df_final) == 0:
                logging.warning("⚠️ No matches found between PURCHASE_REQUISITION and decoded ct_purchase_requisition!")
                logging.info("No records to update. Exiting.")
                return True

            # Show final merge sample
            logging.info("Sample final merge results:")
            show_cols = [
                'PR_ID', 'decoded_pr_id',
                'PR_Description', 'New_PR_Description',
                'Business_Process', 'New_Business_Process'
            ]
            show_cols = [c for c in show_cols if c in df_final.columns]
            logging.info("\n" + df_final[show_cols].head(10).to_string())

            # STEP 5: Data quality check
            logging.info("🧪 STEP 5: Data quality check...")
            null_counts = df_final[['New_PR_Description', 'New_Business_Process']].isnull().sum()
            logging.info("Null value counts (source side):")
            for col, count in null_counts.items():
                logging.info(f"   {col}: {count} nulls")

            # Optional comparison: decoded vs target IDs
            logging.info("📦 STEP 6: Source vs target comparison on PR_ID...")
            try:
                compare_source_target(
                    pr_mapping_for_join, 
                    df_final, 
                    ['decoded_pr_id_str', 'PR_ID_str']
                )
            except Exception as e:
                logging.warning(f"compare_source_target raised an error (non-blocking): {e}")

            # STEP 7: Prepare update payload
            logging.info("🛠️ STEP 7: Preparing update payload...")
            logging.info(f"📊 Total rows to update: {len(df_final)}")
            
            logging.info("Sample rows before update (target vs source):")
            sample_cols_update = [
                'PR_ID', 'PR_Description', 'New_PR_Description',
                'Business_Process', 'New_Business_Process'
            ]
            sample_cols_update = [c for c in sample_cols_update if c in df_final.columns]
            logging.info("\n" + df_final[sample_cols_update].head(10).to_string())

            update_data = []
            for _, row in df_final.iterrows():
                update_data.append({
                    'pr_id': row['PR_ID'],
                    'pr_description': row['New_PR_Description'] if pd.notna(row['New_PR_Description']) else '',
                    'business_process': row['New_Business_Process'] if pd.notna(row['New_Business_Process']) else ''
                })

            # STEP 8: Execute batch update
            if update_data:
                logging.info("⚙️ STEP 8: Executing updates on dbo.PURCHASE_REQUISITION...")

                update_sql = """
                    UPDATE dbo.PURCHASE_REQUISITION
                    SET PR_Description = :pr_description,
                        Business_Process = :business_process
                    WHERE PR_ID = :pr_id
                """
                
                total_batches = (len(update_data) + batch_size - 1) // batch_size
                successful_updates = 0
                failed_updates = 0

                for batch_num in range(total_batches):
                    start_idx = batch_num * batch_size
                    end_idx = min(start_idx + batch_size, len(update_data))
                    batch = update_data[start_idx:end_idx]
                    
                    logging.info(f"   Processing batch {batch_num + 1}/{total_batches} ({len(batch)} records)")
                    
                    try:
                        conn.execute(text(update_sql), batch)
                        successful_updates += len(batch)
                        logging.info(f"   ✅ Batch {batch_num + 1} completed successfully")
                    except Exception as e:
                        logging.error(f"   ❌ Batch {batch_num + 1} failed: {e}")
                        failed_updates += len(batch)

                        # Fallback: individual updates
                        logging.info("   Attempting individual updates for failed batch...")
                        individual_success = 0
                        for record in batch:
                            try:
                                conn.execute(text(update_sql), record)
                                individual_success += 1
                            except Exception as ind_error:
                                logging.error(
                                    f"      Failed to update PR_ID {record['pr_id']}: {ind_error}"
                                )
                                continue
                        
                        successful_updates += individual_success
                        failed_updates += (len(batch) - individual_success)

                logging.info(f"✅ Successfully updated {successful_updates} PURCHASE_REQUISITION records, Failed: {failed_updates}")
                if failed_updates > 0:
                    logging.warning(f"⚠️  {failed_updates} records failed to update")

                # Summary based on source
                logging.info("📊 UPDATE SUMMARY (source-side counts):")
                logging.info(f"   New_PR_Description non-null: {df_final['New_PR_Description'].notna().sum()}")
                logging.info(f"   New_Business_Process non-null: {df_final['New_Business_Process'].notna().sum()}")
            else:
                logging.info("No records to update for PURCHASE_REQUISITION.")

        logging.info("🎉 Purchase requisition reverse processing completed successfully!")
        logging.info("=" * 80)
        return True

    except Exception as e:
        logging.error(f"❌ Purchase requisition processing failed: {e}")
        return False
    finally:
        engine.dispose()


if __name__ == "__main__":
    reverse_process_purchase_requisition()
