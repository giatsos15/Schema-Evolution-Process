import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text
from urllib.parse import quote_plus
from reverse_decode_utils import decode_dataframe_ids, display_decoding_sample, validate_decoding_quality

def reverse_process_business_forecast():
    """Reverse decode business_forecast data from PostgreSQL to target database"""
    
    params = quote_plus(
        "DRIVER="
        "SERVER="
        "DATABASE="
        "UID="
        "PWD="
        "TrustServerCertificate="
        "Encrypt="
    )

    engine = create_engine(
        f"mssql+pyodbc:///?odbc_connect={params}",
        fast_executemany=True
    )

    print("STARTING BUSINESS_FORECAST REVERSE PROCESSING")
    print("=" * 80)

    # Load supplier data
    print("STEP 1: Loading business_forecast data...")
    business_forecast_df = pd.read_parquet(
        'postgres/ct_business_forecast.parquet', 
        columns=['id', 'product_id', 'quantity', 'run_by','forecast_date']
    )
    print(business_forecast_df.head(20))
    print(f"Original business_forecast shape: {business_forecast_df.shape}")

    # Decode the IDs
    print("\nSTEP 2: Decoding business_forecast IDs...")
    business_forecast_df = decode_dataframe_ids(business_forecast_df, [
        {'column': 'product_id'}
    ])
    print(business_forecast_df.head(20))
    
    # Display decoding samples
    display_decoding_sample(business_forecast_df, 'product_id', 'id_decoded')
    validate_decoding_quality(business_forecast_df, [{'column': 'product_id'}])

    # Ensure proper data types before processing
    print("\nSTEP 3: Ensuring proper data types...")
    
    # Convert product_id_decoded to string to avoid type conflicts
    business_forecast_df['product_id_decoded'] = business_forecast_df['product_id_decoded'].astype(str)
    
    # Handle quantity - ensure it's numeric, convert NaN to None
    business_forecast_df['quantity'] = pd.to_numeric(business_forecast_df['quantity'], errors='coerce')
    
    # Handle run_by - ensure string type
    business_forecast_df['run_by'] = business_forecast_df['run_by'].fillna('').astype(str)
    
    print("Data types after conversion:")
    print(business_forecast_df.dtypes)

    with engine.begin() as conn:
        # Create temporary table for bulk data
        print("\nSTEP 4: Creating temporary staging table...")
        
        # Drop temporary table if exists
        conn.execute(text("""
            IF OBJECT_ID('tempdb..#business_forecast_staging') IS NOT NULL
                DROP TABLE #business_forecast_staging
        """))
        
        # Create temporary staging table
        conn.execute(text("""
            CREATE TABLE #business_forecast_staging (
                product_id_decoded NVARCHAR(255),
                quantity FLOAT NULL,
                forecast_date DATE NULL,
                run_by NVARCHAR(255) NULL
            )
        """))

        # Prepare data for bulk insert
        print("\nSTEP 5: Preparing data for bulk insert...")
        staging_data = business_forecast_df[[
            'product_id_decoded', 'quantity', 'forecast_date', 'run_by'
        ]].copy()
        
        # Clean data - handle NaN values explicitly
        staging_data = staging_data.replace({np.nan: None})
        
        # Convert date to string format for SQL Server
        staging_data['forecast_date'] = pd.to_datetime(staging_data['forecast_date']).dt.strftime('%Y-%m-%d')
        
        print(f"Records to insert into staging: {len(staging_data)}")
        print("Sample of staging data:")
        print(staging_data.head(10))
        
        # Bulk insert using parameterized query
        print("\nSTEP 6: Performing bulk insert with parameterized query...")
        
        # Convert DataFrame to list of dictionaries
        data_dicts = staging_data.to_dict('records')
        
        # Use parameterized query
        insert_sql = """
            INSERT INTO #business_forecast_staging 
            (product_id_decoded, quantity, forecast_date, run_by) 
            VALUES (:product_id_decoded, :quantity, :forecast_date, :run_by)
        """
        
        # Execute in batches
        batch_size = 1000
        total_inserted = 0
        
        for i in range(0, len(data_dicts), batch_size):
            batch = data_dicts[i:i + batch_size]
            conn.execute(text(insert_sql), batch)
            total_inserted += len(batch)
            print(f"Inserted batch {i//batch_size + 1}: {len(batch)} records")
        
        print(f"Total records inserted into staging: {total_inserted}")

        # Verify staging table count and content
        result = conn.execute(text("SELECT COUNT(*) FROM #business_forecast_staging"))
        staging_count = result.scalar()
        print(f"Records in staging table: {staging_count}")

        # Check table structure to understand how Forecast_ID is generated
        print("\nSTEP 7: Checking table structure and constraints...")
        
        # Check if Forecast_ID is an identity column
        identity_check = conn.execute(text("""
            SELECT 
                COLUMNPROPERTY(OBJECT_ID('dbo.FORECAST'), 'Forecast_ID', 'IsIdentity') as IsIdentity
        """))
        is_identity = identity_check.scalar()
        
        print(f"Forecast_ID is identity column: {is_identity}")
        
        # Get the maximum current Forecast_ID
        max_id_result = conn.execute(text("SELECT ISNULL(MAX(Forecast_ID), 0) as max_id FROM dbo.FORECAST"))
        max_id = max_id_result.scalar()
        print(f"Current maximum Forecast_ID: {max_id}")

        # STRATEGY 1: Update existing records
        print("\nSTEP 8: Updating existing business forecast records...")
        update_sql = """
            UPDATE f 
            SET 
                f.Forecast_Date = CAST(s.forecast_date AS DATE),
                f.Forecast_Run_By = s.run_by,
                f.Forecast_Quantity = s.quantity
            FROM dbo.FORECAST f
            INNER JOIN #business_forecast_staging s 
                ON f.Product_ID = s.product_id_decoded
            WHERE f.Forecast_Run_By = 'business'
        """
        
        result = conn.execute(text(update_sql))
        updated_count = result.rowcount
        print(f"Updated {updated_count} existing business forecast records")

        # STRATEGY 2: Insert new records with proper ID handling
        if updated_count < len(staging_data):
            new_records_count = len(staging_data) - updated_count
            print(f"\nSTEP 9: Inserting {new_records_count} new records...")
            
            if is_identity:
                # If Forecast_ID is an identity column, let SQL Server generate the IDs
                print("Using IDENTITY column - letting SQL Server generate Forecast_ID...")
                
                insert_sql = """
                    INSERT INTO dbo.FORECAST 
                        (Product_ID, Forecast_Date, Forecast_Run_By, Forecast_Quantity)
                    SELECT 
                        s.product_id_decoded,
                        CAST(s.forecast_date AS DATE),
                        s.run_by,
                        s.quantity
                    FROM #business_forecast_staging s
                    WHERE NOT EXISTS (
                        SELECT 1 
                        FROM dbo.FORECAST f 
                        WHERE f.Product_ID = s.product_id_decoded 
                        AND f.Forecast_Run_By = 'business'
                    )
                """
                
                result = conn.execute(text(insert_sql))
                inserted_count = result.rowcount
                print(f"Inserted {inserted_count} new records with auto-generated Forecast_ID")
                    
            else:
                # If not an identity column, we need to generate IDs ourselves
                print("Generating new Forecast_ID values using single query approach...")
                
                # Use a single query with ROW_NUMBER to generate IDs
                insert_sql = """
                    INSERT INTO dbo.FORECAST 
                        (Forecast_ID, Product_ID, Forecast_Date, Forecast_Run_By, Forecast_Quantity)
                    SELECT 
                        ROW_NUMBER() OVER (ORDER BY s.product_id_decoded) + :max_id as Forecast_ID,
                        s.product_id_decoded,
                        CAST(s.forecast_date AS DATE),
                        s.run_by,
                        s.quantity
                    FROM #business_forecast_staging s
                    WHERE NOT EXISTS (
                        SELECT 1 
                        FROM dbo.FORECAST f 
                        WHERE f.Product_ID = s.product_id_decoded 
                        AND f.Forecast_Run_By = 'business'
                    )
                """
                
                result = conn.execute(text(insert_sql), {'max_id': max_id})
                inserted_count = result.rowcount
                print(f"Inserted {inserted_count} new records with generated Forecast_ID")

            total_processed = updated_count + inserted_count
            print(f"TOTAL PROCESSED: {total_processed} records (Updated: {updated_count}, Inserted: {inserted_count})")
        else:
            print(f"All {updated_count} records were updated - no new records to insert")

        # Clean up staging table
        conn.execute(text("DROP TABLE #business_forecast_staging"))

    engine.dispose()
    print("Business Forecast reverse processing completed successfully!")
    print("=" * 80)

if __name__ == "__main__":
    reverse_process_business_forecast()