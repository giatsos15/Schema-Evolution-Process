import logging
from io import BytesIO
import pandas as pd
import os
from sqlalchemy import create_engine, text
from datetime import timedelta
import numpy as np
from azure.storage.blob import BlobServiceClient
from azure.core.exceptions import ResourceExistsError
import re
import sys
import gc

try:
    from demand_utils import (
        aggregate_quantity_by_date,
        resample_aggregated_demand,
        filter_products_with_min_activity,
        create_demand_lags
    )
except ImportError as e:
    logging.error(f"Failed to import demand_utils: {e}")
    sys.exit(1)


logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def get_database_connection(connection_string):
    try:
        engine = create_engine(
            connection_string,
            pool_pre_ping=True,
            pool_recycle=300,
            connect_args={"connect_timeout": 30, "application_name": "azure_pipeline"}
        )
        with engine.connect() as conn:
            result = conn.execute(text("SELECT 1 as test"))
            logger.info(f"Database connection test successful, result: {result.scalar()}")
            return engine
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        raise


def load_data_from_database(engine, query):
    try:
        logger.info("Loading data using raw SQLAlchemy connection...")
        with engine.connect() as connection:
            result_proxy = connection.execute(text(query))
            columns = result_proxy.keys()
            data = []
            chunk_size = 10000
            while True:
                chunk = result_proxy.fetchmany(chunk_size)
                if not chunk:
                    break
                data.extend(chunk)
            df = pd.DataFrame(data, columns=columns)
            logger.info(f"Successfully loaded {len(df)} rows")
            return df
    except Exception as e:
        logger.error(f"Data loading failed: {e}")
        raise


def sanitize_blob_name(name):
    name = str(name)
    name = re.sub(r'[\x00-\x1F\x7F]', '', name)
    name = re.sub(r'["\*/:<>&?\\|]', '_', name)
    name = name.strip(' .')
    return re.sub(r'_{2,}', '_', name)


def upload_yearly_consolidated(df, container_client, time_col, is_weekly=True):
    df = df.copy()
    df[time_col] = pd.to_datetime(df[time_col], errors='coerce')
    df = df.dropna(subset=[time_col])
    df['year'] = df[time_col].dt.year
    
    upload_count = 0
    total_groups = len(df.groupby(['Product_ID', 'year']))
    
    for (product_id, year), group_df in df.groupby(['Product_ID', 'year']):
        blob_path = f"{sanitize_blob_name(product_id)}/{year}/{product_id}_{year}_{'weekly' if is_weekly else 'monthly'}_lags.parquet"
        buffer = BytesIO()
        group_df.to_parquet(buffer, index=False)
        buffer.seek(0)  # Important to rewind before upload
        blob_client = container_client.get_blob_client(blob_path)
        blob_client.upload_blob(buffer, overwrite=True)  # Ensure overwrite=True
        upload_count += 1
        
        if upload_count % 100 == 0:
            logger.info(f"Upload progress: {upload_count}/{total_groups} files")
    
    logger.info(f"Upload completed: {upload_count} files")


def compute_rolling_stats(group, window):
    group = group.copy()
    group['Mean'] = group['Quantity'].rolling(window=window, min_periods=1).mean().shift(1)
    group['Std'] = group['Quantity'].rolling(window=window, min_periods=1).std().shift(1)
    
    group['Mean'] = group['Mean'].fillna(0)
    group['Std'] = group['Std'].fillna(0)
    
    return group


def fill_all_missing_with_zeros(df, exclude_columns=None):
    if exclude_columns is None:
        exclude_columns = []
    
    df_filled = df.copy()
    
    columns_to_fill = [col for col in df_filled.columns if col not in exclude_columns]
    numeric_columns = df_filled[columns_to_fill].select_dtypes(include=[np.number]).columns
    df_filled[numeric_columns] = df_filled[numeric_columns].fillna(0)
    
    non_numeric_columns = [col for col in columns_to_fill if col not in numeric_columns]
    if non_numeric_columns:
        logger.info(f"Non-numeric columns not filled with zeros: {non_numeric_columns}")
    
    return df_filled


def main():
    try:
        pd.set_option('mode.chained_assignment', None)
        
        connection_string = os.environ.get("DB_CONNECTION_STRING")
        if not connection_string:
            raise ValueError("DB_CONNECTION_STRING environment variable is not set")

        logger.info("Initializing database connection...")
        engine = get_database_connection(connection_string)

        logger.info("Loading data from DEMAND table...")
        df = load_data_from_database(engine, "SELECT * FROM DEMAND")
        logger.info(f"Successfully loaded {len(df)} rows from DEMAND table")

        significant_lags = int(os.environ.get('significant_lags', 30))
        offset_periods = int(os.environ.get('offset_periods', 70))
        threshold = int(os.environ.get('threshold', 30))
        frequency = os.environ.get('frequency', 'W')
        mean_window = int(os.environ.get('mean_window', 10))
        reference_date_str = os.environ.get('reference_date', '2025-12-03')

        logger.info(f"Configuration: Lags={significant_lags}, Offset={offset_periods}, Threshold={threshold}, Freq={frequency}")

        azure_connection_string = os.environ.get("AZURE_CONNECTION_STRING")
        container_name = os.environ.get("AZURE_CONTAINER_NAME")
        if not azure_connection_string:
            raise ValueError("AZURE_CONNECTION_STRING environment variable is not set")

        logger.info("Initializing Azure Blob Storage...")
        blob_service_client = BlobServiceClient.from_connection_string(azure_connection_string)
        try:
            container_client = blob_service_client.create_container(container_name)
            logger.info(f"Container '{container_name}' created")
        except ResourceExistsError:
            container_client = blob_service_client.get_container_client(container_name)
            logger.info(f"Container '{container_name}' already exists")

        reference_date = pd.to_datetime(reference_date_str)
        df['Demand_Date'] = pd.to_datetime(df['Demand_Date'])
        # df['Quantity'] = df['Quantity'].fillna(0).abs()
        df['Quantity'] = df['Quantity'].fillna(0)  
        df['Quantity'] = pd.to_numeric(df['Quantity'], errors='coerce')  
        df['Quantity'] = df['Quantity'].abs()

        logger.info("Aggregating demand data...")
        if frequency == 'W':
            system_df = aggregate_quantity_by_date(
                df,
                date_col='Demand_Date',
                freq='D',
                product_col='Product_ID',
                quantity_col='Quantity'
            )
            system_df = system_df.rename(columns={'day': 'Demand_Date'})
        else:
            system_df = aggregate_quantity_by_date(
                df,
                date_col='Demand_Date',
                freq=frequency,
                product_col='Product_ID',
                quantity_col='Quantity'
            )

        resampled_weekly = resample_aggregated_demand(system_df, date_col="Demand_Date", target_freq=frequency)


        del system_df
        gc.collect()

        logger.info("Filtering active products...")
        active_demand = filter_products_with_min_activity(
            df, reference_date=reference_date_str, 
            offset_days=offset_periods * 7, 
            threshold=threshold, date_col='Demand_Date'
        )
        active_products = active_demand['Product_ID'].unique()
        filtered_weekly = resampled_weekly[resampled_weekly['Product_ID'].isin(active_products)]
        logger.info(f"Active products: {len(active_products)}")

        del active_demand
        gc.collect()

        logger.info("Creating lag features...")
        lags = list(range(1, significant_lags + 1))
        lags_df = create_demand_lags(
            filtered_weekly, time_col='week', 
            lags=lags, product_col='Product_ID', 
            quantity_col='Quantity'
        )
        
        lags_df['week'] = pd.to_datetime(lags_df['week'], errors='coerce')
        lags_df = lags_df.dropna(subset=['week'])
        
        required_lag_col = f"Quantity_lag{significant_lags}"
        if required_lag_col not in lags_df.columns:
            raise KeyError(f"Required column {required_lag_col} not found in lag features")
        
        initial_count = len(lags_df)
        lags_df = lags_df[lags_df[required_lag_col].notna()]
        final_count = len(lags_df)
        logger.info(f"Filtered incomplete lag windows: {initial_count} -> {final_count} rows")

        logger.info("Computing rolling statistics...")
        lags_df = lags_df.sort_values(['Product_ID', 'week'])
        lags_df = lags_df.groupby('Product_ID').apply(
            lambda g: compute_rolling_stats(g, mean_window)
        ).reset_index(drop=True)

        logger.info("Creating time-based features...")
        for i in lags:
            lag_date = lags_df['week'] - pd.Timedelta(weeks=i)
            lags_df[f'Quarter_lag{i}'] = lag_date.dt.quarter
            lags_df[f'Month_lag{i}'] = lag_date.dt.month
            lags_df[f'DaysSince_lag{i}'] = (reference_date - lag_date).dt.days

        logger.info("Filling all missing values with zeros...")
        lags_df = fill_all_missing_with_zeros(lags_df, exclude_columns=['Product_ID', 'week'])
        
        missing_values = lags_df.isnull().sum().sum()
        logger.info(f"Remaining missing values after zero-fill: {missing_values}")

        logger.info("Processing location percentages...")
        cutoff_date = reference_date - timedelta(weeks=offset_periods)
        recent_demand = df[
            (df['Demand_Date'] >= cutoff_date) & 
            (df['Demand_Date'] <= reference_date) & 
            (df['Product_ID'].isin(active_products))
        ]

        if 'Location_ID' not in recent_demand.columns:
            logger.warning("Location_ID column not found, skipping location percentages")
            percentages_df = pd.DataFrame()
        else:
            product_totals = recent_demand.groupby('Product_ID', as_index=False)['Quantity'].sum().rename(columns={'Quantity': 'Total_Quantity'})
            location_totals = recent_demand.groupby(['Product_ID', 'Location_ID'], as_index=False)['Quantity'].sum()
            percentages_df = location_totals.merge(product_totals, on='Product_ID', how='left')
            percentages_df['Percentage'] = (percentages_df['Quantity'] / percentages_df['Total_Quantity'].replace(0, 1)).fillna(0.0)

            buffer = BytesIO()
            percentages_df[['Product_ID', 'Location_ID', 'Percentage']].to_parquet(buffer, index=False)
            buffer.seek(0)  # Rewind before upload
            blob_client = container_client.get_blob_client("location_percentages.parquet")
            blob_client.upload_blob(buffer, overwrite=True)  # Overwrite enabled
            logger.info("Location percentages uploaded")

        logger.info("Uploading feature dataset...")
        logger.info(f"Data types of all columns in lags_df:\n{lags_df.dtypes}")
        upload_yearly_consolidated(lags_df, container_client, time_col='week', is_weekly=True)

        logger.info("Pipeline completed successfully without forecast data")

    except Exception as e:
        logger.error(f"Pipeline failed with error: {e}")
        import traceback
        logger.error(traceback.format_exc())
        sys.exit(1)


if __name__ == "__main__":
    main()
