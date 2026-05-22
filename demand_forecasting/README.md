# Demand Forecasting

This folder contains the feature engineering layer used to generate inputs for downstream ML pipelines.

## Main capabilities

- demand cleansing
- aggregation by day, week, and month
- resampling to continuous time series
- activity-based product filtering
- lag creation
- rolling statistical features
- product-location allocation features
- parquet export to Azure storage

## Main scripts

- `demand_utils.py` — shared cleaning and aggregation helpers
- `new_features.py` — full feature engineering pipeline (lags, rolling stats, aggregation)
- `partitioning_features.py` — partitions features by product-location pair
- `product_location_features.py` — allocation features for the product-location dimension
- `explore_container.py` — utility to browse and inspect Azure Blob containers

## Output role

This module does not contain the final machine learning model.
Its outputs are the engineered feature datasets that downstream ML pipelines consume.

Outputs are written as Parquet files to Azure Blob Storage.
The primary storage containers are `features` and `productlocation`.

Environment variables required: `DB_CONNECTION_STRING`, `AZURE_CONNECTION_STRING`,
`AZURE_CONTAINER_NAME`. See `.env.example` in the repository root.

For full documentation see `docs/demand-forecasting.md` and `docs/ml-handoff.md`.