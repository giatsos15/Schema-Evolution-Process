# Demand Forecasting

## Purpose

The `demand_forecasting/` folder contains the feature engineering layer of the repository.

Its role is to transform historical demand data into feature-engineered datasets used as input to downstream ML pipelines.

## Main capabilities

- demand cleansing
- time-based aggregation
- resampling
- active-product filtering
- lag generation
- rolling mean/std calculation
- product-location percentage computation
- parquet export

## Main scripts

- `data_cleansing.py`
- `demand_utils.py`
- `new_features.py`
- `partitioning_features.py`
- `product_location_features.py`

## Output role

The outputs of this module are not final ML predictions.  
They are the structured feature datasets that ML workflows consume downstream.