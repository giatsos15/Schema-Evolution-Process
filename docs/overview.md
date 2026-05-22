# Overview

This repository is a schema-aware data engineering platform designed to support ingestion, schema evolution, forecasting feature engineering, and external system integration.

It combines:

- raw Schema Evolution Process (SEP)
- dbo Schema Evolution Process (SEP)
- file-based ingestion
- Azure Storage-based ingestion
- Azure DevOps pipeline execution
- Airflow DAG orchestration
- demand forecasting feature engineering
- ML input preparation
- PostgreSQL front-end communication
- encoding/decoding and reverse data processing
- customer and internal database support

The project evolved incrementally. Initial implementations were pipeline-driven in Azure DevOps, while later operational orchestration was moved into Airflow. The forecasting module was developed as the feature engineering layer feeding downstream ML pipelines. Integration utilities were also built to support data exchange with a PostgreSQL front-end environment.