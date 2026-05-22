# ML Handoff

## Purpose

The forecasting layer provides the input datasets used by downstream ML pipelines.

## What is handed off

Typical outputs include:
- aggregated demand datasets
- lag feature datasets
- rolling statistical features
- product-location allocation features
- parquet-formatted datasets in Azure storage

## Contract principle

The forecasting module should be understood as the feature-engineering boundary between:
- operational data engineering
- downstream machine learning pipelines

## Scope note

This repository primarily implements feature preparation.  
Model training and model serving may exist elsewhere or in future extensions.