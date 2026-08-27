# Credit Card Fraud Detection Data Pipeline

## Overview

This project implements an end-to-end **Credit Card Fraud Detection Data Pipeline** to ingest, validate, transform, and process credit card transaction data for fraud analysis.

The pipeline follows a **Bronze → Silver → Gold medallion architecture**, where each layer has a specific purpose: storing raw data, cleaning and validating it, and preparing it for analysis and machine learning.

The main goal of the project is to build a reliable data pipeline that turns raw transaction data into clean, structured, and usable datasets for fraud detection.

---

## Architecture

```text
                    ┌─────────────────────┐
                    │   Credit Card Data  │
                    │       Source        │
                    └──────────┬──────────┘
                               │
                               ▼
                    ┌─────────────────────┐
                    │       Bronze        │
                    │    Raw Transaction  │
                    │        Data         │
                    └──────────┬──────────┘
                               │
                         Data Validation
                               │
                               ▼
                    ┌─────────────────────┐
                    │       Silver        │
                    │ Cleaned & Validated │
                    │    Transactions     │
                    └──────────┬──────────┘
                               │
                    Transformation &
                    Feature Engineering
                               │
                               ▼
                    ┌─────────────────────┐
                    │        Gold         │
                    │ Fraud Analytics /   │
                    │ ML-ready Dataset    │
                    └─────────────────────┘
```

---

## Project Objectives

* Build an end-to-end data engineering pipeline for credit card transactions.
* Ingest raw transaction data into the Bronze layer.
* Validate the incoming data and identify data quality issues.
* Clean and standardize transaction data in the Silver layer.
* Create useful features for fraud analysis.
* Prepare an analytics-ready Gold layer.
* Keep ingestion, transformation, and analytical processing separate.
* Build the pipeline in a way that can later be extended to support real-time fraud detection.

---

## Technologies Used

* **Python** – Used for data processing and pipeline development.
* **SQL** – Used for data transformation and analytical queries.
* **Apache Spark / PySpark** – Used to process transaction data at scale.
* **Delta Lake** – Used for reliable storage and ACID transactions.
* **Databricks** – Used to run and manage the data processing workloads.
* **Apache Airflow** – Used to schedule and orchestrate the pipeline.
* **AWS S3** – Used as cloud storage for the data layers.
