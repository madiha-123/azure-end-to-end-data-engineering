# Azure End-to-End Data Engineering Pipeline

An end-to-end cloud data engineering solution built on **Microsoft Azure** using **Azure Data Factory (ADF)**, **Azure Data Lake Storage Gen2 (ADLS Gen2)**, and **Azure Databricks (PySpark, Delta Lake, Delta Live Tables, and Structured Streaming)** following the **Medallion Architecture**.

## Architecture Overview

```text
[GitHub / Raw Sources]
         |
         v (ADF: GitToBronze & DataLakeIngestion)
[ADLS Gen2 - Bronze Layer (Raw JSON / CSV)]
         |
         v (Databricks: 01_bronze_ingestion.py)
[Delta Lake - Bronze Tables]
         |
         v (Databricks: 02_silver_transformations.py)
[Delta Lake - Silver Tables (Cleaned & Standardized)]
         |
         v (Databricks: 03_gold_dlt_pipeline.py & 04_streaming_cdc.py)
[Delta Lake - Gold Layer (Business Aggregations & CDC)]
```

## Repository Structure

```text
azure-end-to-end-data-engineering/
|-- adf/
|   |-- dataset/          # Parameterized & format-specific datasets (BronzeDL, GitRawData, JsonDS, datalakeDS, para_DS)
|   |-- factory/          # ADF instance configuration (Olymoics2024ADF.json)
|   |-- linkedService/    # Connections to ADLS Gen2 & GitHub (datalakeLS, gitLS)
|   +-- pipeline/         # Orchestration pipelines (DataLakeIngestion, GitToBronze)
|-- databricks/
|   |-- 01_bronze_ingestion.py        # Raw data ingestion into Bronze Delta tables
|   |-- 02_silver_transformations.py  # Data cleansing, deduplication, and schema enforcement
|   |-- 03_gold_dlt_pipeline.py       # Delta Live Tables (DLT) curated business aggregations
|   +-- 04_streaming_cdc.py           # Structured Streaming & Change Data Capture (CDC) processing
+-- .gitignore
```

## Tech Stack
* **Orchestration & Ingestion:** Azure Data Factory (Parameterized Pipelines, Linked Services, Datasets)
* **Storage:** Azure Data Lake Storage Gen2 (ADLS Gen2) & Delta Lake
* **Processing & Transformation:** Azure Databricks, PySpark, Delta Live Tables (DLT), Spark Structured Streaming
* **Version Control:** Git, Azure DevOps, GitHub
