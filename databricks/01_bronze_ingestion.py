# Databricks notebook source
# 01_bronze_ingestion.py
# Parameterized ingestion notebook using dbutils.widgets for metadata-driven Bronze loading.

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name, lit

spark = SparkSession.builder.appName("Olympics2024_Bronze_Ingestion").getOrCreate()

# Notebook parameters passed dynamically by Azure Data Factory
dbutils.widgets.text("storage_account", "olympics2024datalake", "ADLS Gen2 Storage Account")
dbutils.widgets.text("dataset_list", "athletes,coaches,entries_gender,medals,teams", "Comma-Separated Datasets")
dbutils.widgets.text("pipeline_run_id", "manual_run", "ADF Pipeline Run ID")

storage_account = dbutils.widgets.get("storage_account")
datasets = [d.strip() for d in dbutils.widgets.get("dataset_list").split(",") if d.strip()]
pipeline_run_id = dbutils.widgets.get("pipeline_run_id")

spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    dbutils.secrets.get(scope="olympics-kv-scope", key="adls-access-key"),
)

bronze_raw_path = f"abfss://bronze@{storage_account}.dfs.core.windows.net/raw/"
bronze_delta_path = f"abfss://bronze@{storage_account}.dfs.core.windows.net/delta/"

spark.sql("CREATE DATABASE IF NOT EXISTS olympics_bronze")

def ingest_raw_to_bronze(entity_name: str) -> None:
    raw_entity_path = f"{bronze_raw_path}{entity_name}/"
    target_delta_path = f"{bronze_delta_path}{entity_name}/"

    df_raw = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load(raw_entity_path)
    )

    df_bronze = (
        df_raw.withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file", input_file_name())
        .withColumn("adf_run_id", lit(pipeline_run_id))
    )

    (
        df_bronze.write.format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .save(target_delta_path)
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS olympics_bronze.{entity_name}
        USING DELTA
        LOCATION '{target_delta_path}'
        """
    )
    print(f"[SUCCESS] Ingested {entity_name} (Run ID: {pipeline_run_id})")

for dataset in datasets:
    ingest_raw_to_bronze(dataset)
