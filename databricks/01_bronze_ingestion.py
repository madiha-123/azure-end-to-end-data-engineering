# Databricks notebook source
# 01_bronze_ingestion.py
# Ingests raw Olympic datasets landed by ADF (GitToBronze & DataLakeIngestion)
# from ADLS Gen2 into Bronze Delta tables with audit metadata.

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name, lit

spark = SparkSession.builder.appName("Olympics2024_Bronze_Ingestion").getOrCreate()

# ADLS Gen2 configuration (using Databricks Secret Scope for security)
storage_account = "olympics2024datalake"
spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    dbutils.secrets.get(scope="olympics-kv-scope", key="adls-access-key"),
)

bronze_raw_path = f"abfss://bronze@{storage_account}.dfs.core.windows.net/raw/"
bronze_delta_path = f"abfss://bronze@{storage_account}.dfs.core.windows.net/delta/"

datasets = ["athletes", "coaches", "entries_gender", "medals", "teams"]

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
        .withColumn("pipeline_source", lit("ADF_GitToBronze"))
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
    print(f"[SUCCESS] Ingested {entity_name} into olympics_bronze.{entity_name}")


for dataset in datasets:
    ingest_raw_to_bronze(dataset)
