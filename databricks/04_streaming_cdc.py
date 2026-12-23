# Databricks notebook source
# 04_streaming_cdc.py
# Real-time Spark Structured Streaming pipeline applying Change Data Capture (CDC)
# upserts and deletes into the Gold Delta table via Delta Lake MERGE INTO.

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

spark = SparkSession.builder.appName("Olympics2024_Streaming_CDC").getOrCreate()

storage_account = "olympics2024datalake"
cdc_landing_path = f"abfss://bronze@{storage_account}.dfs.core.windows.net/cdc_events/medals/"
checkpoint_path = f"abfss://gold@{storage_account}.dfs.core.windows.net/checkpoints/medals_cdc/"
gold_medals_path = f"abfss://gold@{storage_account}.dfs.core.windows.net/delta/medals_live/"

cdc_schema = StructType(
    [
        StructField("operation", StringType(), False),  # INSERT, UPDATE, DELETE
        StructField("rank", IntegerType(), True),
        StructField("country", StringType(), False),
        StructField("gold", IntegerType(), True),
        StructField("silver", IntegerType(), True),
        StructField("bronze", IntegerType(), True),
        StructField("total_medals", IntegerType(), True),
    ]
)

# Initialize target Delta table if it does not exist yet
if not DeltaTable.isDeltaTable(spark, gold_medals_path):
    (
        spark.table("olympics_silver.medals")
        .select("rank", "country", "gold", "silver", "bronze", "total_medals")
        .withColumn("last_updated", current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .save(gold_medals_path)
    )


def apply_cdc_batch(micro_batch_df, batch_id: int) -> None:
    if micro_batch_df.isEmpty():
        return

    # Keep latest operation per country within the micro-batch
    deduped_updates = micro_batch_df.dropDuplicates(["country"]).withColumn(
        "last_updated", current_timestamp()
    )

    gold_table = DeltaTable.forPath(spark, gold_medals_path)

    (
        gold_table.alias("target")
        .merge(deduped_updates.alias("source"), "target.country = source.country")
        .whenMatchedDelete(condition="source.operation = 'DELETE'")
        .whenMatchedUpdate(
            condition="source.operation IN ('INSERT', 'UPDATE')",
            set={
                "rank": "source.rank",
                "gold": "source.gold",
                "silver": "source.silver",
                "bronze": "source.bronze",
                "total_medals": "source.total_medals",
                "last_updated": "source.last_updated",
            },
        )
        .whenNotMatchedInsert(
            condition="source.operation IN ('INSERT', 'UPDATE')",
            values={
                "rank": "source.rank",
                "country": "source.country",
                "gold": "source.gold",
                "silver": "source.silver",
                "bronze": "source.bronze",
                "total_medals": "source.total_medals",
                "last_updated": "source.last_updated",
            },
        )
        .execute()
    )
    print(f"[CDC BATCH {batch_id}] Processed {deduped_updates.count()} events.")


cdc_stream = (
    spark.readStream.format("json")
    .schema(cdc_schema)
    .option("maxFilesPerTrigger", 1)
    .load(cdc_landing_path)
)

query = (
    cdc_stream.writeStream.foreachBatch(apply_cdc_batch)
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()
