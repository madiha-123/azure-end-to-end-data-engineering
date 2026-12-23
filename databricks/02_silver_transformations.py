# Databricks notebook source
# 02_silver_transformations.py
# Cleans, standardizes, casts types, and deduplicates Bronze Delta tables
# into curated Silver Delta tables.

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, initcap, trim, upper

spark = SparkSession.builder.appName("Olympics2024_Silver_Transformations").getOrCreate()

storage_account = "olympics2024datalake"
silver_delta_path = f"abfss://silver@{storage_account}.dfs.core.windows.net/delta/"

spark.sql("CREATE DATABASE IF NOT EXISTS olympics_silver")


def write_silver_table(df, entity_name: str) -> None:
    target_path = f"{silver_delta_path}{entity_name}/"
    df_with_audit = df.withColumn("silver_processed_timestamp", current_timestamp())

    (
        df_with_audit.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS olympics_silver.{entity_name}
        USING DELTA
        LOCATION '{target_path}'
        """
    )
    print(f"[SUCCESS] Transformed and saved olympics_silver.{entity_name}")


# 1. Clean & Deduplicate Athletes
df_athletes = (
    spark.table("olympics_bronze.athletes")
    .select(
        initcap(trim(col("PersonName"))).alias("athlete_name"),
        initcap(trim(col("Country"))).alias("country"),
        initcap(trim(col("Discipline"))).alias("discipline"),
    )
    .dropna(subset=["athlete_name", "country"])
    .dropDuplicates(["athlete_name", "country", "discipline"])
)
write_silver_table(df_athletes, "athletes")

# 2. Clean & Deduplicate Coaches
df_coaches = (
    spark.table("olympics_bronze.coaches")
    .select(
        initcap(trim(col("Name"))).alias("coach_name"),
        initcap(trim(col("Country"))).alias("country"),
        initcap(trim(col("Discipline"))).alias("discipline"),
        trim(col("Event")).alias("event"),
    )
    .dropna(subset=["coach_name", "country"])
    .dropDuplicates(["coach_name", "country", "discipline", "event"])
)
write_silver_table(df_coaches, "coaches")

# 3. Cast & Validate Entries by Gender
df_gender = (
    spark.table("olympics_bronze.entries_gender")
    .select(
        initcap(trim(col("Discipline"))).alias("discipline"),
        col("Female").cast("int").alias("female_count"),
        col("Male").cast("int").alias("male_count"),
        col("Total").cast("int").alias("total_count"),
    )
    .fillna(0, subset=["female_count", "male_count", "total_count"])
    .dropDuplicates(["discipline"])
)
write_silver_table(df_gender, "entries_gender")

# 4. Cast & Validate Medals Tally
df_medals = (
    spark.table("olympics_bronze.medals")
    .select(
        col("Rank").cast("int").alias("rank"),
        initcap(trim(col("TeamCountry"))).alias("country"),
        col("Gold").cast("int").alias("gold"),
        col("Silver").cast("int").alias("silver"),
        col("Bronze").cast("int").alias("bronze"),
        col("Total").cast("int").alias("total_medals"),
        col("Rank by Total").cast("int").alias("rank_by_total"),
    )
    .dropna(subset=["country"])
    .dropDuplicates(["country"])
)
write_silver_table(df_medals, "medals")

# 5. Clean & Deduplicate Teams
df_teams = (
    spark.table("olympics_bronze.teams")
    .select(
        initcap(trim(col("TeamName"))).alias("team_name"),
        initcap(trim(col("Discipline"))).alias("discipline"),
        initcap(trim(col("Country"))).alias("country"),
        upper(trim(col("Event"))).alias("event"),
    )
    .dropna(subset=["team_name", "country"])
    .dropDuplicates(["team_name", "discipline", "event"])
)
write_silver_table(df_teams, "teams")
