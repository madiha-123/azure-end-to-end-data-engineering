# Databricks notebook source
# 03_gold_dlt_pipeline.py
# Declarative Delta Live Tables (DLT) pipeline with data quality expectations
# and Gold-layer analytical aggregations for BI reporting.

import dlt
from pyspark.sql.functions import col, count, round, sum


@dlt.table(
    name="gold_country_medal_performance",
    comment="Gold summary combining country medal counts with athlete & team participation.",
)
@dlt.expect_or_drop("valid_country", "country IS NOT NULL")
@dlt.expect("non_negative_medals", "total_medals >= 0")
def gold_country_medal_performance():
    medals = spark.read.table("olympics_silver.medals")
    athletes = (
        spark.read.table("olympics_silver.athletes")
        .groupBy("country")
        .agg(count("athlete_name").alias("total_athletes"))
    )

    return (
        medals.join(athletes, on="country", how="left")
        .fillna(0, subset=["total_athletes"])
        .select(
            col("rank"),
            col("country"),
            col("gold"),
            col("silver"),
            col("bronze"),
            col("total_medals"),
            col("total_athletes"),
            round(col("total_medals") / col("total_athletes"), 3).alias("medals_per_athlete"),
        )
        .orderBy(col("rank").asc())
    )


@dlt.table(
    name="gold_discipline_gender_ratio",
    comment="Gold analytics showing gender participation ratios across Olympic disciplines.",
)
@dlt.expect_or_drop("valid_total_participants", "total_count > 0")
def gold_discipline_gender_ratio():
    gender_df = spark.read.table("olympics_silver.entries_gender")

    return gender_df.select(
        col("discipline"),
        col("female_count"),
        col("male_count"),
        col("total_count"),
        round((col("female_count") / col("total_count")) * 100, 2).alias("female_percentage"),
        round((col("male_count") / col("total_count")) * 100, 2).alias("male_percentage"),
    ).orderBy(col("total_count").desc())
