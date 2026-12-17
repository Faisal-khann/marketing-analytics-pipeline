# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import *

FILE_PATH = "/Volumes/marketing_analytics/default/raw_data/train.csv"

df_raw = (
    spark.read
    .format("csv")
    .option("header", True)
    .option("inferSchema", False)
    .option("quote", '"')
    .option("escape", '"')
    .option("mode", "PERMISSIVE")
    .load(FILE_PATH)
)

# COMMAND ----------

print("Total Rows:", df_raw.count())

print("Total Columns:", len(df_raw.columns))

print("Column Names:")
print(df_raw.columns)

df_raw.printSchema()

# COMMAND ----------

display(df_raw.limit(10))

# COMMAND ----------

# Check Channel distribution
df_raw.groupBy("channelGrouping") \
    .agg(F.count("*").alias("total_sessions")) \
    .orderBy(F.desc("total_sessions")) \
    .show(truncate=False)

# COMMAND ----------

# check the traffic source
df_raw.select("trafficSource") \
    .distinct() \
    .show(20, truncate=False)

# COMMAND ----------

# Check missing values
null_counts = df_raw.select([
    F.count(
        F.when(
            F.col(c).isNull() | (F.trim(F.col(c)) == ""),
                1
        )
    ).alias(c)
    for c in df_raw.columns if c != ""
])

display(null_counts)

# COMMAND ----------

# Check duplicate records
df_raw.groupBy("fullVisitorId", "visitId") \
    .count() \
    .filter(F.col("count") > 1) \
    .show(20, truncate=False)