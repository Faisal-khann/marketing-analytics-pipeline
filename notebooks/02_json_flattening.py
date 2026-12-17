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

print("Column Names:")
print(df_raw.columns)

# COMMAND ----------

# Check the column that contain json value
import json

def is_json(val):
  if not val or not isinstance(val, str):
    return False
  val = val.strip()
  if not (
      (val.startswith("{") and val.endswith("}"))
      or (val.startswith("[") and val.endswith("]"))
  ):
    return False
  try:
    json.loads(val)
    return True
  except Exception:
    return False


# Sample 100 rows to avoid scanning the entire file
sample = df_raw.limit(100).collect()

json_cols = [
    col
    for col in df_raw.columns
    if any(is_json(row[col]) for row in sample if row[col] is not None)
]

print(json_cols)

# COMMAND ----------

# Define explicit schemas
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    BooleanType
)

device_schema = StructType([
    StructField("browser", StringType(), True),
    StructField("browserVersion", StringType(), True),
    StructField("browserSize", StringType(), True),
    StructField("operatingSystem", StringType(), True),
    StructField("operatingSystemVersion", StringType(), True),
    StructField("isMobile", BooleanType(), True),
    StructField("deviceCategory", StringType(), True)
])

geo_schema = StructType([
    StructField("continent", StringType(), True),
    StructField("subContinent", StringType(), True),
    StructField("country", StringType(), True),
    StructField("region", StringType(), True),
    StructField("metro", StringType(), True),
    StructField("city", StringType(), True),
    StructField("cityId", StringType(), True),
    StructField("networkDomain", StringType(), True)
])

totals_schema = StructType([
    StructField("visits", StringType(), True),
    StructField("hits", StringType(), True),
    StructField("pageviews", StringType(), True),
    StructField("bounces", StringType(), True),
    StructField("newVisits", StringType(), True),
    StructField("transactions", StringType(), True),
    StructField("transactionRevenue", StringType(), True)
])

traffic_schema = StructType([
    StructField("campaign", StringType(), True),
    StructField("source", StringType(), True),
    StructField("medium", StringType(), True),
    StructField("keyword", StringType(), True),
    StructField("adContent", StringType(), True),
    StructField("isTrueDirect", BooleanType(), True)
])

# COMMAND ----------

# Parse JSON columns
df_parsed = (
    df_raw
    .withColumn(
        "device_json",
        F.from_json("device", device_schema)
    )
    .withColumn(
        "geo_json",
        F.from_json("geoNetwork", geo_schema)
    )
    .withColumn(
        "totals_json",
        F.from_json("totals", totals_schema)
    )
    .withColumn(
        "traffic_json",
        F.from_json("trafficSource", traffic_schema)
    )
)

# COMMAND ----------

totals_schema

# COMMAND ----------

df_raw.select("totals").show(10, truncate=False)

# COMMAND ----------

df_parsed.select(
    "totals",
    "totals_json",
    F.get_json_object("totals", "$.transactions").alias("raw_transactions")
).show(20, truncate=False)

# COMMAND ----------

df_raw.select(
    F.count("*").alias("total_sessions"),

    F.count(
        F.when(
            F.get_json_object("totals", "$.transactions").isNotNull(), 1
        )
    ).alias("sessions_with_transaction_field"),

    F.count(
        F.when(
            F.get_json_object("totals", "$.transactions").cast("int") > 0, 1
        )
    ).alias("sessions_with_transactions"),

    F.count(
        F.when(
            F.get_json_object("totals", "$.transactionRevenue").isNotNull(), 1
        )
    ).alias("sessions_with_revenue")
).show()

# COMMAND ----------

# Check whether those 11,515 revenue values are positive
df_raw.select(
    F.count("*").alias("total_sessions"),
    F.count(
        F.when(
            F.get_json_object("totals", "$.transactionRevenue").cast("double") > 0,
            1
        )
    ).alias("sessions_with_positive_revenue"),
    F.min(
        F.get_json_object("totals", "$.transactionRevenue").cast("double")
    ).alias("minimum_revenue_raw"),
    F.max(
        F.get_json_object("totals", "$.transactionRevenue").cast("double")
    ).alias("maximum_revenue_raw")
).show()

# COMMAND ----------

# Extract nested fields
df_flat = df_parsed.select(

    "channelGrouping",
    "date",
    "fullVisitorId",
    "sessionId",
    "visitId",
    "visitNumber",
    "visitStartTime",
    "socialEngagementType",

    F.col("device_json.browser").alias("browser"),
    F.col("device_json.operatingSystem").alias("operating_system"),
    F.col("device_json.deviceCategory").alias("device_category"),
    F.col("device_json.isMobile").alias("is_mobile"),

    F.col("geo_json.continent").alias("continent"),
    F.col("geo_json.subContinent").alias("sub_continent"),
    F.col("geo_json.country").alias("country"),
    F.col("geo_json.region").alias("region"),
    F.col("geo_json.city").alias("city"),

    F.col("totals_json.visits").alias("visits"),
    F.col("totals_json.hits").alias("hits"),
    F.col("totals_json.pageviews").alias("pageviews"),
    F.col("totals_json.bounces").alias("bounces"),
    F.col("totals_json.newVisits").alias("new_visits"),
    F.col("totals_json.transactions").alias("transactions"),
    F.col("totals_json.transactionRevenue").alias("transaction_revenue_raw"),

    F.col("traffic_json.campaign").alias("campaign"),
    F.col("traffic_json.source").alias("source"),
    F.col("traffic_json.medium").alias("medium"),
    F.col("traffic_json.keyword").alias("keyword"),
    F.col("traffic_json.adContent").alias("ad_content"),
    F.col("traffic_json.isTrueDirect").alias("is_true_direct")
)

# COMMAND ----------

df_flat.select(
    "transactions",
    "transaction_revenue_raw"
).show(30, truncate=False)

# COMMAND ----------

# Inspect the flattened result
df_flat.printSchema()

display(df_flat.limit(20))

# COMMAND ----------

display(df_flat.limit(1000))

