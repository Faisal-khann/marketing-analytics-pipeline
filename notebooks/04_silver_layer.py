# Databricks notebook source
BASE_PATH = "/Volumes/marketing_analytics/default/analytics_data/"

CLEANED_PATH = BASE_PATH + "cleaned_sessions/"

# COMMAND ----------

df_clean = spark.read.parquet(CLEANED_PATH)

print("Rows:", df_clean.count())

df_clean.printSchema()

display(df_clean.limit(10))

# COMMAND ----------

# Add date partition columns
from pyspark.sql import functions as F

df_silver = (
    df_clean
    .withColumn("session_year", F.year("session_date"))
    .withColumn("session_month", F.month("session_date"))
)


# COMMAND ----------

silver_columns = [
    "fullVisitorId",
    "sessionId",
    "visitId",
    "session_date",
    "session_timestamp",
    "visit_number",

    "channelGrouping",
    "source",
    "medium",
    "campaign",
    "keyword",
    "ad_content",

    "browser",
    "operating_system",
    "device_category",
    "is_mobile",

    "continent",
    "sub_continent",
    "country",
    "region",
    "city",

    "pageviews",
    "hits",
    "transactions",
    "transaction_revenue",
    "bounces",
    "new_visits",

    "is_bounced",
    "is_new_visit",
    "has_transaction",
    "is_returning_visit",

    "session_year",
    "session_month"
]

# Use only columns that actually exist in the source-derived dataframe.
silver_columns = [c for c in silver_columns if c in df_silver.columns]

df_silver = df_silver.select(*silver_columns)

# COMMAND ----------

print("Silver rows:", df_silver.count())

print(
    "Unique sessions:",
    df_silver.select("sessionId").distinct().count()
)

print(
    "Null session IDs:",
    df_silver.filter(
        F.col("sessionId").isNull()
    ).count()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS marketing_analytics.default.silver;
# MAGIC
# MAGIC CREATE VOLUME IF NOT EXISTS marketing_analytics.default.gold;

# COMMAND ----------

SILVER_PATH = "/Volumes/marketing_analytics/default/silver/sessions/"

(
    df_silver.write
    .format("parquet")
    .mode("overwrite")
    .option("compression", "snappy")
    .partitionBy("session_year", "session_month")
    .save(SILVER_PATH)
)

# COMMAND ----------

df_silver_check = spark.read.parquet(SILVER_PATH)

print("Silver Records:", df_silver_check.count())

display(df_silver_check.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC _Write Silver as a single CSV_

# COMMAND ----------

SILVER_PATH = "/Volumes/marketing_analytics/default/silver/sessions/"

# COMMAND ----------

df_silver = spark.read.parquet(SILVER_PATH)

print("Total rows:", df_silver.count())
df_silver.printSchema()
display(df_silver.limit(5))

# COMMAND ----------

CSV_PATH = "/Volumes/marketing_analytics/default/silver/csv_export/"

(
    df_silver
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .option("nullValue", "")
    .option("quote", '"')
    .option("escape", '"')
    .csv(CSV_PATH)
)

# COMMAND ----------

df_silver.printSchema()
print(df_silver.columns)

# COMMAND ----------

