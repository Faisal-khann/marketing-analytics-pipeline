# Databricks notebook source
# MAGIC %run "/Users/thisside.faisalkhan@gmail.com/marketing analytics/02_json_flattening"

# COMMAND ----------

# Convert date and timestamp
df_clean = (
    df_flat
    .withColumn(
        "session_date",
        F.to_date(F.col("date"), "yyyyMMdd")
    )
    .withColumn(
        "session_timestamp",
        F.to_timestamp(
            F.from_unixtime(F.col("visitStartTime").cast("long"))
        )
    )
)

# COMMAND ----------

# Convert numerical fields
df_clean = (
    df_clean
    .withColumn("visit_number", F.col("visitNumber").cast("integer"))
    .withColumn("pageviews", F.col("pageviews").cast("integer"))
    .withColumn("hits", F.col("hits").cast("integer"))
    .withColumn("transactions", F.col("transactions").cast("integer"))
    .withColumn("bounces", F.col("bounces").cast("integer"))
    .withColumn("new_visits", F.col("new_visits").cast("integer"))
    .withColumn("visits", F.col("visits").cast("integer"))
)

# COMMAND ----------

display(df_clean.limit(10))

# COMMAND ----------

# Handle revenue correctly
df_clean = (
    df_clean
    .withColumn(
        "transaction_revenue",
        (
            F.col("transaction_revenue_raw").cast("decimal(20,0)")
            / F.lit(1000000)
        ).cast("decimal(20,6)")
    )
)

# COMMAND ----------

# select multiple columns
cols = ["transaction_revenue_raw", "transaction_revenue"]
df_clean.select(cols).show()

# COMMAND ----------

# Standardize campaign values
df_clean = df_clean.withColumn(
    "campaign",
    F.when(
        F.col("campaign").isNull() |
        (F.trim(F.col("campaign")) == "") |
        (F.col("campaign") == "(not set)"),
        "Not Set"
    ).otherwise(F.trim(F.col("campaign")))
)

# COMMAND ----------

df_clean.select(
    F.count("*").alias("total_sessions"),
    F.max("transactions").alias("max_transactions"),
    F.sum("transactions").alias("total_transactions"),
    F.count(
        F.when(F.col("transactions") > 0, True)
    ).alias("sessions_with_transactions"),
    F.count(
        F.when(F.col("transactions").isNull(), True)
    ).alias("null_transactions")
).show()

# COMMAND ----------

# Create business flags
df_clean = (
    df_clean
    .withColumn(
        "is_bounced",
        F.when(F.col("bounces") > 0, 1).otherwise(0)
    )
    .withColumn(
        "is_new_visit",
        F.when(F.col("new_visits") > 0, 1).otherwise(0)
    )
    .withColumn(
        "has_transaction",
        F.when(F.col("transactions") > 0, 1).otherwise(0)
    )
    .withColumn(
        "is_returning_visit",
        F.when(F.col("visit_number") > 1, 1).otherwise(0)
    )
)

# COMMAND ----------

# Create a data quality summary
df_clean.select(
    F.count("*").alias("total_rows"),
    F.countDistinct("fullVisitorId").alias("unique_visitors"),
    F.countDistinct("sessionId").alias("unique_sessions"),
    F.sum("transactions").alias("total_transactions"),
    F.sum("transaction_revenue").alias("total_revenue"),
    F.sum("is_bounced").alias("bounced_sessions")
).show(truncate=False)

# COMMAND ----------

# Step 8: Identify invalid records
df_invalid = df_clean.filter(
    F.col("fullVisitorId").isNull() |
    F.col("session_date").isNull() |
    F.col("visitId").isNull()
)

df_valid = df_clean.filter(
    F.col("fullVisitorId").isNotNull() &
    F.col("session_date").isNotNull() &
    F.col("visitId").isNotNull()
)

# COMMAND ----------

# Investigate duplicates
duplicate_sessions = (
    df_valid
    .groupBy("sessionId")
    .count()
    .filter(F.col("count") > 1)
)

display(duplicate_sessions)

# COMMAND ----------

df_deduped = df_valid.dropDuplicates(["sessionId"])

# COMMAND ----------

# Verify duplicates are gone
df_deduped.groupBy("sessionId").count().filter(F.col("count") > 1).show()

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS marketing_analytics.default.analytics_data;

# COMMAND ----------

BASE_PATH = "/Volumes/marketing_analytics/default/analytics_data/"

CLEANED_PATH = BASE_PATH + "cleaned_sessions/"
SILVER_PATH = BASE_PATH + "silver/sessions/"
GOLD_PATH = BASE_PATH + "gold/"

# COMMAND ----------

df_deduped.write \
    .mode("overwrite") \
    .parquet(CLEANED_PATH)