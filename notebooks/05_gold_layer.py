# Databricks notebook source
SILVER_PATH = "/Volumes/marketing_analytics/default/silver/sessions/"

# COMMAND ----------

df_silver = spark.read.parquet(SILVER_PATH)

# COMMAND ----------

print("Total rows:", df_silver.count())

df_silver.printSchema()

display(df_silver.limit(10))

# COMMAND ----------

from pyspark.sql import functions as F
# 1. Check transaction and revenue availability
df_silver.select(
    F.count("*").alias("total_sessions"),

    F.count("transactions").alias("non_null_transactions"),

    F.count(
        F.when(F.col("transactions") > 0, 1)
    ).alias("sessions_with_transactions"),

    F.count("transaction_revenue").alias("sessions_with_revenue"),

    F.sum("transactions").alias("total_transactions"),

    F.sum("transaction_revenue").alias("total_revenue")
).show()

# COMMAND ----------

df_silver.filter(
    F.col("transaction_revenue").isNotNull()
).select(
    "sessionId",
    "transactions",
    "transaction_revenue"
).show(20, truncate=False)

# COMMAND ----------

# First, define a reusable revenue expression:
from pyspark.sql import functions as F

revenue_sum = F.coalesce(
    F.sum("transaction_revenue"),
    F.lit(0)
)

# COMMAND ----------

# MAGIC %md
# MAGIC _Dataset 1: Channel performance_

# COMMAND ----------

# Which marketing channels generate the most sessions, transactions and revenue?
gold_channel = (
    df_silver
    .groupBy("channelGrouping")
    .agg(
        F.count("*").alias("total_sessions"),
        F.countDistinct("fullVisitorId").alias("unique_visitors"),
        revenue_sum.alias("total_revenue"),
        F.sum("is_bounced").alias("bounced_sessions")
    )
    .withColumn(
        "bounce_rate",
        F.round(
            F.col("bounced_sessions") /
            F.col("total_sessions") * 100, 2
        )
    )
    .withColumn(
        "revenue_per_session",
        F.round(
            F.col("total_revenue") /
            F.col("total_sessions"), 2
        )
    )
)

# Note: Transaction conversion rate here is transaction count divided by sessions. For the percentage of sessions that converted, use the sum of has_transaction divided by sessions instead.

# KPI: Total sessions, unique visitors, total revenue, bounced sessions, bounce rate and revenue per session.

# COMMAND ----------

gold_channel.printSchema()

# COMMAND ----------

display(gold_channel.show(20))

# COMMAND ----------

# MAGIC %md
# MAGIC _Dataset 2: Traffic source performance_

# COMMAND ----------

# Which sources and mediums generate the most valuable traffic?
gold_traffic_source = (
    df_silver
    .groupBy("source", "medium")
    .agg(
        F.count("*").alias("total_sessions"),
        F.countDistinct("fullVisitorId").alias("unique_visitors"),
        revenue_sum.alias("total_revenue")
    )
    .withColumn(
        "revenue_per_session",
        F.round(
            F.col("total_revenue") /
            F.col("total_sessions"), 2
        )
    )
)

# KPIs: Sessions, unique visitors, revenue and revenue per session

# COMMAND ----------

gold_traffic_source.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC _Dataset 3: Campaign performance_

# COMMAND ----------

# Which campaigns generate the highest revenue and transactions?
gold_campaign = (
    df_silver
    .groupBy("campaign", "source", "medium")
    .agg(
        F.count("*").alias("total_sessions"),
        F.countDistinct("fullVisitorId").alias("unique_visitors"),
        revenue_sum.alias("total_revenue")
    )
    .withColumn(
        "revenue_per_session",
        F.round(
            F.col("total_revenue") /
            F.col("total_sessions"), 2
        )
    )
)

# KPIs: Sessions, unique visitors, revenue and revenue per session.

# COMMAND ----------

gold_campaign.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC _Dataset 4: Device performance_

# COMMAND ----------

# Which devices generate the most transactions and revenue?
gold_device = (
    df_silver
    .groupBy("device_category")
    .agg(
        F.count("*").alias("total_sessions"),
        F.countDistinct("fullVisitorId").alias("unique_visitors"),
        F.sum("pageviews").alias("total_pageviews"),
        revenue_sum.alias("total_revenue")
    )
    .withColumn(
        "revenue_per_session",
        F.round(
            F.col("total_revenue") /
            F.col("total_sessions"), 2
        )
    )
)

# KPIs: Sessions, unique visitors, pageviews, revenue and revenue per session.

# COMMAND ----------

gold_device.printSchema()

# COMMAND ----------

display(gold_device.show(20))

# COMMAND ----------

# MAGIC %md
# MAGIC _Dataset 5: Geographic performance_

# COMMAND ----------

# Which countries generate the highest revenue?
gold_geography = (
    df_silver
    .groupBy("country", "region", "city")
    .agg(
        F.count("*").alias("total_sessions"),
        F.countDistinct("fullVisitorId").alias("unique_visitors"),
        revenue_sum.alias("total_revenue")
    )
    .withColumn(
        "revenue_per_session",
        F.round(
            F.col("total_revenue") /
            F.col("total_sessions"), 2
        )
    )
)
# KPIs: Sessions, unique visitors, revenue and revenue per session.

# COMMAND ----------

gold_geography.printSchema()
display(gold_geography.show(20))

# COMMAND ----------

# MAGIC %md
# MAGIC _Dataset 6: Monthly revenue_

# COMMAND ----------

# How is revenue changing over time?
gold_monthly = (
    df_silver
    .groupBy(
        F.year("session_date").alias("year"),
        F.month("session_date").alias("month")
    )
    .agg(
        F.count("*").alias("total_sessions"),
        F.countDistinct("fullVisitorId").alias("unique_visitors"),
        revenue_sum.alias("total_revenue")
    )
    .withColumn(
        "revenue_per_session",
        F.round(
            F.col("total_revenue") /
            F.col("total_sessions"), 2
        )
    )
    .orderBy("year", "month")
)

# KPIs: Monthly sessions, unique visitors, revenue and revenue per session.

# COMMAND ----------

gold_monthly.printSchema()

# COMMAND ----------

display(gold_monthly.show(20))

# COMMAND ----------

# MAGIC %md
# MAGIC **_Save all Gold datasets_**

# COMMAND ----------

GOLD_PATH = "/Volumes/marketing_analytics/default/gold/sessions/"

gold_datasets = {
    "channel_performance": gold_channel,
    "traffic_source": gold_traffic_source,
    "campaign_performance": gold_campaign,
    "device_performance": gold_device,
    "geography_performance": gold_geography,
    "monthly_revenue": gold_monthly
}

for name, dataset in gold_datasets.items():

    (
        dataset.write
        .format("parquet")
        .mode("overwrite")
        .option("compression", "snappy")
        .save(f"{GOLD_PATH}/{name}")
    )

    print(f"Saved: {name}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW STORAGE CREDENTIALS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW EXTERNAL LOCATIONS;

# COMMAND ----------

