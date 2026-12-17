# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE EXTERNAL VOLUME
# MAGIC marketing_analytics.default.marketing_s3_volume
# MAGIC LOCATION 's3://marketing-analytics-faisal/marketing-analytics/';

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE VOLUME
# MAGIC marketing_analytics.default.marketing_s3_volume;
# MAGIC

# COMMAND ----------

# Databricks source
SILVER_SOURCE = "/Volumes/marketing_analytics/default/silver/sessions/"
GOLD_SOURCE = "/Volumes/marketing_analytics/default/gold/sessions/"

# S3-backed External Volume
S3_BASE = "/Volumes/marketing_analytics/default/marketing_s3_volume/"

# S3 destinations
SILVER_DEST = S3_BASE + "silver/sessions/"
GOLD_DEST = S3_BASE + "gold/sessions/"

# COMMAND ----------

# Transfer silver
df_silver = spark.read.parquet(SILVER_SOURCE)

(
    df_silver.write
    .format("parquet")
    .mode("overwrite")
    .option("compression", "snappy")
    .save(SILVER_DEST)
)

# COMMAND ----------

# Transfer all six datasets to S3

# Databricks Gold source
GOLD_SOURCE = "/Volumes/marketing_analytics/default/gold/sessions/"

# AWS S3-backed External Volume
S3_BASE = "/Volumes/marketing_analytics/default/marketing_s3_volume/"

# S3 Gold destination
GOLD_DEST = S3_BASE + "gold/sessions/"

gold_datasets = [
    "channel_performance",
    "traffic_source",
    "campaign_performance",
    "device_performance",
    "geography_performance",
    "monthly_revenue"
]

for name in gold_datasets:

    source_path = GOLD_SOURCE + name + "/"
    destination_path = GOLD_DEST + name + "/"

    df = spark.read.parquet(source_path)

    (
        df.write
        .format("parquet")
        .mode("overwrite")
        .option("compression", "snappy")
        .save(destination_path)
    )

    print(f"Transferred: {name} | Rows: {df.count()}")

# COMMAND ----------

# verify the transfer
for name in gold_datasets:

    source = spark.read.parquet(GOLD_SOURCE + name + "/")
    destination = spark.read.parquet(GOLD_DEST + name + "/")

    source_count = source.count()
    destination_count = destination.count()

    print(
        f"{name}: "
        f"Source={source_count}, "
        f"S3={destination_count}, "
        f"Match={source_count == destination_count}"
    )

# COMMAND ----------

path = "/Volumes/marketing_analytics/default/marketing_s3_volume/gold/sessions/channel_performance/"

# List files
display(dbutils.fs.ls(path))

# Read the actual Parquet dataset
df = spark.read.parquet(path)

print("Schema:")
df.printSchema()

print("Total rows:", df.count())

display(df.limit(10))

# COMMAND ----------

files = dbutils.fs.ls(path)

parquet_file = [
    f.path for f in files
    if f.path.endswith(".parquet")
][0]

binary = spark.read.format("binaryFile").load(parquet_file)

display(
    binary.selectExpr(
        "hex(substring(content, 1, 4)) AS header",
        "hex(substring(content, length(content)-3, 4)) AS footer"
    )
)

# COMMAND ----------

df.printSchema()