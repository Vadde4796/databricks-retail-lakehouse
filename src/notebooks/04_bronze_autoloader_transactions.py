# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Bronze: Auto Loader (transactions)
# MAGIC
# MAGIC **Auto Loader** (`cloudFiles`) incrementally ingests new files as they land, tracking progress in a
# MAGIC checkpoint so each file is processed exactly once. Used here for the high-volume daily
# MAGIC transaction feed (JSON).
# MAGIC
# MAGIC Features shown:
# MAGIC - **Schema inference + tracking** (`schemaLocation`) with ID columns pinned to STRING via `schemaHints`
# MAGIC - **Schema evolution** (`addNewColumns`): when `payment_method` appears (from 2017-02-15) the stream
# MAGIC   stops once, records the new column, and succeeds on retry (the job task has retries enabled)
# MAGIC - **Rescued data**: values that don't fit the schema land in `_rescued_data` instead of being lost
# MAGIC - **Partition column** `date` taken from the `date=YYYY-MM-DD` folder names
# MAGIC - `trigger(availableNow=True)`: process everything new, then stop — batch cost, streaming semantics

# COMMAND ----------

dbutils.widgets.text("catalog", "")   # passed by the job
dbutils.widgets.text("landing", "")   # passed by the job, e.g. /Volumes/<catalog>/landing/raw_files
CATALOG = dbutils.widgets.get("catalog")
LANDING = dbutils.widgets.get("landing")
assert CATALOG and LANDING, "Set the catalog and landing parameters"

TARGET = f"{CATALOG}.bronze.transactions"
CHECKPOINT = f"/Volumes/{CATALOG}/ops/checkpoints/bronze_transactions"

from pyspark.sql import functions as F

# COMMAND ----------

stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.schemaHints",
            "household_id STRING, store_id STRING, basket_id STRING, product_id STRING, "
            "transaction_timestamp TIMESTAMP")
    .load(f"{LANDING}/transactions/")
    .select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )
)

query = (
    stream.writeStream
    .option("checkpointLocation", f"{CHECKPOINT}/_checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TARGET)
)
query.awaitTermination()

# COMMAND ----------

spark.sql(f"COMMENT ON TABLE {TARGET} IS 'Bronze: raw daily transactions (JSON) loaded with Auto Loader'")
display(spark.sql(f"""
    SELECT date, count(*) AS rows, count_if(_rescued_data IS NOT NULL) AS rescued_rows
    FROM {TARGET} GROUP BY date ORDER BY date
"""))
