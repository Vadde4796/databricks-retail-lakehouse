# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Bronze: COPY INTO (reference data)
# MAGIC
# MAGIC **COPY INTO** is a SQL command for batch, idempotent file loading: it remembers which files it
# MAGIC already loaded, so re-running only picks up new files. Good fit for reference data that arrives
# MAGIC occasionally as full snapshots.
# MAGIC
# MAGIC | Bronze table | Landing folder | Format |
# MAGIC |---|---|---|
# MAGIC | `bronze.stores` | `stores/` | CSV |
# MAGIC | `bronze.products` | `products/` | Parquet |
# MAGIC | `bronze.campaign_descriptions` | `campaign_descriptions/` | CSV |
# MAGIC
# MAGIC Every row gets `_source_file` and `_ingested_at` for lineage and debugging.

# COMMAND ----------

dbutils.widgets.text("catalog", "")   # passed by the job
dbutils.widgets.text("landing", "")   # passed by the job, e.g. /Volumes/<catalog>/landing/raw_files
CATALOG = dbutils.widgets.get("catalog")
LANDING = dbutils.widgets.get("landing")
assert CATALOG and LANDING, "Set the catalog and landing parameters"

SOURCES = [
    # table,                 folder,                   format,    format options
    ("stores",                "stores",                 "CSV",     "'header' = 'true', 'inferSchema' = 'true'"),
    ("products",              "products",               "PARQUET", ""),
    ("campaign_descriptions", "campaign_descriptions",  "CSV",     "'header' = 'true', 'inferSchema' = 'true'"),
]

# COMMAND ----------

results = []
for table, folder, fmt, opts in SOURCES:
    target = f"{CATALOG}.bronze.{table}"
    # Schemaless table: COPY INTO infers the schema on first load (mergeSchema).
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} COMMENT 'Bronze: raw {table} loaded with COPY INTO'")
    sql = f"""
        COPY INTO {target}
        FROM (
          SELECT *,
                 _metadata.file_path  AS _source_file,
                 current_timestamp()  AS _ingested_at
          FROM '{LANDING}/{folder}/'
        )
        FILEFORMAT = {fmt}
        {f"FORMAT_OPTIONS ({opts})" if opts else ""}
        COPY_OPTIONS ('mergeSchema' = 'true')
    """
    print(sql)
    r = spark.sql(sql).collect()[0].asDict()
    results.append({"table": target, **r})

display(spark.createDataFrame(results))

# COMMAND ----------

# MAGIC %md Re-run this notebook: `num_inserted_rows` will be 0 — COPY INTO skips files it already loaded.
