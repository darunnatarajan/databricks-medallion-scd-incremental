# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze — incremental file ingestion with Auto Loader
# MAGIC
# MAGIC Auto Loader keeps a checkpoint of every file it has read, so each run picks up
# MAGIC **only the new files** in the landing Volume. `trigger(availableNow=True)` processes
# MAGIC everything new and then stops, which makes a streaming source behave like a batch job.
# MAGIC
# MAGIC Bronze keeps every column as a **string**, exactly as received, plus three metadata columns:
# MAGIC
# MAGIC | Column | Why |
# MAGIC |---|---|
# MAGIC | `_ingested_at` | when this row reached bronze; silver's watermark reads it |
# MAGIC | `_source_file` | which file the row came from, for debugging |
# MAGIC | `_rescued_data` | values that didn't fit the schema, kept instead of dropped |

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "retail_scd", "Catalog")
CATALOG = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/landing/_checkpoints"

SCHEMAS = {
    "customers": "customer_id STRING, name STRING, email STRING, city STRING, tier STRING, updated_at STRING",
    "orders":    "order_id STRING, customer_id STRING, order_ts STRING, amount STRING, status STRING, updated_at STRING",
}

# COMMAND ----------

def ingest(entity: str) -> int:
    target = f"{CATALOG}.bronze.{entity}_raw"
    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", True)
        .option("pathGlobFilter", "*.csv")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(SCHEMAS[entity])
        .load(f"{LANDING}/{entity}")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
        .option("checkpointLocation", f"{CHECKPOINTS}/{entity}")
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()
    rows = query.lastProgress["numInputRows"] if query.lastProgress else 0
    print(f"{target:<35} +{rows} rows")
    return rows

for entity in SCHEMAS:
    ingest(entity)

# COMMAND ----------

display(spark.sql(f"""
  SELECT 'customers_raw' AS table, count(*) AS rows, max(_ingested_at) AS last_ingested FROM {CATALOG}.bronze.customers_raw
  UNION ALL
  SELECT 'orders_raw', count(*), max(_ingested_at) FROM {CATALOG}.bronze.orders_raw
"""))
