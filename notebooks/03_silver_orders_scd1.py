# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver orders — incremental load + SCD Type 1
# MAGIC
# MAGIC **SCD Type 1** = overwrite in place. An order's status changes (PLACED → SHIPPED → DELIVERED),
# MAGIC and we only care about its latest state, so no history is kept.
# MAGIC
# MAGIC **Incremental** = read only bronze rows that arrived since the last successful run.
# MAGIC The position is stored in `ops.watermarks` and moved forward only after the MERGE succeeds,
# MAGIC so a failed run is simply retried.
# MAGIC
# MAGIC ```
# MAGIC bronze.orders_raw  --(_ingested_at > watermark)-->  cast + dedupe  --MERGE-->  silver.orders
# MAGIC ```

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath(".."))

from pyspark.sql import functions as F
from src.scd_utils import filter_new_since, latest_per_key

dbutils.widgets.text("catalog", "retail_scd", "Catalog")
CATALOG = dbutils.widgets.get("catalog")
TABLE = f"{CATALOG}.silver.orders"

# COMMAND ----------

# MAGIC %md ### 1 · Read only what's new

# COMMAND ----------

wm_row = spark.sql(f"SELECT max(last_loaded_at) AS wm FROM {CATALOG}.ops.watermarks WHERE table_name = '{TABLE}'").first()
watermark = wm_row.wm.strftime("%Y-%m-%d %H:%M:%S.%f") if wm_row.wm else None
print("Watermark:", watermark or "none (first run, full load)")

new_raw = filter_new_since(spark.table(f"{CATALOG}.bronze.orders_raw"), "_ingested_at", watermark)
batch_max = new_raw.agg(F.max("_ingested_at")).first()[0]
print("New bronze rows:", new_raw.count())

# COMMAND ----------

# MAGIC %md ### 2 · Clean, type and dedupe

# COMMAND ----------

clean = (
    new_raw
    .filter(F.col("order_id").isNotNull())
    .select(
        F.trim("order_id").alias("order_id"),
        F.trim("customer_id").alias("customer_id"),
        F.to_timestamp("order_ts").alias("order_ts"),
        F.col("amount").cast("decimal(12,2)").alias("amount"),
        F.upper(F.trim("status")).alias("status"),
        F.to_timestamp("updated_at").alias("updated_at"),
    )
)
# a batch can hold the same order twice (resend, or two status changes): keep the latest
staged = latest_per_key(clean, ["order_id"], "updated_at").withColumn("_loaded_at", F.current_timestamp())
staged.createOrReplaceTempView("orders_staged")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 · MERGE (SCD Type 1)
# MAGIC The `s.updated_at > t.updated_at` guard stops an older, late-arriving row from
# MAGIC overwriting a newer status.

# COMMAND ----------

if batch_max is not None:
    result = spark.sql(f"""
        MERGE INTO {TABLE} AS t
        USING orders_staged AS s
          ON t.order_id = s.order_id
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    display(result)

    # 4 · move the watermark only after the MERGE succeeded
    spark.sql(f"""
        MERGE INTO {CATALOG}.ops.watermarks AS w
        USING (SELECT '{TABLE}' AS table_name, timestamp'{batch_max}' AS last_loaded_at) AS s
          ON w.table_name = s.table_name
        WHEN MATCHED THEN UPDATE SET w.last_loaded_at = s.last_loaded_at, w.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (table_name, last_loaded_at, updated_at)
                              VALUES (s.table_name, s.last_loaded_at, current_timestamp())
    """)
else:
    print("Nothing new in bronze — skipping.")

# COMMAND ----------

display(spark.sql(f"SELECT status, count(*) AS orders FROM {TABLE} GROUP BY status ORDER BY status"))
