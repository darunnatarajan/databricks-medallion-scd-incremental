# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Silver customers — SCD Type 2 with one MERGE
# MAGIC
# MAGIC **SCD Type 2** = keep history. When a customer moves city, the old row is closed
# MAGIC (`effective_to` set, `is_current = false`) and a new row is opened. Every order can
# MAGIC then be tied to the customer **as they were when they ordered**.
# MAGIC
# MAGIC The trick for doing it in **one** MERGE: a changed customer is staged **twice**.
# MAGIC
# MAGIC | Staged row | `merge_key` | What MERGE does |
# MAGIC |---|---|---|
# MAGIC | new customer | `customer_id` | no match → INSERT (valid from 1900-01-01) |
# MAGIC | changed customer, copy 1 | `customer_id` | matches current row, hash differs → close it |
# MAGIC | changed customer, copy 2 | `NULL` | never matches → INSERT new version |
# MAGIC | unchanged / late row | — | dropped before the MERGE |
# MAGIC
# MAGIC The staging logic lives in `src/scd_utils.py` and is unit-tested in `tests/`.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath(".."))

from pyspark.sql import functions as F
from src.scd_utils import filter_new_since, scd2_merge_sql, stage_scd2

dbutils.widgets.text("catalog", "retail_scd", "Catalog")
CATALOG = dbutils.widgets.get("catalog")
TABLE = f"{CATALOG}.silver.dim_customer"
TRACKED = ["name", "email", "city", "tier"]

# COMMAND ----------

wm_row = spark.sql(f"SELECT max(last_loaded_at) AS wm FROM {CATALOG}.ops.watermarks WHERE table_name = '{TABLE}'").first()
watermark = wm_row.wm.strftime("%Y-%m-%d %H:%M:%S.%f") if wm_row.wm else None
print("Watermark:", watermark or "none (first run)")

new_raw = filter_new_since(spark.table(f"{CATALOG}.bronze.customers_raw"), "_ingested_at", watermark)
batch_max = new_raw.agg(F.max("_ingested_at")).first()[0]

incoming = (
    new_raw
    .filter(F.col("customer_id").isNotNull())
    .select(
        F.trim("customer_id").alias("customer_id"),
        F.initcap(F.trim("name")).alias("name"),
        F.lower(F.trim("email")).alias("email"),
        F.initcap(F.trim("city")).alias("city"),
        F.initcap(F.trim("tier")).alias("tier"),
        F.to_timestamp("updated_at").alias("updated_at"),
    )
)

current = spark.table(TABLE).filter("is_current")
staged = stage_scd2(incoming, current, "customer_id", TRACKED)
staged.createOrReplaceTempView("customers_staged")

display(
    staged.withColumn("action", F.when(F.col("merge_key").isNull(), "insert new version")
                                 .when(F.col("effective_from") == F.lit("1900-01-01").cast("timestamp"), "insert new customer")
                                 .otherwise("close current version"))
          .groupBy("action").count()
)

# COMMAND ----------

if batch_max is not None:
    display(spark.sql(scd2_merge_sql(TABLE, "customers_staged", "customer_id", TRACKED)))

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

# MAGIC %md ### A customer's history

# COMMAND ----------

display(spark.sql(f"""
  SELECT customer_id, city, tier, email, effective_from, effective_to, is_current
  FROM {TABLE}
  WHERE customer_id IN ('C003', 'C012', 'C025')
  ORDER BY customer_id, effective_from
"""))
