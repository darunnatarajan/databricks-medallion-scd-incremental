# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Land a source batch
# MAGIC
# MAGIC Writes one day of source exports (customers + orders CSV) into the landing Volume.
# MAGIC Run it with `batch = 1`, then run notebooks 02–06; then `batch = 2`, and so on.
# MAGIC
# MAGIC | Batch | Customers | Orders |
# MAGIC |---|---|---|
# MAGIC | 1 · 2026-01-01 | 50 new | 200 new |
# MAGIC | 2 · 2026-01-02 | 5 changed city/tier, 5 new | 30 new, 20 status updates, 1 duplicate row |
# MAGIC | 3 · 2026-01-03 | C012 edited twice, C003 email change, C007 resent unchanged, C025 late (older) row | 30 new, 11 status updates |

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath(".."))          # repo root, so `src` imports work in a Git folder

from src.data_gen import generate_batch

dbutils.widgets.text("catalog", "retail_scd", "Catalog")
dbutils.widgets.dropdown("batch", "1", ["1", "2", "3"], "Batch")
CATALOG = dbutils.widgets.get("catalog")
BATCH = int(dbutils.widgets.get("batch"))
LANDING = f"/Volumes/{CATALOG}/bronze/landing"

# COMMAND ----------

customers, orders = generate_batch(BATCH)

for name, rows in (("customers", customers), ("orders", orders)):
    path = f"{LANDING}/{name}/batch_{BATCH}"
    (spark.createDataFrame(rows)
          .coalesce(1)
          .write.mode("overwrite")
          .option("header", True)
          .csv(path))
    print(f"{name:<10} {len(rows):>4} rows -> {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC Re-running a batch writes a new file name, so Auto Loader reads it again.
# MAGIC That is safe: silver dedupes and MERGEs by key, so the result does not change.
