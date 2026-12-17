# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC
# MAGIC Creates the catalog objects every other notebook uses.
# MAGIC
# MAGIC | Object | Purpose |
# MAGIC |---|---|
# MAGIC | `<catalog>.bronze` | raw rows exactly as they arrived, plus load metadata |
# MAGIC | `<catalog>.silver` | cleaned tables: `orders` (SCD Type 1) and `dim_customer` (SCD Type 2) |
# MAGIC | `<catalog>.gold` | `fact_orders` and a revenue aggregate |
# MAGIC | `<catalog>.ops` | `watermarks` — how far each incremental load has read |
# MAGIC | `<catalog>.bronze.landing` (Volume) | where the source CSV batches land |
# MAGIC
# MAGIC On **Databricks Free Edition** you can't create a catalog: set the widget to `workspace`.

# COMMAND ----------

dbutils.widgets.text("catalog", "retail_scd", "Catalog")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
except Exception as e:  # no CREATE CATALOG permission (e.g. Free Edition) -> use an existing one
    print(f"Could not create catalog {CATALOG}, using it as is: {str(e)[:120]}")

for schema in ("bronze", "silver", "gold", "ops"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Target tables
# MAGIC Created up front so the MERGE statements always have a target, and so the table
# MAGIC design is visible in one place.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.silver.orders (
  order_id     STRING,
  customer_id  STRING,
  order_ts     TIMESTAMP,
  amount       DECIMAL(12,2),
  status       STRING,
  updated_at   TIMESTAMP,
  _loaded_at   TIMESTAMP
) COMMENT 'SCD Type 1: one row per order, always the latest status'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.silver.dim_customer (
  customer_sk     BIGINT GENERATED ALWAYS AS IDENTITY,
  customer_id     STRING    COMMENT 'Business key from the source',
  name            STRING,
  email           STRING,
  city            STRING,
  tier            STRING,
  row_hash        STRING    COMMENT 'SHA-256 of the tracked columns',
  effective_from  TIMESTAMP COMMENT 'Version valid from (inclusive)',
  effective_to    TIMESTAMP COMMENT 'Version valid until (exclusive); NULL = still valid',
  is_current      BOOLEAN
) COMMENT 'SCD Type 2: one row per customer version'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.watermarks (
  table_name      STRING,
  last_loaded_at  TIMESTAMP,
  updated_at      TIMESTAMP
) COMMENT 'High-water mark of bronze _ingested_at read by each silver load'
""")

display(spark.sql(f"SHOW TABLES IN {CATALOG}.silver"))
