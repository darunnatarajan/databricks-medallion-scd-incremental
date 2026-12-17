# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Validate
# MAGIC
# MAGIC Checks that should hold after every batch. Any failure raises, so this notebook
# MAGIC works as the last task of a Lakeflow Job.

# COMMAND ----------

dbutils.widgets.text("catalog", "retail_scd", "Catalog")
CATALOG = dbutils.widgets.get("catalog")
DIM = f"{CATALOG}.silver.dim_customer"

CHECKS = {
    "one current row per customer": f"""
        SELECT count(*) FROM (
          SELECT customer_id FROM {DIM} WHERE is_current GROUP BY customer_id HAVING count(*) <> 1)""",
    "no customer without a current row": f"""
        SELECT count(*) FROM (
          SELECT customer_id FROM {DIM} GROUP BY customer_id HAVING max(CAST(is_current AS INT)) = 0)""",
    "closed versions end after they start": f"""
        SELECT count(*) FROM {DIM} WHERE effective_to IS NOT NULL AND effective_to <= effective_from""",
    "current rows are open, closed rows are not": f"""
        SELECT count(*) FROM {DIM} WHERE is_current <> (effective_to IS NULL)""",
    "versions of a customer do not overlap": f"""
        SELECT count(*) FROM {DIM} a JOIN {DIM} b
          ON a.customer_id = b.customer_id AND a.customer_sk < b.customer_sk
         AND a.effective_from < coalesce(b.effective_to, timestamp'9999-12-31')
         AND b.effective_from < coalesce(a.effective_to, timestamp'9999-12-31')""",
    "order_id unique in silver": f"""
        SELECT count(*) - count(DISTINCT order_id) FROM {CATALOG}.silver.orders""",
    "every order found its customer version": f"""
        SELECT count(*) FROM {CATALOG}.gold.fact_orders WHERE customer_sk IS NULL""",
    "fact rows = silver orders": f"""
        SELECT abs((SELECT count(*) FROM {CATALOG}.gold.fact_orders) - (SELECT count(*) FROM {CATALOG}.silver.orders))""",
}

failures = []
for name, sql in CHECKS.items():
    bad = spark.sql(sql).first()[0]
    print(f"{'PASS' if bad == 0 else 'FAIL'}  {name}" + ("" if bad == 0 else f"  ({bad})"))
    if bad:
        failures.append(name)

# COMMAND ----------

display(spark.sql(f"""
  SELECT
    (SELECT count(*) FROM {DIM})                        AS dim_rows,
    (SELECT count(*) FROM {DIM} WHERE is_current)       AS current_customers,
    (SELECT count(*) FROM {CATALOG}.silver.orders)      AS orders,
    (SELECT count(*) FROM {CATALOG}.gold.fact_orders)   AS fact_rows
"""))

# COMMAND ----------

if failures:
    raise AssertionError(f"{len(failures)} check(s) failed: {failures}")
print("All checks passed.")
