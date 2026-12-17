# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Gold — point-in-time join
# MAGIC
# MAGIC Each order gets the `customer_sk` of the customer version that was valid **at order time**:
# MAGIC
# MAGIC ```
# MAGIC order_ts >= effective_from  AND  (effective_to IS NULL OR order_ts < effective_to)
# MAGIC ```
# MAGIC
# MAGIC That is the reason to build SCD Type 2 at all: revenue by city stays correct after a
# MAGIC customer moves. The last cell compares "city at order time" with "city today".

# COMMAND ----------

dbutils.widgets.text("catalog", "retail_scd", "Catalog")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.gold.fact_orders AS
SELECT
  o.order_id,
  d.customer_sk,
  o.customer_id,
  o.order_ts,
  CAST(o.order_ts AS DATE) AS order_date,
  o.amount,
  o.status,
  d.city AS city_at_order,
  d.tier AS tier_at_order
FROM {CATALOG}.silver.orders o
LEFT JOIN {CATALOG}.silver.dim_customer d
  ON  o.customer_id = d.customer_id
  AND o.order_ts >= d.effective_from
  AND (d.effective_to IS NULL OR o.order_ts < d.effective_to)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.gold.revenue_by_city AS
SELECT order_date, city_at_order AS city, count(*) AS orders, sum(amount) AS revenue
FROM {CATALOG}.gold.fact_orders
WHERE status <> 'CANCELLED'
GROUP BY order_date, city_at_order
""")

# COMMAND ----------

# MAGIC %md ### Why history matters: orders whose city has since changed

# COMMAND ----------

display(spark.sql(f"""
  SELECT f.order_id, f.customer_id, f.order_ts, f.city_at_order, cur.city AS city_today
  FROM {CATALOG}.gold.fact_orders f
  JOIN {CATALOG}.silver.dim_customer cur
    ON f.customer_id = cur.customer_id AND cur.is_current
  WHERE f.city_at_order <> cur.city
  ORDER BY f.order_ts
"""))
