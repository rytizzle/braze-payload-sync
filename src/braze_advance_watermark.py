# Databricks notebook source
# MAGIC %md
# MAGIC # Advance Braze Sync Watermark
# MAGIC
# MAGIC Task 3 of the Braze CDI Job. Advances the watermark to the latest
# MAGIC `updated_at` in staging, so gold only shows new changes on the next run.

# COMMAND ----------

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"""
UPDATE {CATALOG}.{SCHEMA}.braze_sync_watermark
SET last_sync_time = (SELECT max(updated_at) FROM {CATALOG}.{SCHEMA}.braze_cdi_staging)
""")

wm = spark.sql(f"SELECT last_sync_time FROM {CATALOG}.{SCHEMA}.braze_sync_watermark").collect()[0][0]
print(f"Watermark advanced to {wm}")
