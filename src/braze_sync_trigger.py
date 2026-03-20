# Databricks notebook source
# MAGIC %md
# MAGIC # Braze CDI Sync Trigger
# MAGIC
# MAGIC Task 2 of the Braze CDI Job. Triggers a Braze CDI sync via REST API
# MAGIC after the DLT pipeline has produced new rows in gold.

# COMMAND ----------

import requests

BRAZE_REST_ENDPOINT = dbutils.widgets.get("braze_rest_endpoint")
BRAZE_INTEGRATION_ID = dbutils.widgets.get("braze_integration_id")
BRAZE_SECRET_SCOPE = dbutils.widgets.get("braze_secret_scope")
BRAZE_SECRET_KEY = dbutils.widgets.get("braze_secret_key")
MAX_SAFE_BATCH = int(dbutils.widgets.get("max_safe_batch"))
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

# ── Circuit breaker: abort if gold has too many rows (likely a full refresh re-sync) ──
gold_count = spark.sql(f"SELECT count(*) FROM {CATALOG}.{SCHEMA}.braze_cdi_gold").collect()[0][0]
print(f"Gold rows pending: {gold_count}")

if gold_count == 0:
    print("Nothing to sync — gold is empty")
    dbutils.notebook.exit("No rows to sync")

if gold_count > MAX_SAFE_BATCH:
    msg = (
        f"CIRCUIT BREAKER: gold has {gold_count} rows (threshold: {MAX_SAFE_BATCH}). "
        f"This likely means a full refresh re-synced historical data. "
        f"Advance the watermark to clear gold, then retry."
    )
    raise Exception(msg)

# ── Trigger Braze sync ──
api_key = dbutils.secrets.get(scope=BRAZE_SECRET_SCOPE, key=BRAZE_SECRET_KEY)

resp = requests.post(
    f"{BRAZE_REST_ENDPOINT}/cdi/integrations/{BRAZE_INTEGRATION_ID}/sync",
    headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
)

if resp.status_code == 202:
    print(f"Braze sync triggered ({gold_count} rows)")
elif resp.status_code == 429:
    print(f"Braze sync already in progress — skipping (this is OK)")
else:
    raise Exception(f"Braze sync trigger failed: {resp.status_code} — {resp.text}")
