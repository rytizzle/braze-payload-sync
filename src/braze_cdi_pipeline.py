# Databricks notebook source
# MAGIC %md
# MAGIC # Braze CDI Pipeline (DLT)
# MAGIC
# MAGIC Automated DLT pipeline that reads CDF from a source table and produces Braze CDI rows
# MAGIC with **partial payloads** — only changed fields are included for updates.
# MAGIC This minimizes Braze data point consumption (1 data point per attribute in the payload).
# MAGIC
# MAGIC ### Pipeline Architecture:
# MAGIC ```
# MAGIC source_table (CDF enabled)
# MAGIC     | readChangeFeed stream
# MAGIC     v
# MAGIC braze_cdf_events (Streaming Table — checkpointed, raw CDF events)
# MAGIC     |
# MAGIC     |---> braze_insert_payloads (View — full payload for new players)
# MAGIC     |
# MAGIC     |---> braze_update_payloads (View — partial payload, only changed fields)
# MAGIC     |
# MAGIC     |---> braze_delete_payloads (View — null payload, preserves puuid, nulls all attributes)
# MAGIC     |
# MAGIC     v
# MAGIC braze_cdi_staging (MV — append-only log of every partial payload)
# MAGIC     |
# MAGIC     v
# MAGIC braze_cdi_gold (MV — merges unsynced partials per player, Braze pulls from here)
# MAGIC ```

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration
# MAGIC
# MAGIC Schema-driven: instead of hardcoding column names, we read the source table schema
# MAGIC and exclude only the internal metadata columns. New columns added to the source table
# MAGIC automatically flow through to Braze payloads with zero pipeline changes.

# COMMAND ----------

SOURCE_TABLE = spark.conf.get("source_table")
WATERMARK_TABLE = spark.conf.get("watermark_table")

# Columns to EXCLUDE from Braze payloads (keys, internal metadata, CDF metadata)
# Everything else in the source table schema is automatically included.
# When new columns are added to the source table, they flow through with zero pipeline changes.
EXCLUDE_COLS = {
    "puuid",                           # key — sent as external_id, not in payload
    "account_update_timestamp",        # internal metadata
    "account_delete_forget_timestamp",  # internal metadata
    "rec_latest_update_timestamp",     # internal metadata
    "rec_latest_update_type",          # internal metadata
    "_update_existing_only",           # Braze CDI control flag — top-level column, not a payload attribute
}

# Derive BRAZE_ATTRS dynamically from the source table schema at pipeline init
_source_schema = spark.table(SOURCE_TABLE).schema
BRAZE_ATTRS = [f.name for f in _source_schema.fields if f.name not in EXCLUDE_COLS]
print(f"Resolved {len(BRAZE_ATTRS)} attribute columns from {SOURCE_TABLE} schema")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper: Build Diff Expressions
# MAGIC
# MAGIC Generates the PySpark column expressions used to compare pre vs post images
# MAGIC and build a map of only the changed fields.

# COMMAND ----------

def _col_ref(col_name, alias):
    """Handle backtick columns (2xko_*) in aliased references."""
    return F.col(f"{alias}.`{col_name}`")


def build_diff_map_exprs():
    """Build create_map args that produce {col_name: new_value} only for changed fields."""
    exprs = []
    for col_name in BRAZE_ATTRS:
        exprs.extend([
            F.lit(col_name),
            F.when(
                ~_col_ref(col_name, "pre").eqNullSafe(_col_ref(col_name, "post")),
                _col_ref(col_name, "post").cast("string")
            )
        ])
    return exprs


def build_full_map_exprs():
    """Build create_map args that include all non-null fields (for inserts)."""
    exprs = []
    for col_name in BRAZE_ATTRS:
        exprs.extend([
            F.lit(col_name),
            F.col(f"`{col_name}`").cast("string")
        ])
    return exprs


def build_null_map_exprs():
    """Build create_map args that set every attribute to null (for deletes)."""
    exprs = []
    for col_name in BRAZE_ATTRS:
        exprs.extend([
            F.lit(col_name),
            F.lit(None).cast("string")
        ])
    return exprs

# COMMAND ----------

# MAGIC %md
# MAGIC ## Layer 1: Bronze — Raw CDF Events (Streaming Table)
# MAGIC
# MAGIC Reads the Change Data Feed from the source table as a **stream**.
# MAGIC DLT automatically checkpoints — it will only read new CDF events on each pipeline run.

# COMMAND ----------

@dlt.table(
    comment="Raw CDF events streamed from source table. Checkpointed — only new changes per run.",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "false"}
)
def braze_cdf_events():
    return (
        spark.readStream
        .format("delta")
        .option("readChangeFeed", "true")
        .table(SOURCE_TABLE)
        .withColumnRenamed("_change_type", "cdf_change_type")
        .withColumnRenamed("_commit_version", "cdf_commit_version")
        .withColumnRenamed("_commit_timestamp", "cdf_commit_timestamp")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Layer 2: Silver — Partial Diff for Updates

# COMMAND ----------

@dlt.view(comment="Partial payloads for updated players — only changed fields")
def braze_update_payloads():
    events = dlt.read("braze_cdf_events")

    pre = events.filter(F.col("cdf_change_type") == "update_preimage").alias("pre")
    post = events.filter(F.col("cdf_change_type") == "update_postimage").alias("post")

    joined = pre.join(
        post,
        (F.col("pre.puuid") == F.col("post.puuid"))
        & (F.col("pre.cdf_commit_version") == F.col("post.cdf_commit_version")),
        "inner",
    )

    diff_map = F.map_filter(
        F.create_map(*build_diff_map_exprs()),
        lambda k, v: v.isNotNull(),
    )

    return joined.select(
        F.col("post.puuid").alias("external_id"),
        F.to_json(diff_map).alias("payload"),
        F.col("post.cdf_commit_timestamp").alias("updated_at"),
        F.col("post.cdf_commit_version").alias("cdf_commit_version"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Layer 2: Silver — Full Payload for Inserts

# COMMAND ----------

@dlt.view(comment="Full payloads for newly inserted players")
def braze_insert_payloads():
    events = dlt.read("braze_cdf_events")
    inserts = events.filter(F.col("cdf_change_type") == "insert")

    full_map = F.map_filter(
        F.create_map(*build_full_map_exprs()),
        lambda k, v: v.isNotNull(),
    )

    return inserts.select(
        F.col("puuid").alias("external_id"),
        F.to_json(full_map).alias("payload"),
        F.col("cdf_commit_timestamp").alias("updated_at"),
        F.col("cdf_commit_version").alias("cdf_commit_version"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Layer 2: Silver — Null Payload for Deletes

# COMMAND ----------

@dlt.view(comment="Null payloads for deleted players — puuid preserved, all attributes nulled")
def braze_delete_payloads():
    events = dlt.read("braze_cdf_events")
    deletes = events.filter(F.col("cdf_change_type") == "delete")

    null_map = F.create_map(*build_null_map_exprs())

    return deletes.select(
        F.col("puuid").alias("external_id"),
        F.to_json(null_map).alias("payload"),
        F.col("cdf_commit_timestamp").alias("updated_at"),
        F.col("cdf_commit_version").alias("cdf_commit_version"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Layer 3: Silver — Braze CDI Staging (Append-Only Audit Log)

# COMMAND ----------

@dlt.table(
    comment="Append-only audit log of every partial payload emitted.",
    table_properties={
        "quality": "silver",
        "delta.autoOptimize.optimizeWrite": "true",
    },
)
def braze_cdi_staging():
    updates = dlt.read("braze_update_payloads")
    inserts = dlt.read("braze_insert_payloads")
    deletes = dlt.read("braze_delete_payloads")
    return updates.unionByName(inserts).unionByName(deletes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Layer 4: Gold — Braze CDI Ready (Watermark-Filtered, Deduplicated)
# MAGIC
# MAGIC **This is the table Braze CDI connects to.**
# MAGIC
# MAGIC Partial payloads minimize data point costs — Braze charges 1 data point per attribute.

# COMMAND ----------

@dlt.table(
    comment="Braze CDI gold — unsynced changes only, deduplicated per player. Point Braze here.",
    table_properties={
        "quality": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
    },
    spark_conf={"spark.sql.mapKeyDedupPolicy": "LAST_WIN"},
)
def braze_cdi_gold():
    staging = dlt.read("braze_cdi_staging")

    watermark_df = spark.table(WATERMARK_TABLE).select(F.col("last_sync_time").alias("_watermark"))
    unsynced = staging.crossJoin(watermark_df).filter(
        (F.col("updated_at") > F.col("_watermark"))
        & (F.col("updated_at") > F.current_timestamp() - F.expr("INTERVAL 3 DAYS"))
    ).drop("_watermark")

    merged = unsynced.groupBy("external_id").agg(
        F.aggregate(
            F.sort_array(
                F.collect_list(F.struct("updated_at", "payload")),
                asc=True
            ),
            F.lit("{}"),
            lambda acc, x: F.to_json(
                F.map_concat(
                    F.from_json(acc, "MAP<STRING,STRING>"),
                    F.from_json(x["payload"], "MAP<STRING,STRING>")
                )
            )
        ).alias("payload"),
        F.max("updated_at").alias("updated_at")
    )

    return merged.filter(F.col("payload") != "{}")
