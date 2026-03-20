# braze-payload-sync

Databricks Asset Bundle that syncs partial attribute payloads to Braze via Cloud Data Ingestion (CDI). Only changed fields are sent per user, minimizing Braze data point consumption.

## Quick Start

### Step 1: Prepare your source table

Your source table needs Change Data Feed enabled and a `puuid` column as the user key. If your table doesn't have CDF yet:

```sql
ALTER TABLE <catalog>.<schema>.<your_table>
SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
```

The pipeline auto-discovers all columns in this table. Any column not in the `EXCLUDE_COLS` set (defined in `src/braze_cdi_pipeline.py`) will be included in Braze payloads. Edit that set to exclude columns you don't want sent to Braze.

### Step 2: Create the watermark table

The watermark tracks what Braze has already consumed. Initialize it to epoch so the first run picks up everything:

```sql
CREATE TABLE <catalog>.<schema>.braze_sync_watermark (last_sync_time TIMESTAMP);
INSERT INTO <catalog>.<schema>.braze_sync_watermark VALUES (timestamp('1970-01-01'));
```

### Step 3: Create a Databricks secret scope for your Braze API key

```bash
databricks secrets create-scope <your-scope-name>
databricks secrets put-secret <your-scope-name> api-key --string-value "YOUR_BRAZE_API_KEY"
```

The API key needs the `cdi.integration_sync` permission in Braze.

### Step 4: Configure your variables

Edit `databricks.yml` to set your variables per target:

```yaml
targets:
  dev:
    default: true
    mode: development
    variables:
      catalog: my_catalog
      schema: my_schema
      source_table: my_catalog.my_schema.player_profiles
      braze_rest_endpoint: https://rest.iad-01.braze.com
      braze_integration_id: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
      braze_secret_scope: my-braze-scope
```

Or pass them at deploy time with `--var="catalog=my_catalog"` (see [Configuration](#configuration) below).

### Step 5: Deploy the bundle

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

This creates the DLT pipeline and the 3-task job in your workspace.

### Step 6: Run a full refresh

The first run should be a full refresh to backfill gold with all existing users:

```bash
databricks bundle run braze_cdi_sync -t dev
```

### Step 7: Set up Braze CDI integration

In the Braze dashboard:

1. Go to **Data Settings > Cloud Data Ingestion**
2. Create a new Databricks integration
3. Point it at `<catalog>.<schema>.braze_cdi_gold`
4. Connect it via a SQL Warehouse
5. Copy the **Integration ID** and set it as your `braze_integration_id` variable

### Step 8: Schedule (optional)

Add a schedule to `databricks.yml` under the job, or schedule it in the Databricks UI:

```yaml
resources:
  jobs:
    braze_cdi_sync:
      schedule:
        quartz_cron_expression: "0 0 */2 * * ?"  # every 2 hours
        timezone_id: America/Los_Angeles
```

Redeploy after adding a schedule: `databricks bundle deploy -t dev`

## Architecture

```
source_table (CDF enabled)
    | readChangeFeed stream
    v
braze_cdf_events          Streaming Table — checkpointed, raw CDF events
    |
    |---> braze_update_payloads   View — partial payload (only changed fields)
    |---> braze_insert_payloads   View — full payload (new users)
    |---> braze_delete_payloads   View — null payload (deleted users, preserves external_id)
    v
braze_cdi_staging          Table — append-only audit log of every payload
    v
braze_cdi_gold             Table — merged unsynced payloads per user (Braze reads here)
```

**Job flow** (3 sequential tasks):
1. **DLT Pipeline** — incremental run, produces new rows in gold
2. **Braze Sync Trigger** — calls `POST /cdi/integrations/{id}/sync` with circuit breaker
3. **Advance Watermark** — moves the sync cursor so gold resets for next run

## Prerequisites

1. **Source table** with `delta.enableChangeDataFeed = true` and a `puuid` column as the user key
2. **Watermark table** — single-row table tracking the last sync timestamp (see Step 2)
3. **Braze CDI integration** pointing at `<catalog>.<schema>.braze_cdi_gold` via a SQL Warehouse
4. **Databricks secret scope** containing your Braze REST API key

## Configuration

All settings are parameterized as bundle variables. Override them per-target or at deploy time:

| Variable | Description | Required | Default |
|----------|-------------|----------|---------|
| `catalog` | Unity Catalog catalog for pipeline output tables | Yes | — |
| `schema` | Schema for pipeline output tables | Yes | — |
| `source_table` | Fully-qualified source table (e.g. `my_catalog.my_schema.player_profiles`) | Yes | — |
| `braze_rest_endpoint` | Braze REST API base URL | Yes | — |
| `braze_integration_id` | CDI integration ID (from Braze dashboard) | Yes | — |
| `braze_secret_scope` | Databricks secret scope name | Yes | — |
| `braze_secret_key` | Key name within the scope | No | `api-key` |
| `max_safe_batch` | Circuit breaker row threshold | No | `500` |

### Override at deploy time

```bash
databricks bundle deploy -t prod \
  --var="catalog=YOUR_CATALOG" \
  --var="schema=YOUR_SCHEMA" \
  --var="source_table=YOUR_CATALOG.YOUR_SCHEMA.YOUR_TABLE" \
  --var="braze_rest_endpoint=YOUR_BRAZE_REST_URL" \
  --var="braze_integration_id=YOUR_INTEGRATION_ID" \
  --var="braze_secret_scope=YOUR_SECRET_SCOPE"
```

### Override in databricks.yml per target

```yaml
targets:
  prod:
    mode: production
    variables:
      catalog: my_catalog
      schema: my_schema
      source_table: my_catalog.my_schema.player_profiles
      braze_rest_endpoint: https://rest.iad-01.braze.com
      braze_integration_id: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
      braze_secret_scope: my-braze-scope
```

## Deploying

```bash
# Validate
databricks bundle validate -t dev

# Deploy (creates pipeline + job, uploads notebooks)
databricks bundle deploy -t dev

# Run the job
databricks bundle run braze_cdi_sync -t dev
```

## Schema Evolution

The pipeline is schema-driven — it reads the source table's schema at init and automatically includes any new columns in Braze payloads. To add a new attribute:

1. `ALTER TABLE source_table ADD COLUMN new_col TYPE`
2. Run the pipeline — the new column flows through with zero code changes

Columns listed in `EXCLUDE_COLS` (in `braze_cdi_pipeline.py`) are always excluded from payloads.

## How Partial Payloads Work

For **updates**, the pipeline compares CDF pre-image vs post-image for each user and emits only the fields that changed. A user with 60+ attributes where only `email_subscribe` changed produces a payload of `{"email_subscribe": "opted_in"}` — 1 data point, not 60+.

For **inserts**, all non-null attributes are included in the payload.

For **deletes**, the player's `puuid` is preserved as `external_id` and every attribute is set to `null`. This keeps the Braze profile intact (no data loss of the external ID) while clearing all attribute values. If the player is later re-inserted, the new values overwrite the nulls through the normal gold merge.

The **gold table** merges multiple partial payloads per user since the last Braze sync, keeping only the latest value per field. Net-zero changes (field changed and changed back) are excluded.

## Circuit Breaker

The sync trigger task checks gold row count before calling Braze. If it exceeds `max_safe_batch`, the task fails with a clear message — this prevents accidentally syncing a full historical re-import after a pipeline full-refresh. Advance the watermark manually to clear gold, then retry.
