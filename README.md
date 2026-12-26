# Retail Orders Lakehouse

**Incremental retail order processing with PySpark, Delta Lake and Azure Databricks.**

Independent engineering portfolio project · synthetic data · deployable job configuration (not a live cloud deployment).

A retailer receives order snapshots across separate batches. Duplicate deliveries, late updates and cancellations can double-count paid revenue or leave obsolete records in reporting. This pipeline transforms immutable JSONL order events into a reconciled daily paid-order-value table while preserving the original records and history.

## Architecture

```mermaid
flowchart LR
    A[JSONL on ADLS Gen2 or local disk] --> B[Bronze: raw events]
    B --> Q[Quarantine: invalid rows]
    B --> E[Silver: order version history]
    E --> S[Silver: current order state]
    S --> G[Gold: daily paid value]
    G --> BI[SQL / BI]
    S --> M[Audit & reconciliation]
    G --> M
```

- **Incremental CDC:** full snapshots keyed by `(order_id, version)`; Delta `MERGE` retains history and applies only higher versions to current state.
- **Data quality and replay:** explicit schema, structured validation reasons, duplicate handling, immutable-batch checks and conflict detection across historical versions.
- **Correct reporting:** integer cents, only latest `PAID` orders, cancellations removed, old groups removed on corrections, reconciliation against current state.
- **Azure-ready delivery:** a parameterized Azure Databricks bundle on existing compute, with an authorized ADLS Gen2 storage root. No embedded credentials or automatic cloud provisioning.

## Demonstration

The included two synthetic batches simulate 14 source rows: repeated payloads, malformed/invalid events, a late older version, cancellation, a changed country/date and a newly paid order. Values below are fixture expectations, not measured commercial performance.

| Successful batch | Raw rows | Invalid rows | Distinct valid events | Current paid orders | Gross paid value |
|---|---:|---:|---:|---:|---:|
| `001` | 7 | 2 | 4 | 3 | $200.00 |
| `002` | 7 | 1 | 5 | 4 | $160.00 |

Expected final Gold table:

| Order date | Country | Paid orders | Gross paid value |
|---|---|---:|---:|
| 2026-01-01 | PL | 2 | $95.00 |
| 2026-01-01 | US | 1 | $52.00 |
| 2026-01-02 | US | 1 | $13.00 |

The older version of order C must not overwrite v2. The cancellation of A removes its $120 paid value. Replaying either batch must leave the final paid value at $160, the event history at nine distinct versions and the current state at five orders.

A deterministic [synthetic generator](scripts/generate_orders.py) also produces larger cases and an independent reference result (`expected.json`).

```bash
python scripts/generate_orders.py --orders 10000 --seed 42 --output /tmp/retail-synthetic
```

**Verified locally:** 10,000 synthetic orders / 13,709 input rows; 7,272 paid orders and 180,229,774 cents across 150 date-country groups. The Spark transformation test matched the independent Python oracle for every group. This verifies transformation correctness, not Delta storage performance.

## Run locally

Python 3.11 and Java 17 recommended (Spark 3.5 / Delta 3.2). First local Delta run downloads the official JVM artifacts through Maven. No Azure subscription is required. Use a new dedicated output directory.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export SPARK_LOCAL_IP=127.0.0.1

python src/lakehouse.py --local --source data/batch_001.jsonl \
  --batch-id 001 --root local-lakehouse
python src/lakehouse.py --local --source data/batch_002.jsonl \
  --batch-id 002 --root local-lakehouse

# Replay: expected current paid value still 16000 cents
python src/lakehouse.py --local --source data/batch_001.jsonl \
  --batch-id 001 --root local-lakehouse
```

The job prints JSON metrics and writes six Delta tables: `bronze`, `quarantine`, `order_events`, `orders_current`, `daily_revenue`, `batch_audit`. See [design and operations](docs/design.md) for table grain, recovery, assumptions and cloud access model. See [analytics.sql](docs/analytics.sql) for downstream SQL examples after registering the tables.

## Tests

```bash
# Spark transformations and business rules without Delta JVM jars
python -m pytest -m 'not delta' -q
# Physical Delta MERGE, duplicate replay, stale events, conflicts and _delta_log
RUN_DELTA_INTEGRATION=1 python -m pytest -m delta -q
```

**Local result: 20 Spark checks passed** (including the 10,000-order case; the physical Delta test was deselected). The CI workflow is configured to run these as separate jobs on Java 17 and Python 3.11; it does not deploy infrastructure. Check the Actions tab for the current result. The local execution environment could not resolve external Maven artifacts; physical Delta integration was not verified there. The transformation tests are independent of Delta and run in local Spark. Cloud bundle validation and deployment require a real workspace and authorization.

## Azure Databricks

The [job bundle](databricks.yml) uses an existing authorized cluster with a compatible Databricks Runtime and an exclusive storage root. Prepare an ADLS Gen2 landing location and Delta output prefix through your approved Unity Catalog/storage access mechanism, and stage the synthetic files. Authenticate the Databricks CLI to your workspace using approved authentication. Do not copy tokens into this repository.

```bash
# Set these to your actual authorized existing environment.
export BUNDLE_VAR_cluster_id='<existing-cluster-id>'
export BUNDLE_VAR_lakehouse_root='abfss://<container>@<account>.dfs.core.windows.net/retail-demo/lakehouse'

databricks bundle validate -t dev
# Explicit cloud operations; may incur compute/storage cost.
databricks bundle deploy -t dev
databricks bundle run -t dev --params \
  'source_uri=abfss://<container>@<account>.dfs.core.windows.net/retail-demo/landing/batch_001.jsonl,batch_id=001' retail_orders
# Run again with batch_002.jsonl and batch_id=002.
```

The bundle does not provision compute or storage, schedule runs or manage credentials. See [Azure deployment model](docs/design.md#azure-databricks-deployment-model) for required access and caveats.

## Engineering tradeoffs

Bronze and Silver are incremental. Gold is an atomic full rebuild of the **current-state aggregate**, deliberately avoiding stale groups after corrections. The pipeline uses a single-writer contract; Delta transactions are atomic per table, not across the whole pipeline. If a batch fails after a partial write, retry that immutable batch before processing the next one. This is a bounded portfolio demonstration, with no production SLA, performance benchmark, cloud deployment or real customer data claimed. The next scaling step would be impacted-partition Gold recomputation, governed external tables and operational monitoring.

**Built for the portfolio of [Ivan Stankevich](https://github.com/e1washere).**
