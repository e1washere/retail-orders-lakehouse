# When is a repeated purchase a duplicate?

Running `DISTINCT` on all four fields in the CDNOW purchase archive cuts the total by **$4,332.88**. The file has a customer, a date, a CD count and a dollar amount. Two purchases by the same customer on the same day can match on all four. There is no transaction ID to settle the question.

| CDNOW master file | Rows | Sum of transaction values |
| --- | ---: | ---: |
| As published | 69,659 | $2,500,315.63 |
| After removing identical tuples | 69,404 | $2,495,982.75 |

The difference spans 153 of 546 days. It measures the effect of a deduplication rule. The archive alone cannot tell us how many of the 255 discarded rows were legitimate purchases.

## Reproduce the comparison

Use Python 3.11 and Java 17. The [Spark script](scripts/cdnow.py) verifies the input checksum, compares daily counts and cents with a separate Python Decimal calculation, then applies `distinct()`. It reads the [CDNOW master cohort](https://www.brucehardie.com/notes/026/notes_on_CDNOW_master.pdf) from the pinned Lifetimes distribution. No customer records are committed here.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps --target .venv/cdnow Lifetimes==0.11.3
export SPARK_LOCAL_IP=127.0.0.1
python -m scripts.cdnow .venv/cdnow/lifetimes/datasets/CDNOW_master.txt
```

## What would make retries safe?

The [Delta pipeline](src/lakehouse.py) explores a stronger source contract with two **synthetic** batches. CDNOW has no order versions or payment states, so these tests use separate fixtures. No IDs or cancellations were inferred from the archive.

Each source row carries a full order snapshot. The producer guarantees that an order version is immutable. That lets the pipeline distinguish three cases:

| Incoming snapshot | Decision |
| --- | --- |
| Same order, version and normalized payload | Keep one history entry, even on a retry |
| Same order and version, different payload | Stop the batch and report the conflict |
| Previously unseen older version | Add to history, leave the current order alone |

Follow order C in [batch 1](data/batch_001.jsonl) and [batch 2](data/batch_002.jsonl). Version 2 says PAID. Version 1 arrives later with a newer timestamp and says PLACED. Sorting by timestamp would remove $70 from the report. The merge updates an existing order only when `s.version > t.version`.

A separate failure can hide behind a correct grand total. Moving a US sale to Poland leaves both the count and total unchanged. The [regression test](tests/test_transforms.py#L134) checks that reconciliation rejects that report before publication.

## Run the Delta example

The first local run downloads Delta JVM artifacts through Maven. Use a fresh output directory.

```bash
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

## Limits

Gold rebuilds the daily report from current orders so corrections can remove obsolete groups. This costs a full scan. The job assumes a single writer and commits each table separately. See [recovery and storage decisions](docs/design.md) for what happens after a partial write.

The [Databricks job](databricks.yml) is an untested deployment configuration for an existing cluster. All reported measurements come from local processing. [CI](https://github.com/e1washere/retail-orders-lakehouse/actions) runs the Spark and Delta fixture tests separately.
