"""Incremental full-snapshot CDC processing for retail orders.

The source contract uses immutable batches and monotonically increasing order
versions. All money is integer USD cents; timestamps and dates are UTC.
"""
from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("order_id", T.StringType()),
    T.StructField("version", T.LongType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("order_date", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("amount_cents", T.LongType()),
    T.StructField("currency", T.StringType()),
    T.StructField("status", T.StringType()),
])
EVENT_COLS = [field.name for field in EVENT_SCHEMA.fields]
LEDGER_COLS = [*EVENT_COLS, "payload_hash"]
KEY = ["order_id", "version"]
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
MAX_CENTS = 100_000_000  # explicit demo source contract: max $1M per order
TABLES = ("bronze", "quarantine", "order_events", "orders_current", "daily_revenue", "batch_audit")


class SourceConflict(ValueError):
    """The producer changed an immutable batch or reused a version/event ID."""


def make_spark(local: bool = False, with_delta: bool = True) -> SparkSession:
    builder = SparkSession.builder.appName("retail-orders-lakehouse")
    if local:
        builder = (builder.master("local[2]")
                   .config("spark.driver.host", "127.0.0.1")
                   .config("spark.driver.bindAddress", "127.0.0.1")
                   .config("spark.ui.enabled", "false")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.sql.session.timeZone", "UTC"))
        if with_delta:
            from delta import configure_spark_with_delta_pip
            builder = (builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                       .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                       .config("spark.databricks.delta.snapshotPartitions", "2"))
            builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def bronze_records(raw: DataFrame, batch_id: str) -> DataFrame:
    """Preserve the exact raw text; count repeated identical lines in a batch."""
    return (raw.select(F.col("value").alias("raw_payload"))
            .groupBy("raw_payload").agg(F.count("*").alias("occurrences"))
            .withColumn("raw_hash", F.sha2("raw_payload", 256))
            .withColumn("batch_id", F.lit(batch_id))
            .select("batch_id", "raw_hash", "raw_payload", "occurrences"))


def validate(bronze: DataFrame) -> DataFrame:
    """Parse against an explicit contract and return normalized rows with reasons."""
    parsed = (bronze.withColumn("event", F.from_json("raw_payload", EVENT_SCHEMA))
              .select("*", "event.*").drop("event"))
    for key in ("event_id", "order_id", "customer_id"):
        parsed = parsed.withColumn(key, F.trim(key))
    for field in ("country", "currency", "status"):
        parsed = parsed.withColumn(field, F.upper(F.trim(field)))
    # Separate lexical validation from safe conversion: timestamps must be UTC Z.
    raw_ts, raw_date = F.col("event_ts"), F.col("order_date")
    parsed = (parsed.withColumn("_event_ts", F.when(raw_ts.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$"),
                                                     F.try_to_timestamp(raw_ts, F.lit(TS_FORMAT))))
              .withColumn("_order_date", F.when(raw_date.rlike(r"^\d{4}-\d{2}-\d{2}$"),
                                                  F.try_to_timestamp(raw_date, F.lit("yyyy-MM-dd")).cast("date"))))
    reasons = [
        (F.col("event_id").isNull() | (F.length("event_id") == 0), "missing_event_id"),
        (F.col("order_id").isNull() | (F.length("order_id") == 0), "missing_order_id"),
        (F.col("version").isNull() | (F.col("version") < 1), "invalid_version"),
        (F.col("_event_ts").isNull(), "invalid_event_ts"),
        (F.col("_order_date").isNull(), "invalid_order_date"),
        (F.col("customer_id").isNull() | (F.length("customer_id") == 0), "missing_customer_id"),
        (F.col("country").isNull() | ~F.col("country").rlike(r"^[A-Z]{2}$"), "invalid_country"),
        (F.col("amount_cents").isNull() | ~F.col("amount_cents").between(0, MAX_CENTS), "invalid_amount"),
        (F.col("currency").isNull() | (F.col("currency") != "USD"), "unsupported_currency"),
        (F.col("status").isNull() | ~F.col("status").isin("PLACED", "PAID", "CANCELLED"), "invalid_status"),
    ]
    return (parsed.withColumn("quality_errors", F.filter(
                F.array(*(F.when(condition, F.lit(reason)) for condition, reason in reasons)),
                lambda x: x.isNotNull()))
            .drop("event_ts", "order_date")
            .withColumnRenamed("_event_ts", "event_ts")
            .withColumnRenamed("_order_date", "order_date"))


def canonical_events(valid: DataFrame) -> DataFrame:
    """Canonicalize JSON formatting and collapse exact semantic replays."""
    return (valid.select(*EVENT_COLS)
            .withColumn("payload_hash", F.sha2(F.to_json(F.struct(*EVENT_COLS)), 256))
            .dropDuplicates())


def assert_no_internal_conflicts(events: DataFrame) -> None:
    for key in (KEY, ["event_id"]):
        if (events.groupBy(*key).agg(F.countDistinct("payload_hash").alias("variants"))
                .filter(F.col("variants") > 1).limit(1).count()):
            raise SourceConflict(f"Conflicting payloads for source identity {key}; correct the producer batch.")


def assert_no_history_conflicts(events: DataFrame, historical: DataFrame) -> None:
    """Reject contradictory versions even if they are older than current state."""
    for key in (KEY, ["event_id"]):
        if (events.alias("s").join(historical.alias("t"), key)
                .filter(F.col("s.payload_hash") != F.col("t.payload_hash")).limit(1).count()):
            raise SourceConflict(f"Source identity {key} conflicts with previously accepted history.")


def latest_per_order(events: DataFrame) -> DataFrame:
    """Version, not arrival time or event timestamp, determines latest state."""
    return (events.withColumn("_rank", F.row_number().over(
        Window.partitionBy("order_id").orderBy(F.col("version").desc())))
        .filter(F.col("_rank") == 1).drop("_rank"))


def daily_revenue(current: DataFrame) -> DataFrame:
    """Current-state gross paid order value, not accounting revenue recognition."""
    return (current.filter(F.col("status") == "PAID")
            .groupBy("order_date", "country", "currency")
            .agg(F.count("*").alias("paid_orders"),
                 F.sum(F.col("amount_cents").cast("decimal(38,0)")).alias("gross_paid_cents")))


def reconcile(current: DataFrame, gold: DataFrame) -> dict:
    # Global totals can balance even when sales move to the wrong day or country.
    keys = ["order_date", "country", "currency"]
    expected = (current.where(F.col("status") == "PAID").groupBy(*keys)
                .agg(F.count("*").alias("paid_orders"),
                     F.sum(F.col("amount_cents").cast("decimal(38,0)")).alias("gross_paid_cents")))
    actual = gold.select(*expected.columns)
    # Compare both ways, including duplicate groups. Column order matters for exceptAll.
    differences = expected.exceptAll(actual).unionByName(actual.exceptAll(expected))
    if differences.take(1):
        raise RuntimeError("Gold reconciliation failed at day/country/currency level")
    observed = actual.agg(F.sum("paid_orders").alias("count"), F.sum("gross_paid_cents").alias("cents")).first()
    return {"paid_orders": int(observed["count"] or 0), "gross_paid_cents": int(observed["cents"] or 0)}



@dataclass(frozen=True)
class Lakehouse:
    spark: SparkSession
    root: str

    def path(self, table: str) -> str:
        if table not in TABLES:
            raise ValueError(f"Unknown table: {table}")
        return f"{self.root.rstrip('/')}/{table}"

    def exists(self, table: str) -> bool:
        from delta.tables import DeltaTable
        return DeltaTable.isDeltaTable(self.spark, self.path(table))

    def read(self, table: str) -> DataFrame:
        return self.spark.read.format("delta").load(self.path(table))

    def merge(self, table: str, source: DataFrame, keys: list[str], update_if: str | None = None) -> None:
        """Insert-only by default; optionally update qualified matches atomically."""
        from delta.tables import DeltaTable
        if not self.exists(table):
            source.write.format("delta").mode("errorifexists").save(self.path(table))
            return
        condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
        merge = DeltaTable.forPath(self.spark, self.path(table)).alias("t").merge(source.alias("s"), condition)
        if update_if is not None:
            merge = merge.whenMatchedUpdateAll(condition=update_if)
        merge.whenNotMatchedInsertAll().execute()

    def assert_immutable_batch(self, candidate: DataFrame, batch_id: str) -> None:
        if not self.exists("bronze"):
            return
        old = self.read("bronze").filter(F.col("batch_id") == batch_id).select(*candidate.columns)
        if old.limit(1).count() and (old.exceptAll(candidate).limit(1).count() or
                                    candidate.exceptAll(old).limit(1).count()):
            raise SourceConflict(f"Immutable batch {batch_id!r} changed; supply a new batch ID.")

    def process(self, source_uri: str, batch_id: str) -> dict:
        if not batch_id.strip():
            raise ValueError("batch_id must not be empty")
        # Single-writer contract: the Databricks job sets max_concurrent_runs=1.
        candidate = bronze_records(self.spark.read.text(source_uri), batch_id).cache()
        validated = None
        events = None
        try:
            raw_count = candidate.agg(F.sum("occurrences")).first()[0] or 0
            if raw_count == 0:
                raise ValueError("Input batch is empty")
            self.assert_immutable_batch(candidate, batch_id)
            self.merge("bronze", candidate, ["batch_id", "raw_hash"])
            validated = validate(self.read("bronze").filter(F.col("batch_id") == batch_id)).cache()
            invalid = validated.filter(F.size("quality_errors") > 0)
            invalid_count = invalid.agg(F.sum("occurrences")).first()[0] or 0
            self.merge("quarantine", invalid.select("batch_id", "raw_hash", "raw_payload", "occurrences", "quality_errors"),
                       ["batch_id", "raw_hash"])
            events = canonical_events(validated.filter(F.size("quality_errors") == 0)).cache()
            assert_no_internal_conflicts(events)
            if self.exists("order_events"):
                assert_no_history_conflicts(events, self.read("order_events"))
            # Write immutable history first. A retry applies the same source to current state.
            self.merge("order_events", events, KEY)
            self.merge("orders_current", latest_per_order(events), ["order_id"], "s.version > t.version")
            # Full Gold rebuild is deliberate: it removes stale date/country groups after updates.
            current = self.read("orders_current")
            gold = daily_revenue(current)
            result = reconcile(current, gold)
            gold.write.format("delta").mode("overwrite").save(self.path("daily_revenue"))
            metrics = {"batch_id": batch_id, "raw_rows": int(raw_count),
                       "valid_rows": int(raw_count - invalid_count), "invalid_rows": int(invalid_count),
                       "distinct_events": events.count(), **result}
            # With an immutable batch, retry-safe upsert stores the latest successful run metrics.
            audit_schema = "batch_id STRING, raw_rows LONG, valid_rows LONG, invalid_rows LONG, distinct_events LONG, paid_orders LONG, gross_paid_cents DECIMAL(38,0)"
            from decimal import Decimal
            values = tuple(metrics[key] for key in ("batch_id", "raw_rows", "valid_rows", "invalid_rows", "distinct_events", "paid_orders")) + (Decimal(metrics["gross_paid_cents"]),)
            audit = self.spark.createDataFrame([values], audit_schema).withColumn("completed_at", F.current_timestamp())
            self.merge("batch_audit", audit, ["batch_id"], "true")
            return metrics
        finally:
            for df in (events, validated, candidate):
                if df is not None:
                    df.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, help="Immutable JSONL input file or batch directory")
    parser.add_argument("--root", required=True, help="Exclusive lakehouse Delta table root")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--local", action="store_true", help="Use local Spark and Delta dependencies")
    args = parser.parse_args()
    if not args.source.strip() or not args.root.strip() or not args.batch_id.strip():
        parser.error("--source, --root and --batch-id must be non-empty")
    if args.root.strip() in ("/", ".", ".."):
        parser.error("--root must be a dedicated lakehouse output directory")
    spark = make_spark(local=args.local)
    try:
        root = str(Path(args.root).resolve()) if args.local and "://" not in args.root else args.root
        print(json.dumps(Lakehouse(spark, root).process(args.source, args.batch_id), sort_keys=True))
    finally:
        if args.local:
            spark.stop()


if __name__ == "__main__":
    main()
