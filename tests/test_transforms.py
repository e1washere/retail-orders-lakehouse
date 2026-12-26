from pathlib import Path
import json
import pytest
from pyspark.sql import functions as F

from src.lakehouse import (
    SourceConflict, assert_no_history_conflicts, assert_no_internal_conflicts,
    bronze_records, canonical_events, daily_revenue, latest_per_order, reconcile, validate,
)

DATA = Path(__file__).resolve().parents[1] / "data"


def raw(spark, rows):
    return spark.createDataFrame([(r if isinstance(r, str) else json.dumps(r),) for r in rows], "value string")


def base(**changes):
    record = dict(event_id="event-1", order_id="order-1", version=1,
                  event_ts="2026-01-02T10:00:00Z", order_date="2026-01-01",
                  customer_id="customer-1", country="US", amount_cents=1234,
                  currency="USD", status="PAID")
    return record | changes


def events(spark, rows):
    return canonical_events(validate(bronze_records(raw(spark, rows), "test"))
                            .where(F.size("quality_errors") == 0))


def test_exact_raw_duplicates_preserved_as_occurrences(spark):
    record = json.dumps(base())
    rows = bronze_records(raw(spark, [record, record, record + " "]), "a").collect()
    assert sorted(r.occurrences for r in rows) == [1, 2]
    assert len({r.raw_hash for r in rows}) == 2


@pytest.mark.parametrize(("change", "reason"), [
    ({"amount_cents": -1}, "invalid_amount"),
    ({"amount_cents": 1.5}, "invalid_amount"),
    ({"version": 0}, "invalid_version"),
    ({"event_ts": "2026-01-02T10:00:00+02:00"}, "invalid_event_ts"),
    ({"order_date": "2026-02-31"}, "invalid_order_date"),
    ({"currency": "EUR"}, "unsupported_currency"),
    ({"country": "USA"}, "invalid_country"),
    ({"status": "UNKNOWN"}, "invalid_status"),
    ({"order_id": " "}, "missing_order_id"),
])
def test_invalid_records_are_explained(spark, change, reason):
    row = validate(bronze_records(raw(spark, [base(**change)]), "x")).first()
    assert reason in row.quality_errors


def test_malformed_json(spark):
    assert validate(bronze_records(raw(spark, ["{not json"]), "a")).first().quality_errors


def test_canonical_replay(spark):
    record = base()
    result = events(spark, [record, json.dumps(record, sort_keys=True), base(country=" us ", currency="usd", status=" paid ")])
    assert result.count() == 1
    assert result.first().country == "US"


def test_conflicting_order_version(spark):
    result = events(spark, [base(), base(amount_cents=999)])
    with pytest.raises(SourceConflict):
        assert_no_internal_conflicts(result)


def test_conflicting_event_id(spark):
    result = events(spark, [base(), base(order_id="other", version=2)])
    with pytest.raises(SourceConflict):
        assert_no_internal_conflicts(result)


def test_history_conflict_even_on_stale_version(spark):
    history = events(spark, [base(), base(version=2, event_id="event-2")])
    with pytest.raises(SourceConflict):
        assert_no_history_conflicts(events(spark, [base(amount_cents=50)]), history)
    assert_no_history_conflicts(events(spark, [base()]), history)


def test_latest_version_not_event_timestamp(spark):
    rows = events(spark, [base(version=3, event_id="v3", status="CANCELLED"),
                          base(version=2, event_id="v2", event_ts="2026-01-05T00:00:00Z")])
    row = latest_per_order(rows).first()
    assert (row.version, row.status) == (3, "CANCELLED")


def test_fixture_business_reconciliation(spark):
    all_events = []
    for batch in ("batch_001.jsonl", "batch_002.jsonl"):
        frame = validate(bronze_records(spark.read.text(str(DATA / batch)), batch))
        all_events.append(canonical_events(frame.filter(F.size("quality_errors") == 0)))
    first = latest_per_order(all_events[0])
    assert reconcile(first, daily_revenue(first)) == {"paid_orders": 3, "gross_paid_cents": 20000}
    current = latest_per_order(all_events[0].unionByName(all_events[1]).dropDuplicates())
    gold = daily_revenue(current)
    assert reconcile(current, gold) == {"paid_orders": 4, "gross_paid_cents": 16000}
    result = {(str(r.order_date), r.country): (r.paid_orders, int(r.gross_paid_cents)) for r in gold.collect()}
    assert result == {("2026-01-01", "PL"): (2, 9500), ("2026-01-01", "US"): (1, 5200), ("2026-01-02", "US"): (1, 1300)}


def test_empty_paid_state(spark):
    current = latest_per_order(events(spark, [base(status="CANCELLED")]))
    assert reconcile(current, daily_revenue(current)) == {"paid_orders": 0, "gross_paid_cents": 0}


def test_reconciliation_failure(spark):
    current = events(spark, [base()])
    with pytest.raises(RuntimeError, match="reconciliation"):
        reconcile(current, daily_revenue(current).filter(F.lit(False)))


def test_generated_scale_scenario(spark, tmp_path):
    from scripts.generate_orders import generate
    expected = generate(tmp_path / "generated", n_orders=10000, seed=42)
    frames = []
    for filename in ("batch_001.jsonl", "batch_002.jsonl"):
        frame = validate(bronze_records(spark.read.text(str(tmp_path / "generated" / filename)), filename))
        frames.append(canonical_events(frame.where(F.size("quality_errors") == 0)))
    combined = frames[0].unionByName(frames[1]).dropDuplicates()
    current = latest_per_order(combined)
    gold = daily_revenue(current)
    assert current.count() == expected["orders"]
    assert reconcile(current, gold) == {key: expected[key] for key in ("paid_orders", "gross_paid_cents")}
    data = [{"order_date": str(r.order_date), "country": r.country, "currency": r.currency,
             "paid_orders": r.paid_orders, "gross_paid_cents": int(r.gross_paid_cents)}
            for r in gold.orderBy("order_date", "country", "currency").collect()]
    assert data == expected["gold"]


def test_reconciliation_rejects_misallocated_sales(spark):
    current = events(spark, [base(country="US")])
    wrong_country = daily_revenue(current).withColumn("country", F.lit("PL"))
    with pytest.raises(RuntimeError, match="reconciliation"):
        reconcile(current, wrong_country)
