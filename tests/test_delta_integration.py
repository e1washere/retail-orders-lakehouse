"""Physical Delta transactions/replays; run in a JVM with Delta jars available."""
import json
import os
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from src.lakehouse import Lakehouse, SourceConflict

pytestmark = [pytest.mark.delta, pytest.mark.skipif(os.environ.get("RUN_DELTA_INTEGRATION") != "1", reason="set RUN_DELTA_INTEGRATION=1")]
DATA = Path(__file__).resolve().parents[1] / "data"


def test_incremental_recovery_and_gold(spark, tmp_path):
    lake = Lakehouse(spark, str(tmp_path / "lake"))
    a, b = str(DATA / "batch_001.jsonl"), str(DATA / "batch_002.jsonl")
    first = lake.process(a, "001")
    assert (first["raw_rows"], first["invalid_rows"], first["distinct_events"], first["gross_paid_cents"]) == (7, 2, 4, 20000)
    second = lake.process(b, "002")
    assert (second["raw_rows"], second["invalid_rows"], second["distinct_events"], second["gross_paid_cents"]) == (7, 1, 5, 16000)
    assert lake.read("orders_current").count() == 5
    assert lake.read("order_events").count() == 9
    assert lake.read("quarantine").count() == 3
    assert lake.read("batch_audit").count() == 2
    assert lake.read("orders_current").where(F.col("order_id") == "C").first().version == 2
    assert lake.read("daily_revenue").where(F.col("country") == "CA").count() == 0
    before = lake.read("orders_current").select("order_id", "version", "status").orderBy("order_id").collect()
    # Both replays must be lossless, including replaying the older batch after the newer one.
    assert lake.process(b, "002") == second
    assert lake.process(a, "001")["gross_paid_cents"] == 16000
    assert lake.read("orders_current").select("order_id", "version", "status").orderBy("order_id").collect() == before
    assert lake.read("order_events").count() == 9
    assert lake.read("quarantine").count() == 3
    assert lake.read("batch_audit").count() == 2
    for name in ("bronze", "quarantine", "order_events", "orders_current", "daily_revenue", "batch_audit"):
        assert (tmp_path / "lake" / name / "_delta_log").is_dir()
    with pytest.raises(SourceConflict, match="Immutable batch"):
        lake.process(b, "001")
    conflicting = json.loads(Path(a).read_text().splitlines()[0])
    conflicting["amount_cents"] = 1
    changed = tmp_path / "conflict.jsonl"
    changed.write_text(json.dumps(conflicting) + "\n")
    with pytest.raises(SourceConflict, match="previously accepted history"):
        lake.process(str(changed), "003")
    assert lake.read("orders_current").select("order_id", "version", "status").orderBy("order_id").collect() == before
    assert lake.read("batch_audit").count() == 2
