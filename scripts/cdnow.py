"""Measure the effect of DISTINCT on CDNOW without inferring order IDs."""
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import sys

from pyspark.sql import functions as F

from src.lakehouse import make_spark

DIGEST = "eff6889ed364c5199d6eacbbeb7a6d559971df4406ac876f322c373f00a072ef"


def compare(spark, path):
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != DIGEST:
        raise ValueError("Expected CDNOW_master.txt from Lifetimes 0.11.3")
    # Independent reference, preserving every transaction in the export.
    expected = defaultdict(lambda: [0, 0])
    for line in raw.decode("ascii").splitlines()[1:]:
        _, date, _, dollars = line.split()
        day = datetime.strptime(date, "%Y%m%d").date()
        expected[day][0] += 1
        expected[day][1] += int(Decimal(dollars) * 100)

    fields = F.split(F.trim("value"), r"\s+")
    rows = (spark.read.text(str(path)).where(~F.col("value").contains("customer_id"))
            .select(fields[0].alias("customer"), F.to_date(fields[1], "yyyyMMdd").alias("day"),
                    fields[2].cast("int").alias("units"),
                    (fields[3].cast("decimal(12,2)") * 100).cast("long").alias("cents")))

    def totals(frame):
        daily = frame.groupBy("day").agg(F.count("*").alias("n"), F.sum("cents").alias("value"))
        return {r.day: [r.n, r.value] for r in daily.collect()}

    full = totals(rows)
    if full != expected:
        raise ValueError("Spark and the Python reference disagree on daily counts or amounts")
    distinct = totals(rows.distinct())
    print("days checked:", len(full))
    print("days with fewer rows:", sum(full[d] != distinct[d] for d in full))
    for label, result in [("source", full), ("distinct", distinct)]:
        print(label, sum(n for n, _ in result.values()), "rows,",
              sum(v for _, v in result.values()), "cents")


if __name__ == "__main__":
    session = make_spark(local=True, with_delta=False)
    try:
        compare(session, Path(sys.argv[1]).resolve())
    finally:
        session.stop()
