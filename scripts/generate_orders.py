"""Create two deterministic order batches and an independent Python oracle."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import random
from datetime import date, timedelta


def generate(root: Path, n_orders: int = 10000, seed: int = 42) -> dict:
    if n_orders < 1:
        raise ValueError("n_orders must be positive")
    rng = random.Random(seed)
    root.mkdir(parents=True, exist_ok=True)
    destinations = [root / "batch_001.jsonl", root / "batch_002.jsonl", root / "expected.json"]
    if any(p.exists() for p in destinations):
        raise FileExistsError("Choose a new output directory; synthetic batches are immutable")
    batch1, batch2 = [], []
    expected = {}
    countries = ("US", "PL", "CH", "DE", "GB")
    for i in range(n_orders):
        order_id = f"order-{i:08d}"
        data = dict(event_id=f"{order_id}-1", order_id=order_id, version=1,
                    event_ts="2026-01-02T10:00:00Z",
                    order_date=str(date(2026, 1, 1) + timedelta(days=rng.randrange(30))),
                    customer_id=f"customer-{i % 790:03d}", country=rng.choice(countries),
                    amount_cents=rng.randint(100, 50000), currency="USD",
                    status="PLACED" if i % 4 == 0 else "PAID")
        batch1.append(data)
        if i % 13 == 0:  # exact duplicate delivery
            batch1.append(data.copy())
        final = data
        if i % 5 == 0 or i % 11 == 0:
            final = data | dict(event_id=f"{order_id}-2", version=2,
                                event_ts="2026-02-01T10:00:00Z",
                                amount_cents=data["amount_cents"] + 100,
                                status="CANCELLED" if i % 11 == 0 else "PAID",
                                country="CH" if i % 7 == 0 else data["country"])
            batch2.append(final)
            if i % 13 == 0:  # stale replay after a newer version is received
                batch2.append(data.copy())
        if final["status"] == "PAID":
            key = (final["order_date"], final["country"], final["currency"])
            count, cents = expected.get(key, (0, 0))
            expected[key] = (count + 1, cents + final["amount_cents"])
    # Invalid row has a distinct identity and cannot enter paid reporting.
    batch2.append(batch1[0] | dict(event_id="invalid-amount", order_id="invalid-order", amount_cents=-5))
    rng.shuffle(batch1)
    rng.shuffle(batch2)
    for path, rows in zip(destinations[:2], (batch1, batch2)):
        with path.open("x", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row, separators=(",", ":")) + "\n")
    oracle = {"seed": seed, "orders": n_orders, "raw_rows": len(batch1) + len(batch2),
              "paid_orders": sum(count for count, _ in expected.values()),
              "gross_paid_cents": sum(cents for _, cents in expected.values()),
              "gold": [{"order_date": key[0], "country": key[1], "currency": key[2],
                        "paid_orders": val[0], "gross_paid_cents": val[1]}
                       for key, val in sorted(expected.items())]}
    with destinations[2].open("x", encoding="utf-8") as handle:
        json.dump(oracle, handle, indent=2)
    return oracle


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--orders", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    result = generate(args.output, args.orders, args.seed)
    print(json.dumps({k: v for k, v in result.items() if k != "gold"}, sort_keys=True))
