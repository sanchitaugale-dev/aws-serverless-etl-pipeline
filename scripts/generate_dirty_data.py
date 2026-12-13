#!/usr/bin/env python3
"""Generate a realistic messy order dataset for the ETL benchmark."""

import argparse
import random
import shutil
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--output", type=Path, default=Path("raw/year=2026/month=11/orders.csv"))
    args = parser.parse_args()

    random.seed(42)
    start = datetime(2026, 11, 1)
    statuses = ["pending", "paid", "shipped", " cancelled ", "REFUNDED", None]

    order_ids = [f"ORD-{index:09d}" for index in range(1, args.rows + 1)]
    rows = {
        "order_id": order_ids,
        "customer_id": [f"CUST-{random.randint(1, 200_000):06d}" if random.random() > 0.03 else None for _ in range(args.rows)],
        "amount": [round(random.uniform(-50, 2_500), 2) if random.random() > 0.02 else None for _ in range(args.rows)],
        "quantity": [random.randint(1, 20) if random.random() > 0.02 else None for _ in range(args.rows)],
        "status": [random.choice(statuses) for _ in range(args.rows)],
        "order_date": [],
    }

    date_formats = (
        lambda d: d.strftime("%Y-%m-%d"),
        lambda d: d.strftime("%Y/%m/%d"),
        lambda d: d.strftime("%d-%m-%Y"),
        lambda d: d.strftime("%m/%d/%Y"),
        lambda d: d.strftime("%Y-%m-%d %H:%M:%S"),
    )
    for _ in range(args.rows):
        day = start + timedelta(minutes=random.randint(0, 30 * 24 * 60))
        if random.random() < 0.02:
            rows["order_date"].append(None)
        else:
            rows["order_date"].append(random.choice(date_formats)(day))

    frame = pd.DataFrame(rows)

    # Deliberately add duplicate rows, including a primary-key collision.
    duplicate_count = max(1, args.rows // 500)
    frame = pd.concat([frame, frame.iloc[:duplicate_count]], ignore_index=True)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(args.output, index=False)

    benchmark = Path("raw_benchmark") / args.output.relative_to("raw")
    benchmark.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(args.output, benchmark)

    print(f"Wrote {len(frame):,} rows to {args.output}")
    print(f"Baseline copy: {benchmark}")


if __name__ == "__main__":
    main()
