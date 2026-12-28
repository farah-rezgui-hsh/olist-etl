"""Replay script: simulates the Olist shop as a live source system.

Every TICK_SECONDS it delivers the next DAYS_PER_TICK days of orders (with their
items, payments, reviews and customers) as a new batch folder in data/landing/<batch_id>/.

Usage:
  python -m olist_etl.replay            # endless loop (default in docker compose)
  python -m olist_etl.replay --once     # deliver exactly one batch
  python -m olist_etl.replay --all      # deliver all remaining batches at once (full load test)
  python -m olist_etl.replay --reset    # start again from the first day
"""
import argparse
import json
import os
import shutil
import time
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd

from .config import LANDING_DIR, STATE_DIR, raw_file

TICK_SECONDS = float(os.getenv("TICK_SECONDS", "60"))
DAYS_PER_TICK = int(os.getenv("DAYS_PER_TICK", "7"))
INJECT_ERROR_RATE = float(os.getenv("INJECT_ERROR_RATE", "0.01"))
START_DATE = os.getenv("START_DATE", "")  # empty = first day in the data
STATE_FILE = os.path.join(STATE_DIR, "replay_state.json")


def log(msg):
    print(f"[replay {datetime.now():%H:%M:%S}] {msg}", flush=True)


def load_source():
    log("reading source CSV files ...")
    src = {k: pd.read_csv(raw_file(k), dtype=str, keep_default_na=False, na_values=[""])
           for k in ("orders", "order_items", "payments", "reviews", "customers")}
    src["orders"]["_day"] = pd.to_datetime(src["orders"]["order_purchase_timestamp"]).dt.date
    log(f"{len(src['orders']):,} orders from {src['orders']['_day'].min()} to {src['orders']['_day'].max()}")
    return src


def read_state(first_day):
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return date.fromisoformat(json.load(f)["next_start"])
    return date.fromisoformat(START_DATE) if START_DATE else first_day


def write_state(next_start):
    os.makedirs(STATE_DIR, exist_ok=True)
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"next_start": next_start.isoformat()}, f)
    os.replace(tmp, STATE_FILE)


def inject_errors(rng, orders, items, reviews):
    """Add a small share of typical source errors. Returns the modified frames and a count."""
    n = max(1, int(len(orders) * INJECT_ERROR_RATE)) if INJECT_ERROR_RATE > 0 and len(orders) else 0
    if n == 0:
        return orders, items, reviews, 0
    orders = orders.copy()
    dups = orders.sample(n=min(n, len(orders)), random_state=rng.integers(1e9))
    orders = pd.concat([orders, dups])                                   # duplicate deliveries
    idx = orders.sample(n=min(n, len(orders)), random_state=rng.integers(1e9)).index
    orders.loc[idx[: max(1, n // 2)], "order_status"] = "lost_in_space"  # unknown status
    orders.loc[idx[max(1, n // 2):], "customer_id"] = None               # missing key
    if len(items):
        items = items.copy()
        bad = items.sample(n=min(n, len(items)), random_state=rng.integers(1e9)).index
        items.loc[bad, "price"] = "-" + items.loc[bad, "price"].astype(str)   # negative price
    if len(reviews):
        reviews = reviews.copy()
        bad = reviews.sample(n=min(n, len(reviews)), random_state=rng.integers(1e9)).index
        reviews.loc[bad, "review_score"] = "9"                           # score out of range
    return orders, items, reviews, 5 * n


def deliver(src, start):
    end = start + timedelta(days=DAYS_PER_TICK)
    batch_id = f"{start:%Y%m%d}_{end - timedelta(days=1):%Y%m%d}"
    o = src["orders"]
    orders = o[(o["_day"] >= start) & (o["_day"] < end)].drop(columns="_day")
    ids = set(orders["order_id"])
    items = src["order_items"][src["order_items"]["order_id"].isin(ids)]
    payments = src["payments"][src["payments"]["order_id"].isin(ids)]
    reviews = src["reviews"][src["reviews"]["order_id"].isin(ids)]
    customers = src["customers"][src["customers"]["customer_id"].isin(set(orders["customer_id"]))]

    rng = np.random.default_rng(start.toordinal())  # reproducible errors per batch
    orders, items, reviews, injected = inject_errors(rng, orders, items, reviews)

    final = os.path.join(LANDING_DIR, batch_id)
    if os.path.exists(final):
        log(f"batch {batch_id} already delivered - skipped")
        return end, batch_id, 0
    tmp = os.path.join(LANDING_DIR, f".tmp_{batch_id}")
    shutil.rmtree(tmp, ignore_errors=True)
    os.makedirs(tmp)
    for name, df in [("orders", orders), ("order_items", items), ("payments", payments),
                     ("reviews", reviews), ("customers", customers)]:
        df.to_csv(os.path.join(tmp, f"{name}.csv"), index=False)
    manifest = {
        "batch_id": batch_id,
        "period_start": start.isoformat(),
        "period_end": (end - timedelta(days=1)).isoformat(),
        "released_at": datetime.now(timezone.utc).isoformat(),
        "rows": {"orders": len(orders), "order_items": len(items), "payments": len(payments),
                 "reviews": len(reviews), "customers": len(customers)},
        "injected_errors": injected,
    }
    with open(os.path.join(tmp, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=2)
    os.rename(tmp, final)  # atomic: the batch appears complete or not at all
    log(f"delivered {batch_id}: {len(orders):,} orders, {len(items):,} items, {injected} injected errors")
    return end, batch_id, len(orders)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--reset", action="store_true")
    args = parser.parse_args()

    os.makedirs(LANDING_DIR, exist_ok=True)
    if args.reset and os.path.exists(STATE_FILE):
        os.remove(STATE_FILE)
        log("replay position reset")
        return

    src = load_source()
    first_day, last_day = src["orders"]["_day"].min(), src["orders"]["_day"].max()
    start = read_state(first_day)

    while start <= last_day:
        nxt, _, n = deliver(src, start)
        write_state(nxt)
        start = nxt
        if args.once:
            return
        if n == 0:          # skip empty weeks (there are gaps in late 2016) without waiting
            continue
        if not args.all:
            time.sleep(TICK_SECONDS)
    log("end of data reached - all batches delivered")
    if not args.once and not args.all:
        while True:          # keep the container alive
            time.sleep(3600)


if __name__ == "__main__":
    main()