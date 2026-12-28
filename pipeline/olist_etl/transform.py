"""Incremental ETL steps: detect new batches -> extract + transform -> staging.

Classic ETL: the data is cleaned and transformed in Python (pandas) BEFORE it is
loaded into the warehouse. Invalid rows are not dropped silently but written
to quality.rejected_rows together with the reason.
"""
import json
import os

import pandas as pd

from .config import LANDING_DIR, ORDER_STATUSES, chaos, pg_connect
from .db import insert, reject

MAX_BATCHES_PER_RUN = int(os.getenv("MAX_BATCHES_PER_RUN", "20"))
TS_COLS = {
    "order_purchase_timestamp": "purchase_ts",
    "order_approved_at": "approved_at",
    "order_delivered_carrier_date": "delivered_carrier_at",
    "order_delivered_customer_date": "delivered_customer_at",
    "order_estimated_delivery_date": "estimated_delivery_at",
}


# 1. Detect new batches (incremental loading)
def detect_new_batches():
    """Registers delivered batches and returns those that are not processed yet (oldest first)."""
    os.makedirs(LANDING_DIR, exist_ok=True)
    conn = pg_connect()
    cur = conn.cursor()
    for name in sorted(os.listdir(LANDING_DIR)):
        manifest = os.path.join(LANDING_DIR, name, "manifest.json")
        if name.startswith(".") or not os.path.exists(manifest):
            continue  # temp folder of a delivery in progress
        with open(manifest) as f:
            m = json.load(f)
        cur.execute(
            "INSERT INTO etl.batches (batch_id, period_start, period_end, released_at) "
            "VALUES (%s,%s,%s,%s) ON CONFLICT (batch_id) DO NOTHING",
            (m["batch_id"], m["period_start"], m["period_end"], m["released_at"]))
    cur.execute("SELECT batch_id FROM etl.batches WHERE status <> 'done' ORDER BY period_start LIMIT %s",
                (MAX_BATCHES_PER_RUN,))
    pending = [r[0] for r in cur.fetchall()]
    conn.commit()
    conn.close()
    return pending


# 2. Extract + transform one batch
def _read(batch_id, name):
    return pd.read_csv(os.path.join(LANDING_DIR, batch_id, f"{name}.csv"), dtype=str,
                       keep_default_na=False, na_values=[""])


def _split(df, bad_mask):
    return df[~bad_mask], df[bad_mask]


def transform_batch(cur, batch_id, known_products, known_sellers):
    """Returns cleaned DataFrames and the number of input / rejected rows."""
    rejected = 0
    raw = {n: _read(batch_id, n) for n in ("customers", "orders", "order_items", "payments", "reviews")}
    rows_in = sum(len(df) for df in raw.values())

    def rej(source, rows, reason):
        nonlocal rejected
        rejected += reject(cur, batch_id, source, rows, reason)

    # customers
    c = raw["customers"].rename(columns={"customer_zip_code_prefix": "zip_code_prefix",
                                         "customer_city": "city", "customer_state": "state"})
    c, bad = _split(c, c["customer_id"].isna() | c["customer_unique_id"].isna() | (c["state"].str.len() != 2))
    rej("customers", bad, "missing key or invalid state")
    c = c.drop_duplicates("customer_id")

    # orders
    o = raw["orders"].rename(columns=TS_COLS)
    dup = o.duplicated(keep="first")
    rej("orders", o[dup], "duplicate delivery of the same order")
    o = o[~dup]
    o, bad = _split(o, o["order_id"].isna() | o["customer_id"].isna())
    rej("orders", bad, "missing order_id or customer_id")
    o, bad = _split(o, ~o["order_status"].isin(ORDER_STATUSES))
    rej("orders", bad, "unknown order_status")
    for col in TS_COLS.values():
        o[col] = pd.to_datetime(o[col], errors="coerce")
    o, bad = _split(o, o["purchase_ts"].isna())
    rej("orders", bad, "invalid purchase timestamp")
    o, bad = _split(o, ~o["customer_id"].isin(set(c["customer_id"])))
    rej("orders", bad, "customer not delivered with the batch")
    dup = o["order_id"].duplicated(keep="first")
    rej("orders", o[dup], "order_id delivered twice with different content")
    o = o[~dup]
    valid_orders = set(o["order_id"])

    # order items
    i = raw["order_items"].copy()
    for col in ("price", "freight_value"):
        i[col] = pd.to_numeric(i[col], errors="coerce")
    i, bad = _split(i, i["price"].isna() | i["freight_value"].isna() | (i["price"] < 0) | (i["freight_value"] < 0))
    rej("order_items", bad, "missing or negative price/freight")
    i, bad = _split(i, ~i["order_id"].isin(valid_orders))
    rej("order_items", bad, "order rejected or unknown")
    i, bad = _split(i, ~i["product_id"].isin(known_products) | ~i["seller_id"].isin(known_sellers))
    rej("order_items", bad, "unknown product or seller")
    i["order_item_id"] = i["order_item_id"].astype(int)
    i = i.drop_duplicates(["order_id", "order_item_id"])

    # payments
    p = raw["payments"].rename(columns={"payment_installments": "installments"})
    p, bad = _split(p, ~p["order_id"].isin(valid_orders))
    rej("payments", bad, "order rejected or unknown")
    p["payment_value"] = pd.to_numeric(p["payment_value"], errors="coerce")
    p["payment_sequential"] = p["payment_sequential"].astype(int)
    p["installments"] = pd.to_numeric(p["installments"], errors="coerce").astype("Int64")
    p = p.drop_duplicates(["order_id", "payment_sequential"])

    # reviews
    r = raw["reviews"].rename(columns={"review_score": "score", "review_creation_date": "created_at"})
    r["score"] = pd.to_numeric(r["score"], errors="coerce")
    r, bad = _split(r, ~r["score"].between(1, 5))
    rej("reviews", bad, "review score outside 1-5")
    r, bad = _split(r, ~r["order_id"].isin(valid_orders))
    rej("reviews", bad, "order rejected or unknown")
    r["score"] = r["score"].astype(int)
    r["created_at"] = pd.to_datetime(r["created_at"], errors="coerce")
    r = r.drop_duplicates(["review_id", "order_id"])

    # only customers that belong to an accepted order
    c = c[c["customer_id"].isin(set(o["customer_id"]))]
    return {"customers": c, "orders": o, "order_items": i, "payments": p, "reviews": r}, rows_in, rejected


STAGING_COLUMNS = {
    "customers": ["customer_id", "customer_unique_id", "zip_code_prefix", "city", "state", "batch_id"],
    "orders": ["order_id", "customer_id", "order_status", "purchase_ts", "approved_at", "delivered_carrier_at",
               "delivered_customer_at", "estimated_delivery_at", "batch_id"],
    "order_items": ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value", "batch_id"],
    "payments": ["order_id", "payment_sequential", "payment_type", "installments", "payment_value", "batch_id"],
    "reviews": ["review_id", "order_id", "score", "created_at", "batch_id"],
}


def extract_transform(run_id, batch_ids):
    """Loads the cleaned batches into the staging layer. Re-running a batch replaces its rows (idempotent)."""
    conn = pg_connect()
    cur = conn.cursor()
    cur.execute("SELECT product_id FROM staging.products")
    known_products = {r[0] for r in cur.fetchall()}
    cur.execute("SELECT seller_id FROM staging.sellers")
    known_sellers = {r[0] for r in cur.fetchall()}
    total_in = total_rej = 0

    for batch_id in batch_ids:
        # idempotency: remove what an earlier (failed) attempt may have written for this batch
        for table in ("reviews", "payments", "order_items", "orders", "customers"):
            cur.execute(f"DELETE FROM staging.{table} WHERE batch_id = %s", (batch_id,))
        cur.execute("DELETE FROM quality.rejected_rows WHERE batch_id = %s", (batch_id,))

        frames, rows_in, rejected = transform_batch(cur, batch_id, known_products, known_sellers)
        for table, cols in STAGING_COLUMNS.items():
            df = frames[table].copy()
            df["batch_id"] = batch_id
            insert(cur, f"staging.{table}", cols, df)
        cur.execute("UPDATE etl.batches SET status='processing', rows_in=%s, rows_rejected=%s, run_id=%s "
                    "WHERE batch_id=%s", (rows_in, rejected, run_id, batch_id))
        total_in += rows_in
        total_rej += rejected
        print(f"  staged {batch_id}: {rows_in:,} rows in, {rejected:,} rejected", flush=True)

    if chaos("fail_transform"):
        conn.rollback()
        conn.close()
        raise RuntimeError("Provoked failure in extract_transform (flag file data/chaos/fail_transform)")
    conn.commit()
    conn.close()
    return {"rows_in": total_in, "rows_rejected": total_rej}