"""Load the star schema (mart layer) from staging.

* dim_customer is a slowly changing dimension type 2: when a customer's address
  (zip code, city, state) changes, the old version is closed and a new one is added.
* Facts are upserted by their natural key -> re-running a batch gives the same result.
"""
import pandas as pd
from psycopg2.extras import execute_values

from .config import chaos, pg_connect
from .quality import MART_CHECKS, run_checks

ATTRS = ("zip_code_prefix", "city", "state")


def load_dim_customer_scd2(cur, batch_ids):
    cur.execute("""
        SELECT c.customer_unique_id, c.zip_code_prefix, c.city, c.state, o.purchase_ts
        FROM staging.customers c JOIN staging.orders o ON o.customer_id = c.customer_id
        WHERE o.batch_id = ANY(%s) ORDER BY o.purchase_ts""", (list(batch_ids),))
    rows = pd.DataFrame(cur.fetchall(), columns=["uid", *ATTRS, "ts"])
    if rows.empty:
        return 0, 0
    cur.execute("""SELECT customer_unique_id, customer_sk, zip_code_prefix, city, state, valid_from
                   FROM mart.dim_customer WHERE is_current AND customer_unique_id = ANY(%s)""",
                (list(rows["uid"].unique()),))
    current = {r[0]: {"sk": r[1], "attrs": tuple(r[2:5]), "from": r[5]} for r in cur.fetchall()}

    closes, versions, changes = [], {}, 0   # versions: uid -> list of new versions (dicts)
    for rec in rows.itertuples(index=False):
        attrs = (rec.zip_code_prefix, rec.city, rec.state)
        new_list = versions.setdefault(rec.uid, [])
        latest = new_list[-1] if new_list else current.get(rec.uid)
        if latest is None:
            new_list.append({"attrs": attrs, "from": rec.ts, "to": None})
        elif attrs != latest["attrs"] and rec.ts > latest["from"]:
            if new_list:
                new_list[-1]["to"] = rec.ts
            else:
                closes.append((rec.ts, latest["sk"]))
            changes += 1
            new_list.append({"attrs": attrs, "from": rec.ts, "to": None})

    if closes:
        execute_values(cur, """UPDATE mart.dim_customer d SET valid_to = v.ts::timestamp, is_current = false
                               FROM (VALUES %s) AS v(ts, sk) WHERE d.customer_sk = v.sk""", closes)
    inserts = [(uid, *v["attrs"], v["from"], v["to"], v["to"] is None)
               for uid, lst in versions.items() for v in lst]
    if inserts:
        execute_values(cur, """INSERT INTO mart.dim_customer
            (customer_unique_id, zip_code_prefix, city, state, valid_from, valid_to, is_current)
            VALUES %s ON CONFLICT (customer_unique_id, valid_from) DO NOTHING""", inserts, page_size=5000)
    return len(inserts), changes


FACT_ORDERS_SQL = """
INSERT INTO mart.fact_orders (order_id, customer_sk, purchase_date_key, purchase_ts, order_status,
    items_count, items_value, freight_value, order_value, payment_value, delivery_days, is_late,
    review_score, batch_id, loaded_at)
SELECT o.order_id, d.customer_sk, TO_CHAR(o.purchase_ts, 'YYYYMMDD')::int, o.purchase_ts, o.order_status,
       COALESCE(i.items_count, 0), COALESCE(i.items_value, 0), COALESCE(i.freight_value, 0),
       COALESCE(i.items_value, 0) + COALESCE(i.freight_value, 0),
       p.payment_value,
       ROUND((EXTRACT(EPOCH FROM (o.delivered_customer_at - o.purchase_ts)) / 86400)::numeric, 1),
       CASE WHEN o.delivered_customer_at IS NULL THEN NULL
            ELSE o.delivered_customer_at > o.estimated_delivery_at + interval '1 day' END,
       r.review_score, o.batch_id, now()
FROM staging.orders o
JOIN staging.customers c ON c.customer_id = o.customer_id
JOIN mart.dim_customer d ON d.customer_unique_id = c.customer_unique_id
     AND d.valid_from <= o.purchase_ts AND (d.valid_to IS NULL OR d.valid_to > o.purchase_ts)
LEFT JOIN (SELECT order_id, COUNT(*) AS items_count, SUM(price) AS items_value, SUM(freight_value) AS freight_value
           FROM staging.order_items GROUP BY order_id) i ON i.order_id = o.order_id
LEFT JOIN (SELECT order_id, SUM(payment_value) AS payment_value FROM staging.payments GROUP BY order_id) p
       ON p.order_id = o.order_id
LEFT JOIN (SELECT order_id, AVG(score) AS review_score FROM staging.reviews GROUP BY order_id) r
       ON r.order_id = o.order_id
WHERE o.batch_id = ANY(%(batches)s)
ON CONFLICT (order_id) DO UPDATE SET
    customer_sk = EXCLUDED.customer_sk, order_status = EXCLUDED.order_status,
    items_count = EXCLUDED.items_count, items_value = EXCLUDED.items_value,
    freight_value = EXCLUDED.freight_value, order_value = EXCLUDED.order_value,
    payment_value = EXCLUDED.payment_value, delivery_days = EXCLUDED.delivery_days,
    is_late = EXCLUDED.is_late, review_score = EXCLUDED.review_score,
    batch_id = EXCLUDED.batch_id, loaded_at = now()
"""

FACT_ITEMS_SQL = """
INSERT INTO mart.fact_order_items (order_id, order_item_id, purchase_date_key, customer_sk, product_sk,
    seller_sk, price, freight_value, batch_id)
SELECT i.order_id, i.order_item_id, f.purchase_date_key, f.customer_sk, p.product_sk, s.seller_sk,
       i.price, i.freight_value, i.batch_id
FROM staging.order_items i
JOIN mart.fact_orders f ON f.order_id = i.order_id
JOIN mart.dim_product p ON p.product_id = i.product_id
JOIN mart.dim_seller s  ON s.seller_id = i.seller_id
WHERE i.batch_id = ANY(%(batches)s)
ON CONFLICT (order_id, order_item_id) DO UPDATE SET
    price = EXCLUDED.price, freight_value = EXCLUDED.freight_value,
    product_sk = EXCLUDED.product_sk, seller_sk = EXCLUDED.seller_sk, batch_id = EXCLUDED.batch_id
"""


def load_mart(run_id, batch_ids):
    conn = pg_connect()
    cur = conn.cursor()
    params = {"batches": list(batch_ids)}
    versions, changes = load_dim_customer_scd2(cur, batch_ids)
    cur.execute(FACT_ORDERS_SQL, params)
    n_orders = cur.rowcount

    if chaos("fail_load_mart"):
        # Provoked failure for the demo: half of the work is already committed,
        # then the task crashes. The next attempt must not create duplicates.
        conn.commit()
        conn.close()
        raise RuntimeError("Provoked failure in load_mart after fact_orders (flag file data/chaos/fail_load_mart)")

    cur.execute(FACT_ITEMS_SQL, params)
    n_items = cur.rowcount
    critical, failed = run_checks(cur, run_id, batch_ids, MART_CHECKS, "mart")
    if critical:
        conn.rollback()
        conn.close()
        raise ValueError(f"Mart checks failed: {', '.join(critical)}")
    conn.commit()
    conn.close()
    print(f"  mart: {versions} customer versions ({changes} SCD2 changes), "
          f"{n_orders:,} orders, {n_items:,} items", flush=True)
    return {"orders": n_orders, "items": n_items, "dq_failed": failed}