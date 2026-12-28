"""Automated data quality checks.

Every check is a SQL query that returns the number of failing rows.
* critical -> the pipeline stops BEFORE the data is published (quality gate)
* warn     -> the result is recorded and shown in the dashboard, the run continues

All results are stored in quality.dq_results (monitoring).
"""
from .config import pg_connect

B = "batch_id = ANY(%(batches)s)"

STAGING_CHECKS = [
    # name, severity, SQL returning the number of failing rows
    ("orders_keys_not_null", "critical",
     f"SELECT COUNT(*) FROM staging.orders WHERE {B} AND (order_id IS NULL OR customer_id IS NULL OR purchase_ts IS NULL)"),
    ("orders_order_id_unique", "critical",
     f"SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM staging.orders WHERE {B}"),
    ("orders_status_accepted_values", "critical",
     f"""SELECT COUNT(*) FROM staging.orders WHERE {B} AND order_status NOT IN
         ('created','approved','invoiced','processing','shipped','delivered','canceled','unavailable')"""),
    ("orders_customer_exists", "critical",
     f"""SELECT COUNT(*) FROM staging.orders o WHERE o.{B}
         AND NOT EXISTS (SELECT 1 FROM staging.customers c WHERE c.customer_id = o.customer_id)"""),
    ("items_referential_integrity", "critical",
     f"""SELECT COUNT(*) FROM staging.order_items i WHERE i.{B} AND (
           NOT EXISTS (SELECT 1 FROM staging.orders o WHERE o.order_id = i.order_id)
        OR NOT EXISTS (SELECT 1 FROM mart.dim_product p WHERE p.product_id = i.product_id)
        OR NOT EXISTS (SELECT 1 FROM mart.dim_seller s WHERE s.seller_id = i.seller_id))"""),
    ("items_price_not_negative", "critical",
     f"SELECT COUNT(*) FROM staging.order_items WHERE {B} AND (price < 0 OR freight_value < 0)"),
    ("reviews_score_in_range", "critical",
     f"SELECT COUNT(*) FROM staging.reviews WHERE {B} AND score NOT BETWEEN 1 AND 5"),
    # warnings: real issues of the source that are kept but made visible
    ("source_rows_quarantined", "warn",
     f"SELECT COUNT(*) FROM quality.rejected_rows WHERE {B}"),
    ("orders_without_items", "warn",
     f"""SELECT COUNT(*) FROM staging.orders o WHERE o.{B}
         AND NOT EXISTS (SELECT 1 FROM staging.order_items i WHERE i.order_id = o.order_id)"""),
    ("delivered_before_purchase", "warn",
     f"SELECT COUNT(*) FROM staging.orders WHERE {B} AND delivered_customer_at < purchase_ts"),
]

MART_CHECKS = [
    ("mart_order_count_matches_staging", "critical",
     f"""SELECT ABS((SELECT COUNT(*) FROM staging.orders WHERE {B})
                  - (SELECT COUNT(*) FROM mart.fact_orders WHERE {B}))"""),
    ("mart_revenue_reconciles_with_staging", "critical",
     f"""SELECT CASE WHEN ABS(COALESCE((SELECT SUM(price) FROM staging.order_items WHERE {B}),0)
                        - COALESCE((SELECT SUM(price) FROM mart.fact_order_items WHERE {B}),0)) < 0.01
                THEN 0 ELSE 1 END"""),
    ("dim_customer_one_current_version", "critical",
     """SELECT COUNT(*) FROM (SELECT customer_unique_id FROM mart.dim_customer
        WHERE is_current GROUP BY 1 HAVING COUNT(*) > 1) x"""),
]


def run_checks(cur, run_id, batch_ids, checks, layer):
    failed_critical = []
    failed_total = 0
    for name, severity, sql in checks:
        cur.execute(sql, {"batches": list(batch_ids)})
        n = int(cur.fetchone()[0] or 0)
        passed = n == 0
        cur.execute("INSERT INTO quality.dq_results (run_id, check_name, layer, severity, passed, failed_rows) "
                    "VALUES (%s,%s,%s,%s,%s,%s)", (run_id, name, layer, severity, passed, n))
        mark = "PASS" if passed else ("FAIL" if severity == "critical" else "WARN")
        print(f"  [{mark}] {layer}.{name}: {n} failing rows", flush=True)
        if not passed:
            failed_total += 1
            if severity == "critical":
                failed_critical.append(name)
    return failed_critical, failed_total


def check_staging(run_id, batch_ids):
    conn = pg_connect()
    cur = conn.cursor()
    critical, failed = run_checks(cur, run_id, batch_ids, STAGING_CHECKS, "staging")
    conn.commit()
    conn.close()
    if critical:
        raise ValueError(f"Quality gate failed - not published: {', '.join(critical)}")
    return failed