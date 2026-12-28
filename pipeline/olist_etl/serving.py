"""Serving layer: publish KPIs to Redis and close the run.

PostgreSQL (mart) is the single source of truth. After every successful load the
current KPIs are pre-computed and written to Redis, so that dashboards and the
shop front-end can read them with a single key lookup.
"""
from datetime import datetime, timezone

from .config import pg_connect, redis_connect


def _replace_zset(pipe, key, pairs):
    tmp = key + ":tmp"
    pipe.delete(tmp)
    if pairs:
        pipe.zadd(tmp, {str(k): float(v) for k, v in pairs})
        pipe.rename(tmp, key)   # atomic swap: readers never see a half-built ranking
    else:
        pipe.delete(key)


def publish(run_id, batch_ids):
    conn = pg_connect()
    cur = conn.cursor()
    r = redis_connect()

    cur.execute("SELECT orders, revenue, avg_order_value, on_time_rate, avg_review_score FROM mart.kpi_overview")
    orders, revenue, aov, on_time, review = cur.fetchone()
    cur.execute("SELECT category, revenue FROM mart.v_revenue_category")
    cats = cur.fetchall()
    cur.execute("SELECT state, revenue FROM mart.v_revenue_state")
    states = cur.fetchall()
    cur.execute("""SELECT f.order_id, f.order_status, f.order_value, c.state, f.purchase_ts,
                          f.delivery_days, f.review_score
                   FROM mart.fact_orders f JOIN mart.dim_customer c ON c.customer_sk = f.customer_sk
                   WHERE f.batch_id = ANY(%s)""", (list(batch_ids),))
    new_orders = cur.fetchall()

    now = datetime.now(timezone.utc).isoformat()
    pipe = r.pipeline(transaction=True)   # MULTI/EXEC: all keys change together
    pipe.hset("kpi:overview", mapping={
        "orders": int(orders or 0), "revenue": float(revenue or 0), "avg_order_value": float(aov or 0),
        "on_time_rate": float(on_time or 0), "avg_review_score": float(review or 0), "updated_at": now})
    _replace_zset(pipe, "rank:categories", cats)
    _replace_zset(pipe, "rank:states", states)
    for oid, status, value, state, ts, ddays, score in new_orders:
        pipe.hset(f"order:{oid}", mapping={
            "status": status, "value": float(value), "state": state or "", "purchase_ts": ts.isoformat(),
            "delivery_days": "" if ddays is None else float(ddays),
            "review_score": "" if score is None else float(score)})
    pipe.execute()

    # batches reached the serving layer -> done; freshness = release by source -> now
    cur.execute("""UPDATE etl.batches SET status='done', processed_at=now()
                   WHERE batch_id = ANY(%s)""", (list(batch_ids),))
    cur.execute("""SELECT MAX(EXTRACT(EPOCH FROM processed_at - released_at)) FROM etl.batches
                   WHERE batch_id = ANY(%s)""", (list(batch_ids),))
    freshness = float(cur.fetchone()[0] or 0)
    conn.commit()
    conn.close()
    r.hset("pipeline:last_run", mapping={"run_id": run_id, "batches": len(batch_ids),
                                          "freshness_s": round(freshness, 1), "finished_at": now})
    print(f"  serving: {len(new_orders):,} orders cached in Redis, freshness {freshness:.1f} s", flush=True)
    return {"freshness_s": freshness, "orders_cached": len(new_orders)}


# run bookkeeping (monitoring)
def start_run(run_id):
    conn = pg_connect()
    cur = conn.cursor()
    cur.execute("""INSERT INTO etl.runs (run_id, started_at, status) VALUES (%s, now(), 'running')
                   ON CONFLICT (run_id) DO UPDATE SET status='running'""", (run_id,))
    conn.commit()
    conn.close()


def finish_run(run_id, batch_ids, status="success"):
    conn = pg_connect()
    cur = conn.cursor()
    cur.execute("""
        UPDATE etl.runs r SET
            finished_at = now(),
            status = %(status)s,
            batches = %(n)s,
            rows_in = COALESCE((SELECT SUM(rows_in) FROM etl.batches WHERE batch_id = ANY(%(b)s)), 0),
            rows_rejected = COALESCE((SELECT SUM(rows_rejected) FROM etl.batches WHERE batch_id = ANY(%(b)s)), 0),
            dq_checks_failed = (SELECT COUNT(*) FROM quality.dq_results WHERE run_id = r.run_id AND NOT passed),
            runtime_s = EXTRACT(EPOCH FROM now() - r.started_at),
            max_freshness_s = (SELECT MAX(EXTRACT(EPOCH FROM processed_at - released_at))
                               FROM etl.batches WHERE batch_id = ANY(%(b)s))
        WHERE run_id = %(run)s""", {"status": status, "n": len(batch_ids), "b": list(batch_ids), "run": run_id})
    if status != "success":
        cur.execute("UPDATE etl.batches SET status='failed' WHERE batch_id = ANY(%s) AND status <> 'done'",
                    (list(batch_ids),))
    conn.commit()
    conn.close()