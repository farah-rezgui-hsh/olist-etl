"""Measurements for the report.

1. Serving latency: the same question answered by PostgreSQL (mart) and by Redis (cache).
2. Pipeline metrics from the monitoring tables: end-to-end runtime, throughput,
   data freshness and number of detected data quality issues.

  python -m olist_etl.benchmark            # writes results/benchmark.md and results/pipeline_metrics.md
"""
import os
import random
import statistics
import time

from .config import DATA_DIR, pg_connect, redis_connect

N = int(os.getenv("BENCH_N", "500"))
WARMUP = 20
RESULTS_DIR = os.getenv("RESULTS_DIR", os.path.join(os.path.dirname(DATA_DIR), "results"))


def measure(fn, args_list):
    for a in args_list[:WARMUP]:
        fn(a)
    times = []
    for a in args_list:
        t = time.perf_counter()
        fn(a)
        times.append((time.perf_counter() - t) * 1000)
    times.sort()
    return {"mean": statistics.mean(times), "p50": times[len(times) // 2],
            "p95": times[int(len(times) * 0.95) - 1], "max": times[-1]}


def main():
    os.makedirs(RESULTS_DIR, exist_ok=True)
    conn = pg_connect()
    cur = conn.cursor()
    r = redis_connect()
    cur.execute("SELECT order_id FROM mart.fact_orders")
    order_ids = [row[0] for row in cur.fetchall()]
    if not order_ids:
        raise SystemExit("mart is empty - run the pipeline first")
    sample = [random.choice(order_ids) for _ in range(N)]
    same = [None] * N

    def pg(sql, param=False):
        def run(a):
            cur.execute(sql, (a,) if param else None)
            cur.fetchall()
        return run

    cases = [
        ("KPI overview (5 KPIs)",
         pg("SELECT * FROM mart.kpi_overview"),
         lambda a: r.hgetall("kpi:overview"), same),
        ("Top 10 categories by revenue",
         pg("SELECT category, revenue FROM mart.v_revenue_category ORDER BY revenue DESC LIMIT 10"),
         lambda a: r.zrevrange("rank:categories", 0, 9, withscores=True), same),
        ("Order lookup by order_id",
         pg("""SELECT f.order_status, f.order_value, c.state, f.purchase_ts, f.delivery_days, f.review_score
               FROM mart.fact_orders f JOIN mart.dim_customer c ON c.customer_sk = f.customer_sk
               WHERE f.order_id = %s""", param=True),
         lambda a: r.hgetall(f"order:{a}"), sample),
    ]

    lines = [f"# Serving latency: PostgreSQL vs. Redis ({N} requests each, after {WARMUP} warm-up requests)", "",
             "| Query | PostgreSQL mean (ms) | PostgreSQL p95 (ms) | Redis mean (ms) | Redis p95 (ms) | Factor (mean) |",
             "|---|---:|---:|---:|---:|---:|"]
    for name, pg_fn, redis_fn, args in cases:
        a = measure(pg_fn, args)
        b = measure(redis_fn, args)
        lines.append(f"| {name} | {a['mean']:.2f} | {a['p95']:.2f} | {b['mean']:.2f} | {b['p95']:.2f} | "
                     f"{a['mean'] / b['mean']:.1f}x |")
        print(lines[-1], flush=True)

    cur.execute("SELECT pg_size_pretty(pg_database_size(current_database()))")
    pg_size = cur.fetchone()[0]
    redis_mem = r.info("memory").get("used_memory_human")
    redis_keys = r.dbsize()
    lines += ["", f"PostgreSQL database size: {pg_size} · Redis memory: {redis_mem} ({redis_keys:,} keys)"]
    with open(os.path.join(RESULTS_DIR, "benchmark.md"), "w") as f:
        f.write("\n".join(lines) + "\n")

    # pipeline metrics
    cur.execute("""SELECT COUNT(*), COALESCE(SUM(runtime_s),0), COALESCE(AVG(runtime_s),0),
                          COALESCE(SUM(rows_in),0), COALESCE(SUM(rows_rejected),0)
                   FROM etl.runs WHERE status = 'success'""")
    runs, total_rt, avg_rt, rows_in, rows_rej = cur.fetchone()
    cur.execute("""SELECT COUNT(*), AVG(EXTRACT(EPOCH FROM processed_at - released_at)),
                          MAX(EXTRACT(EPOCH FROM processed_at - released_at))
                   FROM etl.batches WHERE status = 'done'""")
    batches, avg_fresh, max_fresh = cur.fetchone()
    cur.execute("SELECT COUNT(*) FROM etl.runs WHERE status = 'failed'")
    failed_runs = cur.fetchone()[0]
    cur.execute("SELECT source, reason, COUNT(*) FROM quality.rejected_rows GROUP BY 1, 2 ORDER BY 3 DESC")
    reasons = cur.fetchall()
    cur.execute("""SELECT check_name, severity, COUNT(*) FILTER (WHERE NOT passed), COUNT(*),
                          SUM(failed_rows) FROM quality.dq_results GROUP BY 1, 2 ORDER BY 2, 1""")
    checks = cur.fetchall()
    cur.execute("SELECT COUNT(*) FROM mart.fact_orders")
    orders = cur.fetchone()[0]

    m = ["# Pipeline metrics", "",
         "| Metric | Value |", "|---|---:|",
         f"| Successful runs / failed runs | {runs} / {failed_runs} |",
         f"| Batches processed | {batches} |",
         f"| Orders in mart | {orders:,} |",
         f"| Source rows processed | {int(rows_in):,} |",
         f"| End-to-end runtime, sum of runs (s) | {float(total_rt):.1f} |",
         f"| Runtime per run, mean (s) | {float(avg_rt):.2f} |",
         f"| Throughput (source rows / s of runtime) | {float(rows_in) / float(total_rt or 1):,.0f} |",
         f"| Data freshness, mean (s) | {float(avg_fresh or 0):.1f} |",
         f"| Data freshness, max (s) | {float(max_fresh or 0):.1f} |",
         f"| Data quality issues detected (rows in quarantine) | {int(rows_rej):,} |",
         "", "## Rejected rows by reason", "", "| Source | Reason | Rows |", "|---|---|---:|"]
    m += [f"| {s} | {rs} | {n:,} |" for s, rs, n in reasons]
    m += ["", "## Data quality checks", "", "| Check | Severity | Runs not passed / total | Failing rows (sum) |",
          "|---|---|---:|---:|"]
    m += [f"| {c} | {sev} | {nf} / {nt} | {int(fr or 0):,} |" for c, sev, nf, nt, fr in checks]
    with open(os.path.join(RESULTS_DIR, "pipeline_metrics.md"), "w") as f:
        f.write("\n".join(m) + "\n")
    print("\n".join(m), flush=True)
    print(f"\nresults written to {RESULTS_DIR}", flush=True)


if __name__ == "__main__":
    main()