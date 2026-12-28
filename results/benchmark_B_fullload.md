# Serving latency: PostgreSQL vs. Redis (200 requests each, after 20 warm-up requests)

| Query | PostgreSQL mean (ms) | PostgreSQL p95 (ms) | Redis mean (ms) | Redis p95 (ms) | Factor (mean) |
|---|---:|---:|---:|---:|---:|
| KPI overview (5 KPIs) | 41.90 | 93.54 | 0.43 | 0.57 | 97.4x |
| Top 10 categories by revenue | 85.14 | 145.74 | 0.40 | 0.81 | 213.1x |
| Order lookup by order_id | 2.53 | 4.32 | 1.74 | 3.75 | 1.5x |

PostgreSQL database size: 217 MB · Redis memory: 21.17M (98,481 keys)
