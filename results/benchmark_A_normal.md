# Serving latency: PostgreSQL vs. Redis (200 requests each, after 20 warm-up requests)

| Query | PostgreSQL mean (ms) | PostgreSQL p95 (ms) | Redis mean (ms) | Redis p95 (ms) | Factor (mean) |
|---|---:|---:|---:|---:|---:|
| KPI overview (5 KPIs) | 3.13 | 4.15 | 0.54 | 1.70 | 5.8x |
| Top 10 categories by revenue | 19.93 | 35.11 | 0.43 | 0.55 | 46.1x |
| Order lookup by order_id | 0.90 | 1.41 | 0.53 | 1.08 | 1.7x |

PostgreSQL database size: 40 MB · Redis memory: 3.23M (7,856 keys)
