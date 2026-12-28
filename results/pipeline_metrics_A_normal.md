# Pipeline metrics

| Metric | Value |
|---|---:|
| Successful runs / failed runs | 13 / 0 |
| Batches processed | 34 |
| Orders in mart | 7,852 |
| Source rows processed | 41,140 |
| End-to-end runtime, sum of runs (s) | 483.3 |
| Runtime per run, mean (s) | 37.18 |
| Throughput (source rows / s of runtime) | 85 |
| Data freshness, mean (s) | 87.0 |
| Data freshness, max (s) | 313.4 |
| Data quality issues detected (rows in quarantine) | 529 |

## Rejected rows by reason

| Source | Reason | Rows |
|---|---|---:|
| payments | order rejected or unknown | 80 |
| order_items | order rejected or unknown | 79 |
| reviews | review score outside 1-5 | 75 |
| orders | duplicate delivery of the same order | 75 |
| order_items | missing or negative price/freight | 74 |
| reviews | order rejected or unknown | 71 |
| geolocation | coordinates outside Brazil | 42 |
| orders | unknown order_status | 38 |
| orders | missing order_id or customer_id | 37 |

## Data quality checks

| Check | Severity | Runs not passed / total | Failing rows (sum) |
|---|---|---:|---:|
| dim_customer_one_current_version | critical | 0 / 13 | 0 |
| items_price_not_negative | critical | 0 / 13 | 0 |
| items_referential_integrity | critical | 0 / 13 | 0 |
| mart_order_count_matches_staging | critical | 0 / 13 | 0 |
| mart_revenue_reconciles_with_staging | critical | 0 / 13 | 0 |
| orders_customer_exists | critical | 0 / 13 | 0 |
| orders_keys_not_null | critical | 0 / 13 | 0 |
| orders_order_id_unique | critical | 0 / 13 | 0 |
| orders_status_accepted_values | critical | 0 / 13 | 0 |
| reviews_score_in_range | critical | 0 / 13 | 0 |
| delivered_before_purchase | warn | 0 / 13 | 0 |
| orders_without_items | warn | 12 / 13 | 188 |
| source_rows_quarantined | warn | 13 / 13 | 529 |
