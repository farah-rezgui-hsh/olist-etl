# Pipeline metrics

| Metric | Value |
|---|---:|
| Successful runs / failed runs | 6 / 0 |
| Batches processed | 111 |
| Orders in mart | 98,477 |
| Source rows processed | 515,606 |
| End-to-end runtime, sum of runs (s) | 744.3 |
| Runtime per run, mean (s) | 124.06 |
| Throughput (source rows / s of runtime) | 693 |
| Data freshness, mean (s) | 681.3 |
| Data freshness, max (s) | 1086.1 |
| Data quality issues detected (rows in quarantine) | 6,895 |

## Rejected rows by reason

| Source | Reason | Rows |
|---|---|---:|
| order_items | order rejected or unknown | 1,086 |
| payments | order rejected or unknown | 1,013 |
| reviews | review score outside 1-5 | 964 |
| orders | duplicate delivery of the same order | 964 |
| order_items | missing or negative price/freight | 958 |
| reviews | order rejected or unknown | 946 |
| orders | missing order_id or customer_id | 495 |
| orders | unknown order_status | 469 |
| geolocation | coordinates outside Brazil | 42 |

## Data quality checks

| Check | Severity | Runs not passed / total | Failing rows (sum) |
|---|---|---:|---:|
| dim_customer_one_current_version | critical | 0 / 6 | 0 |
| items_price_not_negative | critical | 0 / 6 | 0 |
| items_referential_integrity | critical | 0 / 6 | 0 |
| mart_order_count_matches_staging | critical | 0 / 6 | 0 |
| mart_revenue_reconciles_with_staging | critical | 0 / 6 | 0 |
| orders_customer_exists | critical | 0 / 6 | 0 |
| orders_keys_not_null | critical | 0 / 6 | 0 |
| orders_order_id_unique | critical | 0 / 6 | 0 |
| orders_status_accepted_values | critical | 0 / 6 | 0 |
| reviews_score_in_range | critical | 0 / 6 | 0 |
| delivered_before_purchase | warn | 0 / 6 | 0 |
| orders_without_items | warn | 6 / 6 | 1,505 |
| source_rows_quarantined | warn | 6 / 6 | 6,895 |
