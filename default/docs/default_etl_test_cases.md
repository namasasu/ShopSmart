# ShopSmart ETL Test Cases

Functional test cases for the ShopSmart ETL landscape, automated by the `default_etl_tests` job (see [Automation](#automation)). Two pipelines are covered:

* **TC-ETL-001** — the `default_etl` pipeline (dev id c6140bbf-ec5d-4ea5-9091-e2b2a35ca7f1), publishing to `shopsmart.tatendanamasasu514`: `loyalty_members_snapshot` (non-PII projection of `shopsmart.staging.loyalty_members`) and `loyalty_tier_summary` (member_count and total_points per loyalty_tier).
* **TC-ETL-002** — the **ShopSmart Data Pipeline** (id 4a194eed-eb44-426d-9c9d-b2fc2ef9f1b0, source at `/Users/tatendanamasasu514@gmail.com/shopsmart_data_pipeline_ed4d33d8/transformations`), the medallion ETL: staging (Fivetran/Qlik) → bronze (6 raw MVs) → silver (customers, transactions, loyalty_transactions, products) → gold (customer_360, product_performance, sales_daily_agg) plus ML feature datasets in `workspace.default`.

All expectations are recomputed from SOURCE tables (staging/bronze/silver), never from the pipeline's own downstream output, so a pipeline cannot pass by agreeing with itself.

## TC-ETL-001: end-to-end functional validation of the loyalty datasets

| Field | Value |
| --- | --- |
| Date | 2026-12-16 |
| Pipeline | [dev tatendanamasasu514] default_etl (c6140bbf-ec5d-4ea5-9091-e2b2a35ca7f1) |
| Level | L2 integration (real pipeline update on real tables) |
| Result | PASS (11 of 11 checks) |
| Update id | cbd863f9-8e9d-4440-afd9-70315dba37bd (selective refresh of both datasets, COMPLETED) |

### Objective

Verify the pipeline does what it is supposed to do: project the staging loyalty members to a PII-free snapshot and aggregate a correct per-tier summary, with outputs provably consistent with the source table.

### Preconditions

- The bundle's dev target is deployed and the pipeline is idle.
- `shopsmart.staging.loyalty_members` is readable and stable during the test (80 rows at test time).

### Steps

1. Capture the baseline: staging schema and row count, and the current output tables.
2. Start a selective update of both datasets (regular refresh, not full refresh).
3. Wait for COMPLETED.
4. Run the checks below with SQL. The summary checks recompute expectations from the staging SOURCE, not from the pipeline's own snapshot, so the pipeline cannot pass by agreeing with itself.

### Checks and expected results

| # | Check | Expected | Actual |
| --- | --- | --- | --- |
| 1 | Snapshot exposes exactly member_id, date_joined, loyalty_tier, points_balance; no PII (first_name, last_name, email, mobile_phone) or Fivetran columns | exact 4 columns, no PII | PASS |
| 2 | Staging row count | 80 | 80, PASS |
| 3 | Snapshot row count equals staging row count | equal | PASS |
| 4 | Staging projection minus snapshot (EXCEPT) | 0 rows | PASS |
| 5 | Snapshot minus staging projection (EXCEPT) | 0 rows | PASS |
| 6 | Summary row count equals distinct tiers in staging | equal | PASS |
| 7 | Per-tier member_count and total_points equal the aggregate recomputed from staging | 0 mismatching rows | PASS |
| 8 | member_count sums to the snapshot row count | equal | PASS |
| 9 | total_points has no NULLs (a non-numeric points_balance would cast to NULL and poison a tier sum) | 0 NULLs | PASS |
| 10 | Every staging points_balance is cast-safe (TRY_CAST to long not NULL) | 0 rows | PASS |
| 11 | Staging loyalty_tier has no NULLs | 0 rows | PASS |

### Observed output (2026-12-16)

| loyalty_tier | member_count | total_points |
| --- | --- | --- |
| Bronze | 16 | 54771 |
| Gold | 25 | 59643 |
| Platinum | 23 | 52407 |
| Silver | 16 | 44947 |

Total members 80 of 80 staged; total points 211768. Both dataset statuses COMPLETED with 80 and 4 rows respectively; incrementalization was NO_CHANGE (staging unchanged since the previous update, so this refresh confirmed existing rows rather than rewriting them).

## TC-ETL-002: whole medallion ETL pipeline (staging → bronze → silver → gold)

| Field | Value |
| --- | --- |
| Date | 2026-12-16 |
| Pipeline | ShopSmart Data Pipeline (4a194eed-eb44-426d-9c9d-b2fc2ef9f1b0) + default_etl (c6140bbf-…)
| Level | L2 integration (real pipeline updates on real tables, expectations recomputed from sources) |
| Result | PASS (27 of 27 checks, verified on live data before automation) |

### Objective

Validate the whole ETL chain: every source row landed in bronze, silver applied exactly the documented business rules (dedup, filters, mastering), and gold reconciles to silver — plus the ML feature datasets the pipeline publishes.

### Checks and expected results

| # | Check | Expected |
| --- | --- | --- |
| TC2-01…06 | Bronze row counts equal staging row counts for all six sources (customers_sap, ecom_customers, ecom_orders, loyalty_members, materials_master, pos_transactions) | equal, nothing lost or invented at landing |
| TC2-07 | silver.customers has one row per customer_id (DQ-LOY-SLV-003) | rows == distinct customer_id |
| TC2-08 | Every silver.customers customer_id exists in the bronze union (SAP KUNNR ∪ ecom user_id ∪ active loyalty member_id) | 0 orphans |
| TC2-09 | No source-deleted loyalty member (\_fivetran_deleted=TRUE) is active in silver.customers (DQ-LOY-BRZ-005) | 0 rows |
| TC2-10 | silver.customers source_system domain is exactly SAP_ERP / ECOMMERCE_MYSQL / XTREME_LOYALTY | 0 violations |
| TC2-11 | silver.transactions row count equals POS-valid + ECOM-valid bronze rows, where valid = the transformation's own filters (non-null ids/dates/amounts, amount > 0, status ≠ CANCELLED) | equal |
| TC2-12 | silver.transactions transaction_id is unique across channels | rows == distinct ids |
| TC2-13 | silver.transactions satisfies channel (POS/ECOMMERCE), currency (ZAR/USD/EUR/GBP), positive-amount, non-null-date domains | 0 violations |
| TC2-14 | Every loyalty_transactions member_id is an active bronze loyalty member (DQ-LOY-SLV-007) | 0 orphans |
| TC2-15 | Every loyalty_transactions transaction_id exists in silver.transactions | 0 orphans |
| TC2-16 | No negative points_earned / points_redeemed in loyalty_transactions | 0 rows |
| TC2-17 | silver.products has one row per valid distinct SAP material (non-null MATNR/MAKTX, leading zeros stripped) | equal to bronze distinct count |
| TC2-18 | gold.customer_360 covers every silver.customers customer exactly once | equal counts |
| TC2-19 | gold.customer_360 exposes no direct PII columns — email, full_name, phone, street_address (DQ-LOY-XLY-002) | no PII columns |
| TC2-20 | customer_360 per-customer total_transactions / total_revenue match the aggregate recomputed from silver.transactions | 0 mismatches |
| TC2-21 | Every gold.product_performance product_id exists in silver.products | 0 orphans |
| TC2-22 | gold.product_performance covers every silver product exactly once | equal counts |
| TC2-23 | sales_daily_agg daily_revenue and transaction_count match the full recompute from silver.transactions + silver.products per (date, channel, store_id, product_category with Unknown fallback) | 0 mismatches |
| TC2-24 | sales_daily_agg has no negative revenue / transaction counts | 0 rows |
| TC2-25 | workspace.default.customer_features is populated | > 0 rows |
| TC2-26 | workspace.default.transaction_fraud_features is populated | > 0 rows |
| TC2-27 | workspace.default.product_affinity row count (informational — 0 is expected while e-commerce transactions carry no product_id, so no co-purchase pairs exist) | reported |

### Observed output (2026-12-16, verified before automation)

All 27 checks green: bronze 100/60/1000/80/20/2000 rows matching staging; silver.customers 230 unique customers (no orphans, no deleted members active); silver.transactions 3000 = 2000 POS + 1000 ECOM; loyalty_transactions 1121 fully referential; products 20/20; customer_360 230 rows, PII-free, 0 metric mismatches; product_performance 20/20; sales_daily_agg 2241 rows, 0 recompute mismatches; customer_features 60 and transaction_fraud_features 1121 populated; product_affinity 0 (expected).

## Automation

TC-ETL-001 and TC-ETL-002 are automated as the `default_etl_tests` job (`resources/default_etl_tests.job.yml`): tasks `refresh_shopsmart_data_pipeline` (ShopSmart Data Pipeline, by pipeline id — it is not a bundle resource) and `refresh_default_etl` each trigger a pipeline update and wait for it to complete, then task `run_etl_checks` runs all 11 + 27 checks in `src/default_etl/tests/etl_pipeline_checks`. The checks task only runs after BOTH pipeline runs COMPLETED; any failed check (or a failed pipeline update) fails the job and sends the `on_failure` email. Check results are displayed in the task output.

### Notes and caveats

- The update was a regular selective refresh. With no staging changes since the previous run it confirms pipeline health; the content checks are what prove correctness.
- All staging columns, including points_balance and date_joined, are STRING; the cast to long in the summary is why checks 9 and 10 exist.
- Re-run guidance: refresh both datasets (selective update), then re-run the checks; they read only the three tables and are safe to repeat.
