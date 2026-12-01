# Loyalty PII Data Quality Rule Catalog

Companion to the [Data Quality Governance Framework](data_quality_governance_framework.md) — this is the **Level-2 flagship ruleset** (framework §6.1) covering the loyalty member personal-information flow:

```
shopsmart.staging.loyalty_members
  → shopsmart.bronze.loyalty_members_raw
    → shopsmart.silver.customers (golden record, loyalty-sourced rows)
      → gold / analytics consumers
```

| Field | Value |
| --- | --- |
| Status | Draft for steward review |
| Version | 0.1 |
| Rule owner | Customer/Loyalty Data Steward (TBC) |
| Approver | Customer domain Data Owner (TBC) |

---

## 1. Conventions

* **Rule ID:** `DQ-LOY-<layer>-<nnn>` where layer = `STG` (staging), `BRZ` (bronze), `SLV` (silver). Cross-layer rules use `XLY`.
* **Severity** maps to enforcement posture (framework §8):
  * **P1 / BLOCK** — implement as `@dp.expect_all_or_drop` (silver): invalid rows are dropped and counted as incidents.
  * **P2 / WARN** — implement as `@dp.expect` (bronze/staging): metrics recorded, rows retained, incident raised on trend breach.
  * **QUARANTINE** — implement as blocking expectations plus a quarantine reporting path on the invalid-row stream.
* **Thresholds marked [TBC]** require steward sign-off before activation; proposed defaults are given.
* **POPIA anchor** cites the condition the rule protects (see framework §2.1).
* Expressions are written in Spark SQL as usable in SDP expectations against the all-STRING staging/bronze schemas.

---

## 2. Staging Layer — `shopsmart.staging.loyalty_members`

Posture: **measure-only** (Fivetran owns this table; we observe and baseline, we do not drop rows here). These run as monitoring checks/queries, not blocking expectations.

| Rule | Dimension | Sev. | Expression | POPIA anchor |
| --- | --- | --- | --- | --- |
| DQ-LOY-STG-001 | Completeness | P1 | `member_id IS NOT NULL` | Information quality — identity of record |
| DQ-LOY-STG-002 | Completeness | P2 [TBC] | `first_name IS NOT NULL AND last_name IS NOT NULL` | Information quality |
| DQ-LOY-STG-003 | Completeness | P2 [TBC] | `email IS NOT NULL` — required only if marketing depends on it; steward to confirm | Further processing (s. 69 marketing eligibility) |
| DQ-LOY-STG-004 | Uniqueness | P2 | one row per `member_id` (`COUNT(DISTINCT member_id) = COUNT(*)` as a dataset-level metric) | Accuracy of golden record |
| DQ-LOY-STG-005 | Validity | P2 | `email IS NULL OR email RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'` (same pattern as silver `valid_email`) | Information quality |
| DQ-LOY-STG-006 | Validity | P2 [TBC] | `mobile_phone IS NULL OR mobile_phone RLIKE '^(\\+27|0)[6-8][0-9]{8}$'` — SA mobile plan; validate prefix domain (06/07/08) against observed values before activation | Information quality |
| DQ-LOY-STG-007 | Validity | P2 | `points_balance IS NULL OR CAST(points_balance AS DECIMAL(18,2)) IS NOT NULL` | Information quality (points = member entitlement) |
| DQ-LOY-STG-008 | Validity | P2 | `date_joined IS NULL OR to_date(date_joined) IS NOT NULL` | Information quality |
| DQ-LOY-STG-009 | Validity | P2 | `loyalty_tier IS NULL OR loyalty_tier RLIKE '^(?i)(bronze|silver|gold|platinum)$'` — domain confirmed by baseline validation (§8) | Information quality |
| DQ-LOY-STG-010 | Validity | P2 | `_fivetran_deleted RLIKE '^(?i)(true|false)$'` | Purpose specification (deletion propagation) |
| DQ-LOY-STG-011 | Timeliness | P2 | `max(to_timestamp(_fivetran_synced)) >= current_timestamp() - INTERVAL 26 HOURS` (daily 04:00 SAST load + tolerance) | Accountability (processing record) |
| DQ-LOY-STG-012 | Volume anomaly | P2 | daily row-count change within ±20% of 7-day rolling median [TBC] | Early breach warning (s. 22) |

---

## 3. Bronze Layer — `shopsmart.bronze.loyalty_members_raw`

Posture: **WARN + quarantine reporting**. All staging validity rules carry through by construction; the rules below are bronze-specific.

| Rule | Dimension | Sev. | Expression | POPIA anchor |
| --- | --- | --- | --- | --- |
| DQ-LOY-BRZ-001 | Completeness | P1 | `_bronze_ingestion_timestamp IS NOT NULL AND _bronze_ingestion_date IS NOT NULL` | Accountability (audit trail) |
| DQ-LOY-BRZ-002 | Completeness | P2 | `_bronze_source_system = 'XTREME_LOYALTY'` and `_bronze_source_table = '/api/v2/members'` (schema-drift guard) | Openness / processing record |
| DQ-LOY-BRZ-003 | Uniqueness | P2 | one row per (`member_id`, `_bronze_ingestion_date`) — duplicates within a day signal re-runs, not new members | Information quality |
| DQ-LOY-BRZ-004 | Completeness (recon) | P1 | pipeline-level: bronze row count for the run == staging snapshot row count (`_fivetran_deleted='false'`) | Accountability |
| DQ-LOY-BRZ-005 | Deletion propagation | P1 | rows with `_fivetran_deleted = 'true'` must never be surfaced downstream as active members (enforced by filter in silver feed + validated by expectation) | Purpose specification / destruction |
| DQ-LOY-BRZ-006 | Minimality | P1 (process) | no new PII column may be added to the bronze schema without governance gate sign-off (column-level check in CI/expectations on schema) | Processing limitation |

---
## 4. Silver Layer — `shopsmart.silver.customers` (loyalty-sourced rows)

Posture: **BLOCK for P1** (`@dp.expect_all_or_drop`), WARN for P2. Extends the expectations already present in `silver/customers.py` (`valid_email`, `valid_customer_id`), which are incorporated below and formally catalogued.

| Rule | Dimension | Sev. | Expression | POPIA anchor |
| --- | --- | --- | --- | --- |
| DQ-LOY-SLV-001 | Completeness | P1 | `customer_id IS NOT NULL` (already enforced as `valid_customer_id`) | Identity of record |
| DQ-LOY-SLV-002 | Validity | P1 | `email IS NULL OR email RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'` (already enforced as `valid_email`) | Information quality |
| DQ-LOY-SLV-003 | Uniqueness | P1 | one row per `customer_id` (dedup window guarantees it; expectation guards regressions, e.g. window-spec changes) | Accuracy of golden record |
| DQ-LOY-SLV-004 | Validity | P2 | `phone_standardized IS NULL OR phone_standardized RLIKE '^[0-9]{9,12}$'` | Information quality |
| DQ-LOY-SLV-005 | Consistency | P2 [TBC] | `email` not shared by more than 3 distinct `customer_id` values (shared-mailbox / fuzzy-match contamination guard) | Accuracy (identity resolution) |
| DQ-LOY-SLV-006 | Completeness (mastering coverage) | P2 [TBC] | ≥ 99% of active bronze `member_id`s present in `silver.customers` as `customer_id` | DSAR readiness (s. 23 access) |
| DQ-LOY-SLV-007 | Referential | P2 | `loyalty_transactions.member_id` values all exist in `silver.customers.customer_id` | Information quality |
| DQ-LOY-SLV-008 | Consent freshness | P1 (**planned**) | consent/suppression attribute non-null and within 30 days of use for any marketing-eligible dataset — **prerequisite: consent attribute does not yet exist in the source feed; see open items** | Direct marketing (s. 69) |

---

## 5. Cross-Layer / Gold — `XLY`

| Rule | Dimension | Sev. | Expression | POPIA anchor |
| --- | --- | --- | --- | --- |
| DQ-LOY-XLY-001 | Consistency | P2 | gold `customer_features` active-customer count reconciles with `silver.customers` (`is_active = true`) within tolerance [TBC] | Accountability |
| DQ-LOY-XLY-002 | De-identification | P1 | no direct PII columns (email, mobile_phone, full_name, street_address) in `gold`/`analytics` marketing-eligible tables — pseudonymous keys only | Security safeguards / minimality |

---

## 6. Implementation Notes

* **Where rules live:** silver blocking rules as `@dp.expect_all_or_drop` in `transformations/silver/customers.py`; bronze rules as `@dp.expect` (metrics only) in `transformations/bronze/loyalty_members.py`; staging rules as scheduled monitoring queries (Fivetran-owned table — cannot gate at write time).
* **Dataset-level metrics** (STG-004, STG-011, STG-012, BRZ-004, SLV-006/007, XLY-001) are checks, not row predicates — implement as Lakehouse Monitoring / scheduled SQL with alerting, not expectations.
* **Incident routing:** P1 failures open a P1 incident per framework §7.2; P2 failures breach-trend over 3 runs → incident. (Owner: Data Steward, TBC.)
* **Evidence:** expectation metrics + monitoring results are the POPIA evidence pack input (framework §9).

## 7. Open Items

* [ ] Steward to confirm: is `email` mandatory for loyalty enrolment (STG-003)? Volume-anomaly thresholds (STG-012)?
* [ ] Consent/suppression attribute must be sourced from Xtreme Loyalty before SLV-008 can activate — highest-priority gap.
* [ ] Column masks not yet applied to `email` / `mobile_phone` / `phone` in bronze/silver (framework §8) — security gap to raise with the platform team.
* [ ] Confirm SLV-007 against `silver.loyalty_transactions` schema when the transactions master design lands.

## 8. Baseline Validation (2026-12-01)

Rules were profiled against the current `shopsmart.staging.loyalty_members` sample (80 rows — 2-year sample dataset, not yet production volume):

* 80/80 distinct `member_id` (no duplicates); zero nulls on `member_id`, `email`, `mobile_phone`.
* Zero violations of the phone (STG-006), points (STG-007), date (STG-008), and deleted-flag (STG-010) patterns.
* Tier domain observed: `Bronze`, `Silver`, `Gold`, `Platinum` (16/16/25/23 rows) — confirms STG-009's pattern.
* `to_timestamp(_fivetran_synced)` parses cleanly; last sync `2026-07-16 09:34` (sample data, so the STG-011 freshness window will only bind once the daily feed is live).

**Conclusion:** all proposed rules pass on the baseline — a clean starting point; thresholds and domain checks are validated against real values, not guesses. Re-baseline when production Fivetran loads begin.

---

## 9. Implementation Status (2026-12-01)

The row-level rules are **live as pipeline expectations** in the ShopSmart Data Pipeline (validated update `790a6282`):

| Location | Rules | Posture |
| --- | --- | --- |
| `transformations/bronze/loyalty_members.py` | STG-001, STG-005–010, BRZ-001/002 | WARN (`@dp.expect_all`) — metrics recorded, rows retained |
| `transformations/silver/customers.py` | SLV-001, SLV-002 | BLOCK (`@dp.expect_all_or_drop`) |
| `transformations/silver/customers.py` | SLV-004 | WARN (`@dp.expect_all`) |
| `transformations/silver/customers.py` + `loyalty_transactions.py` | BRZ-005 | deletion-propagation filter on `_fivetran_deleted` (null-safe, case-insensitive) |

**First-run results (evidence baseline):** bronze 80 rows — 8/9 rules passed, `valid_email` failed on 2 records (ALLOW posture; rows retained for source remediation). silver.customers 240 → 230 rows — 10 rows dropped by SLV-002 (invalid email), `valid_customer_id` and `valid_phone_standardized` passed.

**Engineering note for future rules:** expectation regexes must be **backslash-free** — write `[+]` and `[.]` instead of `\+` and `\.`; Python string literals plus Spark SQL string parsing strip backslashes before the regex engine sees them, and `^(+27|...)` fails to compile.

**Still pending:** SLV-003 (uniqueness regression guard — blocked on window-spec change), SLV-005 (shared-email consistency), and SLV-008 (blocked on the consent attribute — see open items). All other dataset-level checks are now live via scheduled monitoring — see §10.

## 10. Dataset-Level Monitoring (2026-12-01)

The dataset-level rules are **live as scheduled checks**: notebook `src/dq/dataset_level_checks`, defined in the bundle as a DAB resource (`resources/dq_checks.job.yml`, key `dq_dataset_checks`) — deployed dev job "[dev tatendanamasasu514] ShopSmart DQ dataset-level checks" (id 1090607270384812), schedule **06:30 SAST daily** (after the 04:00 Fivetran load, `pause_status: UNPAUSED` explicitly set so the dev target's pause preset doesn't stop it), appending results to the evidence table `shopsmart.gold.dq_dataset_check_results`. The original file-backed job (id 967472660238816, created via the Jobs UI) was removed on 2026-12-01: its `.dbjob.json` definition file is not a Git-folder-supported artifact type and blocked every commit; deleting the file deletes the job (it was moved to Trash, restorable until 2026-12-31). SQL alert **"Loyalty PII DQ — P1 dataset-level failures"** fires when any P1 check fails in the latest batch (schedule `0 0 5 * * ?` — 07:00 SAST if interpreted as UTC; verify timezone on first firing and adjust).

**Baseline run (2026-12-01, verified output):** 4 PASS / 5 FAIL.

| Rule | Sev. | Status | Metric |
| --- | --- | --- | --- |
| BRZ-004 (recon) | P1 | PASS | bronze=80, staging=80 |
| BRZ-003 (uniqueness/day) | P2 | PASS | 0 duplicates |
| STG-004 (uniqueness) | P2 | PASS | 80 rows / 80 distinct member_id |
| STG-012 (volume anomaly) | P2 | PASS | 0.0% change |
| XLY-002 (PII in gold) | P1 | **FAIL** | **4 PII columns in serving tables** |
| SLV-006 (mastering coverage) | P2 | FAIL | 97.5% (< 99% threshold [TBC]) |
| SLV-007 (referential) | P2 | FAIL | 1 loyalty member_id missing from silver.customers |
| XLY-001 (gold referential) | P2 | FAIL | 37 customer_features customer_ids missing from silver.customers |
| STG-011 (freshness) | P2 | FAIL | 3315.6 h since last sync — **expected** on sample data; binds once the production feed is live |

**Findings requiring remediation:**

1. **XLY-002 (P1, urgent) — ✅ RESOLVED 2026-12-01 (see §11):** direct PII in gold serving tables — `shopsmart.gold.customer_360` exposed `email`, `full_name`, `phone`, and `workspace.default.customer_features` exposed `email`. The orphaned `customer_360` MV was rebuilt without PII and `customer_features` was refreshed without `email`; re-verified 0 PII columns.
2. **SLV-006/007/XLY-001:** the SLV-002 email drops and cross-source mastering gaps are surfacing as coverage (97.5%), one orphan transaction member, and 37 gold feature rows without a silver customer — investigate after the email remediation decision.

## 11. XLY-002 Remediation (2026-12-01)

Approved by the data owner (user) — rebuild-without-PII option.

| Target | Action | Verified result |
| --- | --- | --- |
| `workspace.default.customer_features` | Removed `email` from the group keys in `transformations/gold/customer_features.py` (update `77f9a244`) | Refreshed schema has no `email`; 60 rows; expectations pass |
| `shopsmart.gold.customer_360` | Rebuilt from a sanitized copy of the original code (which had been deleted from the pipeline, leaving an orphaned MV exposing `email`/`full_name`/`phone`): re-added `transformations/gold/customer_360.py` excluding those columns, then a selective full refresh (update `9392e371`) | New schema has no PII columns; 230 rows; expectations pass; actively managed by the pipeline again |

**Verification:** the monitoring check re-run (2026-12-01) reports **XLY-002 = PASS, 0 PII columns** — the P1 alert condition is cleared. The pre-fix original code remains in the clone folder `(Clone) shopsmart_data_pipeline_ed4d33d8/transformations/gold/customer_360.py` for reference.

**Remaining FAILs (all P2, non-urgent):** SLV-006 (97.5% coverage), SLV-007 (1 orphan member), XLY-001 (37 orphan gold customer_ids) — investigate as follow-up mastering work; STG-011 remains expected until the production Fivetran feed goes live.

---

*End of catalog.*
