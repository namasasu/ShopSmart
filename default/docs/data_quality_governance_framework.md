# ShopSmart Data Quality Governance Framework

**POPIA-aligned | DMBOK-based | KM Maturity Model-driven**

| Field | Value |
| --- | --- |
| Document status | Draft for review |
| Version | 0.1 |
| Owner | Data Governance Lead (TBC) |
| Approvers | Information Officer, Compliance, Data Platform Lead |
| Review cycle | Quarterly, or upon material change to law, systems, or data flows |

> **Note:** This framework is an internal governance and engineering document. It supports — but does not replace — legal advice on POPIA (Act 4 of 2013). Obligations, exemptions, and consent mechanics should be confirmed with legal counsel / the Information Officer before operational reliance.

---

## 1. Purpose and Scope

This framework defines how ShopSmart governs **data quality** in a way that satisfies:

1. The **Protection of Personal Information Act (POPIA)** — the legal driver, especially the *Information Quality* condition, which requires personal information to be complete, accurate, not misleading, and updated where necessary.
2. **Company compliance policy** — internal standards for risk, security, and records management that this framework plugs into.
3. **DAMA-DMBOK** — the methodological backbone (Data Governance and Data Quality knowledge areas, roles, lifecycle).
4. The **KM Maturity Model** — the phased adoption lens: we progress governance capability through defined maturity levels rather than attempting everything at once.

**In scope:** all ShopSmart data assets on the Databricks Lakehouse (Unity Catalog `shopsmart` — `staging`, `bronze`, `silver`, `gold`, `analytics`), including the loyalty programme data (`shopsmart.staging.loyalty_members` and downstream layers), e-commerce, SAP POS, and master data domains.

**Out of scope (referenced only):** operational security controls (CISO domain), financial reporting controls (SOX-style, if applicable), and application-level consent capture UX — these interlock with this framework at defined points.

---

## 2. Why Data Quality Is a POPIA Obligation

POPIA is not only a privacy law; it makes **information quality a lawful-processing condition**. A poor-quality loyalty member record (stale email, duplicated identity, wrong tier) is not just a business error — it is a compliance failure that can lead to:

* Wrongful further processing (e.g. marketing to a data subject who withdrew consent).
* Inability to honour **data subject participation rights** (access, correction, deletion).
* Incorrect de-identification, defeating anonymisation claims.

### 2.1 The eight POPIA conditions and our DQ governance response

| # | POPIA condition | Core requirement | DQ governance control (owner) |
| --- | --- | --- | --- |
| 1 | Accountability | Responsible party must ensure all conditions are met | Governance council; documented data ownership per domain; this framework + policy register (Data Governance Lead) |
| 2 | Processing limitation | Lawfulness, minimality, purpose; collect directly from data subject where practicable | PII inventory & minimality review at schema design gate; PII classification tags in Unity Catalog (Data Steward) |
| 3 | Purpose specification | Process only for defined purposes; destroy/de-identify after retention expiry | Purpose register per dataset; retention rules enforced at platform level (Data Owner + Platform) |
| 4 | Further processing limitation | Further processing must be compatible with original purpose | Lineage-based purpose tracking: what gold/analytics datasets reuse loyalty PII and why (Data Steward) |
| 5 | **Information quality** | Complete, accurate, not misleading, kept updated | **The core of this framework**: DQ rules, expectations in pipelines, monitoring, issue remediation (Data Stewards + Engineers) |
| 6 | Openness | Data subject must know who processes what and why | Data inventory + processing notifications fed from the data catalog (Governance Lead) |
| 7 | Security safeguards | Technical & organisational measures; breach notification | UC column masks, row filters, ABAC, audit logging; access model tied to classification (Platform + Security) |
| 8 | Data subject participation | Access, correction, objection, objection to direct marketing | DSAR runbook; quality-verified golden records in `silver` as the single correction source (Governance Lead + Operations) |

### 2.2 Other POPIA touchpoints relevant to ShopSmart

* **Direct marketing (s. 69):** the loyalty programme's electronic marketing requires data subject consent (or existing-customer exceptions). Consent status must therefore be **data of the highest quality** — a stale consent flag is a compliance incident. Consent and suppression lists are governed as first-class DQ rules.
* **Cross-border transfers (s. 72):** Xtreme Loyalty (SaaS) and Fivetran move personal information outside South Africa. Transfer-lawfulness records must be kept current (accuracy of legal metadata is a governed asset).
* **Breach notification (s. 22):** data quality monitoring (unexpected duplicates, volume anomalies) doubles as an early-warning control.
* **De-identification:** analytics uses of loyalty data should prefer pseudonymised/anonymised derivatives in `gold`/`analytics`; raw PII stays in restricted layers.

---

## 3. Company Compliance Alignment

This framework is designed to interlock with internal compliance rather than duplicate it:

* **Anchor points:** risk register entry for personal information processing; security standards (access, encryption, logging); records retention schedule; incident/breach response procedure.
* **Interfaces:** DQ incidents that involve personal information escalate into the company incident process, not a parallel one. PII-related schema changes route through compliance review gates.
* **Placeholders to complete with Compliance:** policy references, sign-off thresholds, and escalation contacts are marked **TBC** throughout and must be ratified before this document is issued as v1.0.

---

## 4. DMBOK Foundations

### 4.1 Knowledge areas in play

| DMBOK knowledge area | Role in this framework |
| --- | --- |
| Data Governance | The umbrella: operating model, council, stewardship, policy, escalation |
| Data Quality | The heart: dimensions, rules, measurement, profiling, remediation |
| Metadata Management | PII classification, business glossary, lineage as the evidence base for POPIA accountability |
| Master & Reference Data | Golden customer/member records; survivorship rules for dedup/correction |
| Data Architecture | Medallion layers (staging→bronze→silver→gold) as the quality zone model |
| Data Security | Access model, masking, ABAC — delivers POPIA condition 7 |
| Data Storage & Operations | Retention, VACUUM, backup windows feeding purpose-specification limits |

### 4.2 DMBOK data quality dimensions → ShopSmart rule catalog

| Dimension | Definition | Example rule in ShopSmart context |
| --- | --- | --- |
| Completeness | Required values present | `loyalty_members.email` and `mobile_phone` are non-null for enrolled members |
| Uniqueness | No unintended duplicates | One active row per `member_id` in `silver.customers` (survivorship from bronze dedup) |
| Validity | Values conform to format/domain | Email regex; mobile phone conforms to SA numbering plan; loyalty tier ∈ {Bronze, Silver, Gold, Platinum} |
| Accuracy | Value reflects the real world | Points balance reconciles against Xtreme Loyalty source within tolerance |
| Consistency | Same fact agrees across datasets | Member tier in `gold` matches `silver` as at the same snapshot date |
| Timeliness | Data available/updated when needed | Fivetran daily 04:00 SAST load lands before 06:00; pipeline SLA monitored |

Rules are catalogued per dataset with: rule ID, dimension, severity (blocking vs. warning), remediation owner, and POPIA linkage (does the rule protect a lawful-processing condition?).

---

## 5. Roles and Responsibilities (RACI)

| Activity | Information Officer | Data Owner (domain) | Data Steward | Data Custodian (platform) | Compliance | Data Engineer |
| --- | --- | --- | --- | --- | --- | --- |
| Approve this framework | A | R | C | C | C | I |
| PII classification & tagging | I | A | R | C | C | I |
| Define DQ rules per dataset | I | A | R | C | C | C |
| Implement expectations/pipelines | I | I | C | C | I | R |
| DQ monitoring & reporting | I | A | R | C | I | C |
| DQ incident triage & fix | I | A | R | C | I | R |
| DSAR fulfilment (access/correction) | A | C | R | C | C | I |
| Retention/deletion execution | I | A | C | R | C | C |
| Breach assessment & notification | A | C | C | R | R | I |

*Legend: R = Responsible, A = Accountable, C = Consulted, I = Informed.*

Initial appointments are **TBC**; the minimum viable set to start: an accountable Information Officer (a legal role under POPIA), one Data Owner per domain (customers/loyalty, products, transactions), and stewardship duties assigned to existing squad members rather than new headcount.

---

## 6. KM Maturity Model: Phased Capability Progression

We adopt the KM maturity lens: governance capability is built level by level, each level unlocking the next. Target state for the DQ programme: **Level 4 within 18 months**.

| Level | Name | What DQ governance looks like | Evidence / exit criteria |
| --- | --- | --- | --- |
| 1 | Initial / Ad hoc | DQ issues found by consumers after the fact; no owners; fixes are heroic | (Starting point — acknowledge honestly in the assessment) |
| 2 | Managed / Repeatable | DQ rules exist for high-risk PII datasets; expectations run in pipelines; issues logged in a tracker | Expectations active on bronze loyalty tables; incident log in use; PII tagged in UC |
| 3 | Defined | Standard rule catalog, RACI, and this framework adopted; DQ gates in the SDLC; retention schedule enforced | Framework v1.0 approved; new dataset checklist mandatory; lineage available for all silver+ tables |
| 4 | Measured | Quantitative DQ scores per dataset/dimension; trend dashboards; SLAs; POPIA evidence produced from telemetry | Lakehouse Monitoring dashboards; monthly POPIA evidence pack auto-generated |
| 5 | Optimizing | Predictive/preventive controls; continuous improvement loop; self-service quality for data consumers | DQ regressions auto-triage; rule catalogue evolves from observed failure patterns |

**Assessment cadence:** self-assessment every 6 months against these exit criteria; gaps become the roadmap backlog.

### 6.1 Roadmap by maturity level

* **L1→L2 (months 0–3):** PII inventory and UC tagging; expectations on `staging`/`bronze` loyalty + customers tables; DQ incident tracker; DMBOK rule catalog for the 5 highest-risk datasets.
* **L2→L3 (months 3–9):** framework ratification (this doc → v1.0); RACI appointments; DQ gates in SD pipeline design reviews; retention/deletion automation; DSAR runbook.
* **L3→L4 (months 9–18):** dimension-scored monitoring across silver/gold; executive DQ dashboard; consent-flag quality rules; automated POPIA evidence packs; annual maturity reassessment.

---

## 7. Operating Processes

### 7.1 Data quality lifecycle (DMBOK-aligned)
**Define → Measure → Assess → Improve**, run continuously per domain:

1. **Define:** steward drafts rules (dimensions, thresholds, POPIA linkage); owner approves.
2. **Measure:** rules implemented as SDP **expectations** in the pipelines (bronze = quarantine posture, silver = blocking posture) and as Lakehouse Monitoring checks.
3. **Assess:** severity-weighted scores per dataset; failures triaged via the issue workflow.
4. **Improve:** root-cause fix at source where possible; survivorship/mastering for duplicates; rule recalibrated; lesson fed back into the catalog.

### 7.2 DQ issue management

* Every failed blocking expectation creates an **incident** with severity (P1: PII integrity/consent metadata; P2: gold/analytics wrong values; P3: cosmetic).
* P1 incidents involving personal information auto-escalate to the company incident process and are assessed for POPIA breach notification (s. 22) by the Information Officer.

### 7.3 POPIA-linked runbooks

* **DSAR (access/correction):** single source of truth = quality-governed `silver` customer/member records; corrections applied upstream so they propagate; response logged for the accountability record.
* **Retention & deletion:** purpose register drives per-dataset retention; execution via platform tooling (deletion/overwrite jobs, `VACUUM`, retention table properties); verified by reconciliation counts, not assumed.
* **Consent & suppression:** consent flags treated as DQ-critical attributes (completeness + freshness rules); suppression list checked in every marketing-eligible dataset build.

---

## 8. Technical Implementation on Databricks

This is where the framework becomes enforceable rather than aspirational — the platform provides the control points:

| Control | POPIA/DMBOK anchor | Databricks mechanism |
| --- | --- | --- |
| PII inventory & classification | Processing limitation; metadata mgmt | **UC tags** (`pii`, `sensitivity`, `purpose`) applied via governed tags/automations; required on new silver+ datasets |
| Row/column-level protection | Security safeguards | **Column masks** (email, mobile_phone in loyalty data), **row filters**, **ABAC** instead of broad grants |
| DQ rules in-flight | Information quality | **SDP expectations** in the `shopsmart` pipelines (bronze: warn/quarantine; silver: drop/block with incident) |
| Ongoing measurement | Information quality; L4 maturity | **Lakehouse Monitoring** (freshness, volume, null-rate, drift) on silver/gold customer & loyalty tables |
| Accountability evidence | Accountability; openness | **UC lineage** (who consumes loyalty PII downstream — feeds further-processing review) + **system-table audit logs** for access review packs |
| Purpose/retention enforcement | Purpose specification | Retention table properties + scheduled deletion jobs; purpose recorded in table comments/glossary |
| Direct-marketing safety | s. 69 | Marketing-eligible views built only from consent-verified, suppression-checked silver records |

**Design principle:** quality gates live *in the pipelines* (left-shifted), not in after-the-fact audits — which is exactly what the medallion layering already gives us structurally.

---

## 9. Metrics and Reporting

| Metric | Definition | Audience / cadence |
| --- | --- | --- |
| Dataset DQ score | Severity-weighted pass rate across active rules | Data Owners / monthly |
| PII rule pass rate | Pass rate of rules flagged `pii-linked` | Information Officer & Compliance / monthly |
| Incident volume & MTTR | Open P1/P2 incidents; mean time to remediation | Governance council / monthly |
| Freshness SLA attainment | Loads landing within agreed windows | Platform + consumers / weekly |
| Maturity score | Self-assessment vs. L1–L5 exit criteria | Steering / semi-annual |

Reporting is itself governed data: dashboards draw from monitored tables, with lineage back to raw expectations results — so the POPIA evidence pack is a query, not a project.

---

## 10. My Recommendations (agent input)

1. **Start narrow, start PII:** the loyalty member dataset is your highest POPIA exposure and is already flowing daily — make it the Level-2 flagship: tags + masks + expectations on `staging.loyalty_members` → `bronze.loyalty_members_raw` → silver customer mastering. A visible win there funds the rest.
2. **Make consent a DQ dimension in practice, not policy:** most POPIA marketing failures are stale-consent data failures. Treat the consent flag with the same rigor as `member_id` uniqueness.
3. **Let the platform carry the paperwork:** every manual control you can replace with UC tags/lineage/audit/system-table evidence is an evidence artifact you get for free at audit time.
4. **Close the loop with the correction right:** a DSAR correction that doesn't propagate to gold is an ongoing non-compliance. The silver-mastering approach in §7.3 is what makes corrections durable.
5. **Ratify before scaling:** get framework v1.0 signed by the Information Officer early (even with TBC placeholders converted to real names) so Level-3 work has a mandate.

---

## 11. Open Items (to resolve before v1.0)

* [ ] Appoint named Data Owners and Stewards per domain; confirm Information Officer registration status.
* [ ] Compliance to supply policy references, breach thresholds, and escalation contacts.
* [ ] Confirm retention schedule values per dataset (purpose register workshop).
* [ ] Legal review of cross-border transfer mechanisms for Xtreme Loyalty/Fivetran (s. 72 basis).
* [ ] Decide DQ tooling depth: expectations-only vs. Lakehouse Monitoring dashboards vs. both (budget dependency).

---

*End of document.*
