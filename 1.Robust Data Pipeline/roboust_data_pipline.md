# A) Designing a Robust Data Pipeline for Marketing Spend

How I would run FLIX's daily Google Ads spend pipeline in production: reliable enough that marketing can trust every number, and built so that more accounts, more ad platforms and more history do not require a redesign.

The hands-on part (B) implements the same design at small scale (SQLite, CSV files, Airflow in Docker). Each section ends with what the repo already does. See the [project README](../README.md) and [docs/DECISIONS.md](../docs/DECISIONS.md).

## Contents

1. [Requirements](#1-requirements)
2. [Architecture](#2-architecture)
3. [Data flow and layers](#3-data-flow-and-layers)
4. [Scheduling and orchestration](#4-scheduling-and-orchestration)
5. [Error handling and recovery](#5-error-handling-and-recovery)
6. [Data quality](#6-data-quality)
7. [Monitoring and alerting](#7-monitoring-and-alerting)
8. [Scalability](#8-scalability)
9. [Environments and delivery](#9-environments-and-delivery)
10. [Security and governance](#10-security-and-governance)
11. [Cost](#11-cost)
12. [Technology choices](#12-technology-choices)
13. [From the case study to production](#13-from-the-case-study-to-production)

---

## 1. Requirements

| Type | Requirement | Design consequence |
|---|---|---|
| Business | Daily spend in **EUR** by **country, brand, channel** | Gold table at grain `date x country x brand x channel`, FX conversion with dated rates |
| Business | Numbers are used to move budget: they must be **correct and explainable** | Audit before publish, reconciliation to source, lineage per row |
| Source behaviour | Google Ads **restates** cost for days after the spend date; each campaign-day is extracted several times, and the latest extraction is the truth | Rolling lookback window, deduplication by latest extraction, partition overwrite |
| Freshness | Yesterday's spend available every morning (e.g. by 06:00 CET) | Daily schedule after the extraction window, SLA monitoring |
| Reliability | A failed or bad run must never publish wrong numbers | Write-Audit-Publish, quarantine, idempotent reruns |
| Scale | Hundreds of ad accounts, several platforms (Google, Bing, YouTube, Meta), years of history | Per-account parallel extraction, partitioned storage, config-driven sources |

---

## 2. Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        GA["Google Ads API<br/>(one call per account)"]
        OT["Other platforms<br/>Bing / Meta / YouTube"]
        FX["FX rates<br/>(treasury / ECB)"]
        MD["Account master data<br/>+ domain to country seed"]
    end

    subgraph ORCH["Orchestration: Airflow (managed)"]
        DAG["marketing_spend_daily<br/>@daily + 10-day lookback"]
    end

    subgraph LAKE["Landing zone: object storage"]
        RAW["gs://landing/source=google_ads/<br/>load_date=YYYY-MM-DD/*.parquet<br/>immutable, versioned"]
    end

    subgraph DWH["Warehouse: BigQuery, one project per environment"]
        BR[("BRONZE<br/>raw as received<br/>+ load metadata")]
        SI[("SILVER<br/>typed, deduplicated,<br/>EUR-converted, enriched")]
        ST[("GOLD staging")]
        GO[("GOLD<br/>daily_spend_eur")]
        QU[("Quarantine")]
        ME[("Run & check<br/>metadata")]
    end

    subgraph CON["Consumers"]
        BI["Dashboards<br/>(Looker)"]
        DS["Analysts /<br/>bid optimisation"]
    end

    subgraph OBS["Observability"]
        AL["Alerts<br/>Slack / PagerDuty"]
        LI["Lineage<br/>OpenLineage"]
        DQ["Freshness, volume,<br/>reconciliation dashboards"]
    end

    GA & OT --> RAW
    FX & MD --> BR
    RAW -->|data contract| BR --> SI --> ST
    ST -->|audit pass| GO
    ST -->|audit fail| QU
    GO --> BI & DS
    DAG -. triggers and monitors .-> RAW & BR & SI & ST
    ST -. check results .-> ME --> DQ
    DAG -. failures, SLA misses .-> AL
    DAG -. lineage events .-> LI
```

Design principles:

1. **ELT, not ETL.** Land data unchanged first; all business logic runs in SQL in the warehouse, where it is versioned, testable and replayable.
2. **Immutable raw data.** Everything ever received stays in the landing zone and bronze, so any day can be rebuilt without calling the API again.
3. **Idempotent by partition.** Every step's output depends only on *(input snapshot, date window)*. Writes replace whole date partitions, never append.
4. **Nobody sees unaudited data.** Gold is only written by a publish step that runs after the checks pass.
5. **Thin orchestrator, fat library.** Airflow schedules, retries and alerts. Business logic lives in SQL/dbt models and a Python package that also runs from the CLI and in tests.

---

## 3. Data flow and layers

```mermaid
flowchart TB
    subgraph BRONZE["Bronze (raw, append-only)"]
        b1["costs: one row per extraction<br/>date, account, campaign, extracted_at, cost_micros"]
        b2["exchange_rates: currency, valid_from, valid_to, rate"]
        b3["account_info: account, currency, brand, channel, domain"]
    end
    subgraph SILVER["Silver (clean, conformed)"]
        s1["costs: latest extraction per campaign-day<br/>deterministic tie-break"]
        s2["exchange_rates: UTC intervals, half-open"]
        s3["campaign_spend_eur: LEFT JOIN accounts, country seed, FX<br/>cost_local, currency, fx_rate, cost_eur kept together"]
    end
    subgraph GOLD["Gold (business grain)"]
        g1["daily_spend_eur<br/>date x country x brand x channel"]
    end
    b1 --> s1 --> s3
    b2 --> s2 --> s3
    b3 --> s3
    s3 --> g1
```

| Layer | Contract | Key rules |
|---|---|---|
| **Landing** | Files exactly as returned by the API, partitioned by `load_date` | Never modified; lifecycle policy moves old files to cold storage |
| **Bronze** | Schema-on-read tables plus `batch_id`, `file_hash`, `loaded_at` | A file is loaded once (hash), so loads are idempotent |
| **Silver** | Typed, deduplicated, one row per `date x account x campaign` | Latest `extracted_at` wins; FX lookup on UTC half-open intervals; LEFT JOINs so nothing is silently dropped |
| **Gold** | One row per `date x country x brand x channel`, EUR | Money stays in integer micros or `NUMERIC` until presentation; `run_id` on every row for lineage |

---

## 4. Scheduling and orchestration

**Schedule.** One run per day, after the source's own extraction has finished (the sample shows extractions at 02:00). A run for day *D* rebuilds *D − N … D*, where *N* (10 in the sample) covers how long Google Ads keeps restating cost. Each day is therefore recomputed *N + 1* times and converges on the final value without any special "correction" job.

```mermaid
flowchart LR
    E["extract_accounts<br/>(list active accounts)"] --> X["extract_costs<br/>.expand(account_id)<br/>pool: google_ads_api"]
    X --> L["load_bronze"]
    F["load_fx_rates"] --> L
    L --> T["build_silver_and_gold_staging<br/>(dbt run --select +daily_spend)"]
    T --> A{"audit<br/>(dbt test / checks)"}
    A -->|pass| P["publish<br/>(atomic partition swap)"]
    A -->|fail| Q["quarantine<br/>+ fail run"]
    P & Q --> R["record_run_metadata<br/>trigger_rule=all_done"]
    P --> N["notify consumers<br/>(Airflow Asset / dataset event)"]
```

| Concern | Decision |
|---|---|
| Parallelism | Dynamic task mapping, one task per ad account. A **pool** caps concurrent API calls under Google's quota; `max_active_tis_per_dag` protects the warehouse. |
| Overlapping windows | `max_active_runs=1`: consecutive runs rebuild overlapping partitions, so they must not run at the same time. |
| Backfill | `catchup=True` with a fixed `start_date`. Any date range can be re-run with `airflow dags backfill`; idempotent writes make this safe. |
| Dates | Only from the run's `data_interval_start`, never from the wall clock, so a rerun of last Tuesday produces last Tuesday's numbers. |
| Dependencies | Downstream DAGs (dashboards, bid optimisation) are scheduled on the gold **Asset** being updated, not on a clock time. |
| Late or missing source files | A sensor with a timeout waits for the extraction; after the timeout the run proceeds and the `window_empty` / volume checks flag the gap. |

---

## 5. Error handling and recovery

| Failure | Example | Handling |
|---|---|---|
| **Transient** | API 5xx or rate limit, warehouse timeout, network | Retries with exponential backoff (3x), per-task `execution_timeout`; exponential backoff in the API client on `RESOURCE_EXHAUSTED` |
| **Contract violation** | Column renamed, cost not an integer, timestamp format changed | Fail the load immediately (no retries: the data will not fix itself), alert the owner, raw file kept for replay |
| **Data quality** | Missing FX rate, unknown account, totals do not reconcile | Quarantine the window with the failed checks; gold keeps the last good version; run marked failed so it is visible |
| **Partial failure** | One of 300 account extractions fails | Only that mapped task retries; the run publishes only when all accounts have loaded or the account is explicitly excluded with a warning |
| **Bad logic shipped** | A wrong transformation is released | Fix the code, then backfill the affected range: raw data is immutable and every step idempotent |
| **Infrastructure loss** | Scheduler or worker dies mid-task | Tasks are atomic: each write is one transaction or partition swap, so a killed task leaves either the old or the new state, never half |

```mermaid
stateDiagram-v2
    [*] --> Staged: write window to staging
    Staged --> Audited: run checks
    Audited --> Published: all blocking checks pass
    Audited --> Quarantined: any blocking check fails
    Published --> [*]: gold partitions swapped atomically
    Quarantined --> Staged: fix data or code, rerun same window
```

---

## 6. Data quality

Checks run on every window **before** publishing. Each has a severity: **block** stops publishing, **warn** publishes and alerts.

| Check | Severity | Why it matters for marketing spend |
|---|---|---|
| Schema / data contract at ingestion | block | Upstream API changes are caught at the door |
| FX rate exists for every non-EUR row | block | A missing rate would silently understate spend |
| Every account is known (brand, channel, country) | block | Unattributed spend makes the breakdown wrong |
| Grain uniqueness (campaign-day, gold key) | block | Join fan-out would double-count spend |
| Reconciliation: Σ source = Σ silver = Σ gold (per day) | block | Proves no row was lost or duplicated in transformation |
| Spend ≥ 0 | block | Basic sanity of the source |
| Country mapping coverage | warn | New domain: publish as `UNMAPPED`, owner adds it to the seed |
| Duplicate extractions with the same timestamp | warn | Resolved by a deterministic tie-break, but worth raising with the source owner |
| Volume / spend anomaly vs. trailing 28 days (e.g. ±30%) | warn | Catches a paused account or a tracking bug before the business does |
| Freshness: max `spend_date` = yesterday | warn → page after SLA | Stakeholders know whether today's numbers are complete |

Check results are stored per run (`run_id`, check, failing rows), which turns data quality into a dashboard and an audit trail instead of a log line.

---

## 7. Monitoring and alerting

| Signal | Source | Alert |
|---|---|---|
| Task / DAG failure | Airflow `on_failure_callback` | Slack `#marketing-data-alerts`; PagerDuty when on the critical path |
| SLA: gold complete by 06:00 CET | Deadline check on the DAG | Page the on-call engineer; heads-up to marketing |
| Quarantined window | Run metadata table | Slack with failed checks and a link to the query |
| Freshness and volume anomalies | Check results | Slack (warn) |
| Pipeline health trends | `meta_pipeline_runs`: duration, rows, spend per run | Dashboard |
| Lineage and impact | OpenLineage events from Airflow and dbt | "Which dashboards use this table?" before a change |
| Cost | Warehouse billing export | Budget alert on bytes processed per run |

Logs are structured (JSON with `run_id`, window, account) so a single failing account can be traced end to end.

---

## 8. Scalability

```mermaid
flowchart LR
    subgraph Today["Today: sample"]
        a1["3 accounts<br/>~4k rows / month<br/>1 platform"]
    end
    subgraph Growth["Growth"]
        a2["300+ accounts<br/>10M+ rows / year<br/>4 platforms"]
    end
    Today -->|same DAG, same SQL| Growth
```

| Dimension | How the design scales |
|---|---|
| **More accounts** | Extraction is mapped per account and runs in parallel under an API pool; the list of accounts comes from config or the API, not from code. |
| **More data / history** | Bronze, silver and gold are **partitioned by date** and clustered by account/country, so each run scans only *window x accounts*, not all history. Silver becomes **incremental** (`merge` on the natural key for the window) instead of a full rebuild. |
| **More platforms** | Each source gets its own extract and bronze table but maps to the **same silver contract** (`date, account, campaign, cost_micros, currency, extracted_at`). Gold gets a `platform` dimension. Adding Meta means adding a source config and one staging model; the core logic does not change. |
| **More consumers** | Gold is exposed through governed views or a semantic layer; downstream DAGs subscribe to the gold Asset. |
| **Compute** | Warehouse compute scales on its own; Airflow runs on a managed service with the Kubernetes/Celery executor, so workers scale horizontally. |
| **Near-real-time** | Not needed for daily budget decisions. If intraday pacing is required later, an hourly run of the same DAG with a 1-day window is enough before considering streaming. |

---

## 9. Environments and delivery

```mermaid
flowchart LR
    D["dev<br/>personal schema / project<br/>sample data"] -->|pull request| C["CI<br/>ruff, sqlfluff, unit tests,<br/>dbt build on test data"]
    C -->|merge to main| T["test / staging<br/>prod-like sample,<br/>full DAG run"]
    T -->|release tag + approval| P["prod<br/>scheduled DAG,<br/>stakeholder data"]
```

- **Same code, different config.** The environment selects the warehouse project, bucket and credentials; the DAG and SQL are identical.
- **Isolation.** Separate projects and service accounts per environment; prod credentials exist only in prod Airflow's secrets backend.
- **Promotion of one artefact.** DAGs, SQL/dbt models and seeds are released together as one versioned image. Nobody edits prod by hand.
- **Safe changes to gold.** Schema changes are additive; breaking changes are released as a new version of the table or view, with consumers migrated before the old one is dropped.

---

## 10. Security and governance

- Secrets (API tokens, service accounts) in a secrets manager, injected into Airflow at run time; nothing in git.
- Least privilege: the pipeline writes only its own datasets; consumers get read access to gold views only.
- The data contains no personal data (account and campaign level only). Account and campaign names are still treated as confidential business data.
- Every gold row carries the `run_id` that produced it; run metadata and raw files make every number traceable to its source file.
- Business mappings (domain to country, tie-break rules) are versioned in git with an owner and documented decisions.

---

## 11. Cost

- Partition pruning and clustering keep each daily run proportional to the window size.
- Incremental silver instead of full rebuilds once history grows.
- Raw files move to cold storage after 90 days but stay replayable.
- Query cost per run is tracked in run metadata and alerted on.

---

## 12. Technology choices

| Component | Choice | Alternatives considered | Why |
|---|---|---|---|
| Orchestration | Apache Airflow (Cloud Composer / MWAA / Astronomer) | Dagster, Prefect | Industry standard, dynamic task mapping, data-aware scheduling, rich retry/SLA features |
| Extraction | Google Ads API via Python client, per-account tasks | BigQuery Data Transfer Service for Google Ads, Fivetran/Airbyte | Full control of the restatement window and multi-platform consistency; the managed transfer is a valid lower-effort option for Google-only |
| Landing | GCS / S3, Parquet | Direct API-to-warehouse loads | Immutable replay source, cheap, decouples extraction from loading |
| Warehouse | BigQuery | Snowflake, Redshift | Serverless, partitioned tables, native Google Ads ecosystem |
| Transformations | dbt Core (run from Airflow via Cosmos) | Dataform, stored procedures | Versioned SQL, tests, docs and lineage; each model visible as an Airflow task |
| Data quality | dbt tests + custom reconciliation checks | Great Expectations, Soda | Checks live next to the models; block/warn severity |
| Observability | Airflow callbacks, OpenLineage, Slack/PagerDuty | Monte Carlo and similar | Open standards first; add a commercial tool when the number of pipelines justifies it |

---

## 13. From the case study to production

| Design element | Case study (part B) | Production |
|---|---|---|
| Sources | 3 CSV files in `landing-data/` | Google Ads API per account into GCS |
| Data contract | [`contracts.py`](../src/flix_spend/contracts.py): columns and formats checked per row | Same idea, enforced at load and as dbt contracts |
| Bronze / silver / gold | SQLite tables and views in [`sql/`](../sql/) | BigQuery datasets, dbt models |
| Idempotency | File hash in bronze, delete + insert of the window in one transaction | Partition overwrite / `MERGE` |
| Lookback | `lookback_days=10` DAG param | Same |
| Write-Audit-Publish | `gold_daily_spend_staging` → 9 checks → `gold_daily_spend` or quarantine | Same flow, staging dataset and partition swap |
| Run metadata | `meta_pipeline_runs`, `meta_audit_check_results` | Same tables plus a dashboard |
| Orchestration | Airflow 3 in Docker, LocalExecutor | Managed Airflow, Kubernetes executor |
| Environments | `dev.db` / `test.db` / `prod.db` | One warehouse project per environment |
| Quality gates in code | ruff (incl. Airflow rules), sqlfluff, 24 tests, CI | Same, plus dbt build in CI |

The parts that make the pipeline reliable (immutable raw data, idempotent windows, audit before publish, run metadata) are already implemented. Moving to production mostly swaps storage and compute.

---