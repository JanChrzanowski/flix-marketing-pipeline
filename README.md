# flix-marketing-pipeline

Daily Google Ads spend in **EUR**, broken down by **country, brand and channel**, delivered by an Airflow pipeline with built-in data quality gates.

![Python 3.12](https://img.shields.io/badge/python-3.12-3776AB?logo=python&logoColor=white)
![Airflow 3.0](https://img.shields.io/badge/airflow-3.0-017CEE?logo=apacheairflow&logoColor=white)
![SQLite](https://img.shields.io/badge/warehouse-SQLite-003B57?logo=sqlite&logoColor=white)
![ruff](https://img.shields.io/badge/lint-ruff-D7FF64?logo=ruff&logoColor=black)
![sqlfluff](https://img.shields.io/badge/sql-sqlfluff-blue)

```bash
docker compose up -d
```

That one command starts Airflow, builds the warehouse and backfills the whole case-study period. About 7 minutes later (41 daily runs) the result is in `warehouse/prod.db`, table `gold_daily_spend`. The UI is at <http://localhost:8080> (`airflow` / `airflow`).

---

## Contents

1. [Quickstart](#quickstart)
2. [Output](#output)
3. [Architecture](#architecture)
4. [Orchestration](#orchestration)
5. [Data quality](#data-quality)
6. [Data issues found](#data-issues-found)
7. [Environments: dev, test, prod](#environments-dev-test-prod)
8. [Scaling to production](#scaling-to-production)
9. [Configuration](#configuration)
10. [Project structure](#project-structure)
11. [Testing and code quality](#testing-and-code-quality)
12. [Assumptions and decisions](#assumptions-and-decisions)
13. [Use of AI tools](#use-of-ai-tools)
14. [Trade-offs and next steps](#trade-offs-and-next-steps)

---

## Quickstart

Requirements: a UNIX-like shell, plus **Docker** (with Compose v2) for Airflow, and/or **[uv](https://docs.astral.sh/uv/)** for the local run. uv installs Python 3.12 itself.

| Goal | Command | Writes to |
|---|---|---|
| Full pipeline in Airflow, backfilled | `docker compose up -d` (or `make up`) | `warehouse/prod.db` |
| Local one-liner without Airflow: install, lint, test, run | `make all` | `warehouse/dev.db` |
| Run one window locally | `uv run flix-spend run --start 2025-01-01 --end 2025-01-31` | `warehouse/dev.db` |
| Daily run with the lookback window | `uv run flix-spend run --date 2025-01-31` | `warehouse/dev.db` |
| Tests only | `make test` | temporary `test.db` files |
| Stop, or wipe everything | `make down` / `make reset` | |

Without `make`, use the commands in the [Makefile](Makefile) directly. They are one-line `uv run ...` or `docker compose ...` calls. Run `make` with no target to list all commands.

Look at the result:

```bash
sqlite3 warehouse/prod.db "SELECT * FROM gold_daily_spend ORDER BY spend_date DESC LIMIT 5;"
```

---

## Output

**`gold_daily_spend`**: one row per `spend_date x country x brand x channel` (primary key).

| Column | Type | Meaning |
|---|---|---|
| `spend_date` | TEXT (ISO date) | Day the spend occurred (`SEGMENTS_DATE`) |
| `country` | TEXT | ISO country from the account domain; `GLOBAL` or `UNMAPPED` otherwise |
| `brand` | TEXT | `FlixBus`, `FlixTrain`, `Greyhound`, ... |
| `channel` | TEXT | Account `CHANNEL_TYPE`: `nonbrand`, `mixed`, `youtube`, ... |
| `spend_eur` | REAL | Spend in EUR, rounded to cents, for reporting |
| `spend_eur_micros` | INTEGER | Exact spend in EUR micros; sum this one |
| `campaign_count` | INTEGER | Campaigns contributing to the row |
| `run_id` | TEXT | Pipeline run that last published the row (lineage) |

January 2025 per group:

```sql
SELECT country, brand, channel, COUNT(*) AS days, ROUND(SUM(spend_eur_micros) / 1e6, 2) AS spend_eur
FROM gold_daily_spend
WHERE spend_date BETWEEN '2025-01-01' AND '2025-01-31'
GROUP BY country, brand, channel;
```

| country | brand | channel | days | spend_eur |
|---|---|---|---:|---:|
| BR | FlixBus | nonbrand | 31 | 82,658.27 |
| DE | FlixTrain | mixed | 31 | 182,192.34 |
| HU | FlixBus | nonbrand | 31 | 81,099.39 |

The total of 345,949.996 EUR matches an independent recomputation in Python `Decimal` to within 2.4 micro-euros per group.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[Google Ads costs CSV]
        B[Exchange rates CSV]
        C[Account info CSV]
        S[seeds/domain_country.csv]
    end

    subgraph Warehouse["SQLite warehouse (one file per environment)"]
        direction LR
        BR[("BRONZE<br/>files as received<br/>append-only, one batch per file hash")]
        SI[("SILVER<br/>typed, deduplicated,<br/>joined, converted to EUR")]
        subgraph GOLD["GOLD: Write-Audit-Publish"]
            W[gold_daily_spend_staging] --> AU{audit<br/>9 checks}
            AU -->|pass| P[(gold_daily_spend)]
            AU -->|blocking failure| Q[(gold_daily_spend_quarantine)]
        end
        M[(meta_pipeline_runs<br/>meta_audit_check_results)]
    end

    A & B & C -->|data contract| BR --> SI --> W
    S --> SI
    P --> BI[Marketing dashboards / analysts]
    AU -.-> M
```

| Layer | Objects | Purpose |
|---|---|---|
| **Bronze** | `bronze_costs`, `bronze_exchange_rates`, `bronze_account_info`, `bronze_load_batches` | Raw files as TEXT, never modified. Every file is validated against a [data contract](src/flix_spend/contracts.py) and loaded once, keyed by its SHA-256, so any later step can be replayed. |
| **Silver** | `silver_costs`, `silver_exchange_rates`, `silver_account_info`, `silver_campaign_spend_eur` (views) | Latest extraction per campaign-day, UTC-normalised FX intervals, LEFT JOINs to accounts, the country seed and rates, conversion to EUR. Grain: `spend_date x account x campaign`. |
| **Gold** | `gold_daily_spend` (+ `_staging`, `_quarantine`) | Aggregated to the business grain. Published only after the audit passes. |
| **Meta** | `meta_pipeline_runs`, `meta_audit_check_results` | One row per run (window, status, rows, totals, failed checks) and every check result. |

All transformations are plain SQL in [`sql/`](sql/), one statement per file with bound parameters. Python ([`src/flix_spend`](src/flix_spend)) only reads files, runs that SQL in transactions and decides publish or quarantine. It uses the standard library only.

---

## Orchestration

The DAG [`marketing_spend_daily`](dags/marketing_spend_daily.py) runs once per day. It only wires tasks to functions in [`flix_spend.pipeline`](src/flix_spend/pipeline.py), so the same steps run from the CLI and in tests without Airflow.

```mermaid
flowchart LR
    L[load_bronze] --> G[build_gold_staging] --> A{audit<br/>branch}
    A -->|all blocking checks pass| P[publish]
    A -->|any blocking check fails| Q["quarantine<br/>(fails the run)"]
    P --> R["record_run<br/>trigger_rule=all_done"]
    Q --> R
```

| Task | What it does | On failure |
|---|---|---|
| `load_bronze` | Creates or upgrades the schema, refreshes seeds, loads new files (already-seen hashes are skipped) | Contract violation: fails at once, no retry |
| `build_gold_staging` | Aggregates silver for the run's window into staging, tagged with `run_id` | Retries with backoff |
| `audit` | Runs 9 SQL checks, stores the results, branches | Retries with backoff |
| `publish` | In one transaction: deletes the window from gold, inserts the staged rows | Retries; the transaction makes it all-or-nothing |
| `quarantine` | Moves staged rows to quarantine with the failed checks, then fails the run so alerting fires | Gold keeps the last good numbers |
| `record_run` | Writes the run's status, row counts and spend to `meta_pipeline_runs`, whatever happened upstream | |

How the DAG behaves:

- **Schedule and window.** `@daily` from 2025-01-01. A run for day *D* recomputes *D − 10 … D* (`lookback_days`, a DAG param). Google Ads restates cost for up to 10 days, so each day is rebuilt 11 times and converges on the final value.
- **Idempotent by design.** Bronze skips files it has seen. Gold is overwritten per window (delete + insert in one transaction). Staging, quarantine and check results are keyed by `run_id`. Rerunning or clearing any task, or backfilling any range, gives the same tables.
- **Backfill.** `catchup=True` with a fixed `start_date`. `max_active_runs=1` because consecutive windows overlap. `end_date` is 2025-02-10, the edge of the sample data. Drop it in production.
- **Retries only where they help.** 3 retries with exponential backoff and a 30-minute `execution_timeout` per task. Contract, config and data-quality errors are raised as `AirflowFailException`, so bad data fails at once instead of retrying 3 times.
- **Alerting.** `on_failure_callback` logs an alert; in production it would page or post to Slack. A quarantined run fails visibly in the UI, and the reason is in `meta_audit_check_results`.
- **No wall-clock logic.** Dates come only from `data_interval_start`. A ruff rule bans `datetime.now()` and `date.today()` in the codebase.
- **Demo setting.** `is_paused_upon_creation=False` makes `docker compose up` run end-to-end. In production DAGs start paused and are switched on during release.

---

## Data quality

Every run audits its window before anything is published. Each check is a SQL file in [`sql/audit/`](sql/audit/) returning the number of failing rows.

| Check | Severity | Catches |
|---|---|---|
| `fx_rate_missing` | block | Cost in a currency/date with no exchange rate |
| `account_unknown` | block | Cost for an account missing from account info |
| `campaign_grain_unique` | block | A join fanned out (e.g. overlapping FX intervals) |
| `negative_spend` | block | Negative cost |
| `spend_reconciles` | block | Local spend changed through the joins, or EUR spend changed through aggregation |
| `country_unmapped` | warn | Domain not in the country seed (published as `UNMAPPED`) |
| `extraction_tie` | warn | Two different costs with the same extraction timestamp |
| `extracted_before_spend_date` | warn | Extraction timestamp earlier than the spend date |
| `window_empty` | warn | No spend at all in the window (late or missing file) |

```sql
-- Why was a run quarantined?
SELECT * FROM meta_audit_check_results WHERE run_id = '<run_id>' AND passed = 0;
```

---

## Data issues found

Profiling of the three files (January 2025: 3,858 cost rows, 2,896 rates, 8 accounts):

| Finding | Handling |
|---|---|
| 1,500 of 2,358 campaign-days were extracted twice; 1,400 with different costs | Latest `LAST_EXTRACTED_AT` wins ([D-001](docs/DECISIONS.md#d-001-latest-extraction-wins-ties-go-to-the-highest-cost)) |
| 108 campaign-days have two different costs with the **same** extraction timestamp | Deterministic tie-break: highest cost; `extraction_tie` warning |
| 5 exact duplicate rows | Removed by the same deduplication |
| No country column | Mapped from account `DOMAIN` with a versioned seed ([D-002](docs/DECISIONS.md#d-002-country-comes-from-the-account-domain-via-a-versioned-seed)) |
| FX rates are *currency per 1 EUR*, in daily intervals starting 00:00:01 CET, with offsets switching at DST; no EUR row | Bounds converted to UTC, half-open lookup at 12:00 UTC, EUR = 1 ([D-003](docs/DECISIONS.md#d-003-eur--local--rate-using-the-rate-interval-that-contains-1200-utc-of-the-spend-date)) |
| Costs arrive up to 10 days late (most after 2 days) | 10-day lookback window, overwritten each run ([D-005](docs/DECISIONS.md#d-005-each-run-recomputes-a-10-day-lookback-window-and-overwrites-it)) |
| 334 rows extracted 1–3 days *before* their spend date (never the latest version) | `extracted_before_spend_date` warning ([D-006](docs/DECISIONS.md#d-006-extraction-before-the-spend-date-is-a-warning)) |
| Only 3 of 8 accounts have spend (EUR and BRL) | Unused accounts stay in silver; nothing is dropped |

---

## Environments: dev, test, prod

The same code runs in every environment; only configuration (`FLIX_ENV`) changes the target. Locally each environment is its own SQLite file, standing in for a separate warehouse or project.

| Environment | Database | Who writes | Data | Purpose |
|---|---|---|---|---|
| **dev** | `warehouse/dev.db` | Developers via the CLI (`FLIX_ENV=dev`, default) | Copy of the landing files | Iterate on SQL and logic, break things freely |
| **test** | `test.db` in a temporary folder per test | `pytest`, CI | Small inline fixtures plus the real sample files | Prove each business rule and idempotency on every commit |
| **prod** | `warehouse/prod.db` | Airflow only (`FLIX_ENV=prod` in `docker-compose.yaml`) | Daily landing files | What stakeholders query |

How it maps to a real setup:

```mermaid
flowchart LR
    dev[feature branch<br/>dev warehouse / schema] -->|pull request| ci[CI: lint, unit tests,<br/>pipeline on test data]
    ci -->|merge to main| stg[test / staging env<br/>Airflow + prod-like data sample]
    stg -->|release tag, manual approval| prod[prod env<br/>Airflow + prod warehouse]
```

- **Isolation.** One warehouse project or database per environment, with credentials scoped per environment. Prod credentials exist only in the prod Airflow (secrets manager, not in git).
- **Promotion, not copying.** The DAG, SQL and seeds are versioned together and promoted as one artefact (container image tag) from test to prod. Nobody edits prod by hand.
- **Representative test data.** Test gets an anonymised or sampled extract of prod, so checks like `fx_rate_missing` run against realistic data before release.
- **Same checks, different severity.** In dev, quarantines are informational; in prod they alert.

---

## Scaling to production

The design keeps the parts that scale (layers, idempotent windows, Write-Audit-Publish, contracts, run metadata) and swaps the components that don't.

| Concern | Today (case study) | Production path |
|---|---|---|
| Ingestion | CSV files in `landing-data/` | Google Ads API extract per account into object storage (GCS/S3), partitioned by load date. Dynamic task mapping per account; a pool limits API concurrency. |
| Storage | SQLite file per environment | BigQuery / Snowflake: one project per environment, bronze as external or partitioned tables |
| Transformations | Silver as views, SQL files run by Python | dbt models: incremental silver tables partitioned by `spend_date`, `merge` on the natural key; the existing SQL ports almost unchanged |
| Data quality | 9 custom SQL checks, block/warn | dbt tests or Great Expectations / Soda, the same block/warn split, results in a metrics table |
| Orchestration | Airflow LocalExecutor in Docker | Managed Airflow (Cloud Composer / MWAA / Astronomer) with the Kubernetes or Celery executor |
| Late data | 10-day lookback per run | Same window, plus an event-driven trigger (Airflow Assets) when a new extract lands |
| Monitoring | Run table, failure callback | SLA / deadline alerts, freshness and volume anomaly checks, OpenLineage lineage, a dashboard on `meta_pipeline_runs` |
| Reference data | `seeds/domain_country.csv` | Same seed in git with an owner, or a governed master-data table |
| Throughput | ~4k rows/run, seconds | Partition pruning by window keeps every run proportional to *days x accounts*, not to history |

Moving from SQLite to a warehouse is mostly configuration. The pipeline interface (load → stage → audit → publish | quarantine → record) and the DAG stay the same.

---

## Configuration

All settings are environment variables with defaults for a local checkout ([`settings.py`](src/flix_spend/settings.py)):

| Variable | Default | Meaning |
|---|---|---|
| `FLIX_ENV` | `dev` | `dev`, `test` or `prod`; selects `warehouse/<env>.db` |
| `FLIX_LANDING_DIR` | `landing-data/` | Folder with the three source CSVs |
| `FLIX_WAREHOUSE_DIR` | `warehouse/` | Folder for the SQLite databases |
| `FLIX_SQL_DIR` | `sql/` | SQL files |
| `FLIX_SEEDS_DIR` | `seeds/` | Seed CSVs |
| `FLIX_LOOKBACK_DAYS` | `10` | Days reprocessed before the run date (CLI `--date`) |

Airflow-specific settings (executor, credentials, ports) are in [`docker-compose.yaml`](docker-compose.yaml). An annotated [`config/airflow.cfg.example`](config/airflow.cfg.example) shows every Airflow option.

---

## Project structure

```text
.
├── dags/marketing_spend_daily.py   # Airflow DAG: wiring only
├── src/flix_spend/                 # Pipeline library (stdlib only)
│   ├── pipeline.py                 #   steps: load_bronze, build_gold_staging, audit, publish, quarantine, record_run
│   ├── contracts.py                #   source file contracts (columns, formats)
│   ├── bronze.py                   #   idempotent file loading, seeds
│   ├── audit.py                    #   check registry, block/warn
│   ├── db.py · settings.py · window.py · errors.py · cli.py
├── sql/
│   ├── bronze/  silver/  gold/     # one statement per file, by layer
│   ├── audit/                      # one file per data-quality check
│   └── meta/  seeds/
├── seeds/domain_country.csv        # business mapping: domain -> country
├── tests/                          # pytest: rules, contracts, real-data integration
├── landing-data/                   # case-study input files
├── warehouse/                      # dev.db / test.db / prod.db (git-ignored)
├── docs/DECISIONS.md               # every business and technical rule, with evidence
├── docker-compose.yaml             # Airflow 3 (LocalExecutor + Postgres)
├── Makefile · pyproject.toml · .sqlfluff · .pre-commit-config.yaml
└── .github/workflows/ci.yml        # lint + tests on every push / PR
```

---

## Testing and code quality

```bash
make check     # ruff + sqlfluff + pytest
```

- **24 tests** ([`tests/`](tests/)) run against a throwaway `test.db`:
  - latest-extraction dedup and the tie-break
  - EUR passthrough and FX lookup, including both sides of a DST switch
  - quarantine on a missing rate or unknown account, with gold left untouched
  - unmapped countries
  - grain aggregation
  - restated costs overwriting only their window
  - idempotent reruns
  - an empty window
  - contract violations
  - the full January dataset, checking the expected total, run twice for idempotency
- **ruff**, configured in [`pyproject.toml`](pyproject.toml):
  - Airflow rules (`AIR`, including Airflow 3 migration checks)
  - timezone-aware datetimes, SQL-injection checks and no `print`
  - banned wall-clock APIs; for DAG files only, a ban on heavy top-level imports ([`dags/ruff.toml`](dags/ruff.toml))
- **sqlfluff** (SQLite dialect) keeps the SQL consistent.
- **CI**: GitHub Actions runs lint and tests on every push and pull request. pre-commit runs the same hooks locally (`uv run pre-commit install`).

---

## Assumptions and decisions

Each rule is recorded with the data that motivated it, the alternatives and the test that covers it, in **[docs/DECISIONS.md](docs/DECISIONS.md)**:

- D-001 latest extraction wins; ties go to the highest cost (to confirm with the source owner)
- D-002 country from the account domain via a versioned seed; `us_es`/`gh` → US, `com`/`app` → GLOBAL
- D-003 `EUR = local / rate`, rate interval containing 12:00 UTC of the spend date
- D-004 LEFT JOINs plus blocking checks, never silent INNER JOIN drops
- D-005 10-day lookback, window overwritten each run
- D-006 extraction before the spend date is a warning, not a failure
- D-007 money kept as integer micros until gold
- D-008 medallion layers in one SQLite file per environment
- D-009 standard library only

---

## Use of AI tools

The project was built with **Claude Code** (Anthropic) as a pair programmer:

- **Design:** discussing layer boundaries, the Write-Audit-Publish flow and the environment strategy.
- **Profiling:** drafting the scripts that found the duplicate extractions, timestamp ties, FX DST offsets and extraction lag listed above.
- **Code:** drafting SQL, Python, tests, the DAG and the Docker/ruff/sqlfluff setup.
- **Verification:** cross-checking gold totals against an independent `Decimal` recomputation, and executing the DAG inside the Airflow container.

Every rule was decided and checked against the data by the author. Every file was reviewed, and the reasoning is in [docs/DECISIONS.md](docs/DECISIONS.md).

---

## Trade-offs and next steps

Deliberately left out to stay within the time box:

- **Incremental silver.** Silver is views over all of bronze; at warehouse scale it becomes incremental tables partitioned by date.
- **Point-in-time replay.** Each run sees all extractions loaded so far. Filtering bronze by load time ("as of the run date") would allow exact historical replays.
- **Real alerting and SLAs.** The failure callback only logs. Next: Slack or PagerDuty, a delivery deadline (e.g. gold complete by 06:00), freshness and volume anomaly checks.
- **Spend per currency in gold.** Local amount and FX rate are kept per campaign in silver for audit; gold exposes EUR only, as requested.
- **Open questions for the business:** the tie-break rule (D-001), the country of `com`/`app` accounts (D-002), and the timezone of `SEGMENTS_DATE` and `LAST_EXTRACTED_AT`.

**Time spent:** Around 3 hours  
**Use of AI:** A lot :D  
**Use of AI in summary:** Basic Claude code with some setup plus
