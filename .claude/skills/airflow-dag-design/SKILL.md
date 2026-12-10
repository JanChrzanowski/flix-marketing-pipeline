---
name: airflow-dag-design
description: Use when writing or changing Airflow DAGs, tasks, scheduling, retries, backfills or the docker-compose Airflow setup in this repo.
---

# Airflow DAG design

Target: Airflow 3 (`airflow.sdk`), TaskFlow API, LocalExecutor + Postgres in docker-compose.

## Architecture

- **Thin DAG, fat library.** `dags/*.py` only wires tasks; every task calls a function from `flix_spend`. The same functions run from the CLI, so the pipeline works without Airflow.
- **One task = one atomic, retryable step** with a clear input and output partition: `extract_*` -> `load_raw` -> `transform` -> `audit` -> `branch` -> `publish` | `quarantine` -> `record_run_metadata`.
- **Write-Audit-Publish.** Transform into staging tables, audit them, publish to marts only on pass. Consumers never see unaudited data.

## Rules

1. No top-level code: no I/O, DB calls, `datetime.now()` or heavy imports at module level. The scheduler parses DAG files constantly.
2. Dates come from the context: `data_interval_start` / `data_interval_end` (or `logical_date`). Lookback = `data_interval_start - lookback_days`.
3. Idempotent tasks: rerunning a run produces the same tables. Use delete-insert / partition overwrite, never blind append.
4. `catchup=True` with a fixed `start_date`, `max_active_runs=1` when runs overwrite overlapping windows.
5. Retries for transient failures only: `retries=3`, `retry_exponential_backoff=True`, `execution_timeout` on every task. Raise `AirflowFailException` for data-contract / audit failures so they are not retried.
6. XCom carries metadata only (paths, row counts, check summaries), never datasets.
7. Fan-out with dynamic task mapping (`.expand(account_id=...)`), not Python loops that create tasks.
8. Protect external systems with pools (`google_ads_api`) and `max_active_tis_per_dag`.
9. Branching: `@task.branch` returns the next task id; the final metadata task uses `trigger_rule="all_done"`.
10. Alerts via `on_failure_callback`; SLA expressed as a deadline check task or callback.
11. Connections/secrets via Airflow connections or env vars, never in code.

## Skeleton

```python
from datetime import datetime, timedelta

from airflow.sdk import dag, task

from flix_spend import pipeline

DEFAULT_ARGS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
}


@dag(
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"lookback_days": 10},
    tags=["marketing", "spend"],
)
def marketing_spend_daily():
    @task
    def extract(data_interval_start=None, params=None) -> dict:
        return pipeline.extract(data_interval_start.date(), params["lookback_days"])

    @task
    def transform(manifest: dict) -> dict:
        return pipeline.transform(manifest)

    @task.branch
    def audit(manifest: dict) -> str:
        return "publish" if pipeline.audit(manifest).passed else "quarantine"

    @task
    def publish(manifest: dict) -> None:
        pipeline.publish(manifest)

    @task
    def quarantine(manifest: dict) -> None:
        pipeline.quarantine(manifest)

    manifest = transform(extract())
    audit(manifest) >> [publish(manifest), quarantine(manifest)]


marketing_spend_daily()
```

## Tests

- DAG import test: `DagBag(include_examples=False).import_errors == {}`.
- Structure test: expected task ids and dependencies.
- Business logic tested without Airflow (unit tests on `flix_spend`).

## Anti-patterns to reject

`datetime.now()` in tasks, `PythonOperator` wrapping 200 lines of logic, passing DataFrames through XCom, retries on data errors, one giant task, DAG-level `for` loops over accounts, credentials in code, `catchup=False` used to hide non-idempotent tasks.
