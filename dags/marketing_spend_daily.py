"""Daily EUR marketing spend by country, brand and channel.

bronze (land files) -> gold staging (aggregate silver) -> audit -> publish | quarantine -> record run.
Each run recomputes the `lookback_days` before its date, because Google Ads restates costs for ~10 days.
All logic lives in the `flix_spend` package; this file only wires the steps.
"""

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.exceptions import AirflowFailException
from airflow.sdk import Param, dag, task

from flix_spend import pipeline
from flix_spend.errors import ConfigError, DataContractError, DataQualityError
from flix_spend.settings import DEFAULT_LOOKBACK_DAYS, Settings
from flix_spend.window import Window

logger = logging.getLogger(__name__)


def _alert_on_failure(context: dict[str, Any]) -> None:
    """Failure hook; in production this would page or post to the marketing-data channel."""
    task_instance = context["task_instance"]
    logger.error("ALERT: %s.%s failed for run %s", task_instance.dag_id, task_instance.task_id, context["run_id"])


DEFAULT_ARGS = {
    "owner": "proton",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _alert_on_failure,
}


@contextmanager
def _fail_without_retry() -> Iterator[None]:
    """Bad data or config will not fix itself on retry: fail the task immediately."""
    try:
        yield
    except (ConfigError, DataContractError, DataQualityError) as error:
        raise AirflowFailException(str(error)) from error


def _window(context: dict[str, Any]) -> Window:
    run_date = context["data_interval_start"].date()
    return Window.for_run_date(run_date, int(context["params"]["lookback_days"]))


@dag(
    schedule="@daily",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    end_date=datetime(2025, 2, 10, tzinfo=UTC),
    catchup=True,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"lookback_days": Param(DEFAULT_LOOKBACK_DAYS, type="integer", minimum=0)},
    tags=["marketing", "spend", "gold"],
    doc_md=__doc__,
)
def marketing_spend_daily() -> None:
    """DAG factory."""

    @task(multiple_outputs=False)
    def load_bronze(**context: Any) -> dict[str, int]:
        with _fail_without_retry():
            return pipeline.load_bronze(Settings.from_env(), context["run_id"])

    @task(multiple_outputs=False)
    def build_gold_staging(**context: Any) -> dict[str, int]:
        with _fail_without_retry():
            return pipeline.build_gold_staging(Settings.from_env(), context["run_id"], _window(context))

    @task.branch
    def audit(**context: Any) -> str:
        with _fail_without_retry():
            report = pipeline.audit(Settings.from_env(), context["run_id"], _window(context))
        return "publish" if report["passed"] else "quarantine"

    @task
    def publish(**context: Any) -> int:
        return pipeline.publish(Settings.from_env(), context["run_id"], _window(context))

    @task
    def quarantine(**context: Any) -> None:
        pipeline.quarantine(Settings.from_env(), context["run_id"])
        raise AirflowFailException(f"Window {_window(context)} quarantined; see meta_audit_check_results")

    @task(trigger_rule="all_done")
    def record_run(**context: Any) -> str:
        return pipeline.record_run(Settings.from_env(), context["run_id"], _window(context)).status

    branch = audit()
    load_bronze() >> build_gold_staging() >> branch >> [publish(), quarantine()] >> record_run()


marketing_spend_daily()
