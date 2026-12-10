"""Pipeline steps shared by the CLI and the Airflow DAG.

Each step opens its own connection, takes plain values and returns a small JSON-serialisable summary,
so it can run as an independent, retryable Airflow task.
"""

import logging
from dataclasses import dataclass
from typing import TypedDict

from flix_spend import audit as audit_checks
from flix_spend import bronze
from flix_spend.db import SqlLibrary, connect, transaction
from flix_spend.errors import DataQualityError
from flix_spend.settings import Settings
from flix_spend.window import Window

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RunResult:
    """Final state of a run as recorded in meta_pipeline_runs."""

    run_id: str
    status: str
    rows_published: int
    rows_quarantined: int
    spend_eur_micros: int
    failed_checks: str
    warnings: str


class AuditSummary(TypedDict):
    """Audit outcome passed between tasks (fits in an XCom)."""

    passed: bool
    failed_checks: list[str]
    warnings: list[str]


def load_bronze(settings: Settings, run_id: str) -> dict[str, int]:
    """Create or upgrade the schema, refresh seeds and land new source files in bronze."""
    sql = SqlLibrary(settings.sql_dir)
    with connect(settings.database_path) as connection:
        sql.migrate(connection)
        seeds = bronze.load_seeds(connection, sql, settings.seeds_dir)
        loaded = bronze.load_sources(connection, sql, settings.landing_dir, run_id)
    logger.info("Bronze loaded", extra={"run_id": run_id, "rows": loaded, "seed_rows": seeds})
    return loaded


def build_gold_staging(settings: Settings, run_id: str, window: Window) -> dict[str, int]:
    """Write step: aggregate silver spend of the window into gold staging for this run."""
    sql = SqlLibrary(settings.sql_dir)
    params = {"run_id": run_id} | window.params()
    with connect(settings.database_path) as connection, transaction(connection):
        sql.execute(connection, "gold/staging_delete_run", params)
        sql.execute(connection, "gold/staging_insert", params)
        summary = dict(sql.execute(connection, "gold/staging_summary", params).fetchone())
    logger.info("Gold staging written for %s: %s", window, summary, extra={"run_id": run_id})
    return summary


def audit(settings: Settings, run_id: str, window: Window) -> AuditSummary:
    """Audit step: run all checks, store the results and report whether the run may publish."""
    sql = SqlLibrary(settings.sql_dir)
    with connect(settings.database_path) as connection:
        report = audit_checks.run_checks(connection, sql, {"run_id": run_id} | window.params())
        audit_checks.save_report(connection, sql, run_id, report)
    for name in report.warnings:
        logger.warning("Audit warning %s for %s", name, window, extra={"run_id": run_id})
    if not report.passed:
        logger.error("Blocking checks failed for %s: %s", window, report.failed_blocking, extra={"run_id": run_id})
    return {"passed": report.passed, "failed_checks": report.failed_blocking, "warnings": report.warnings}


def publish(settings: Settings, run_id: str, window: Window) -> int:
    """Publish step: atomically replace the window's gold partitions with the audited rows."""
    sql = SqlLibrary(settings.sql_dir)
    params = {"run_id": run_id} | window.params()
    with connect(settings.database_path) as connection, transaction(connection):
        sql.execute(connection, "gold/publish_delete_window", params)
        rows = sql.execute(connection, "gold/publish_insert", params).rowcount
        sql.execute(connection, "gold/staging_delete_run", params)
    logger.info("Published %d gold rows for %s", rows, window, extra={"run_id": run_id})
    return rows


def quarantine(settings: Settings, run_id: str) -> int:
    """Move the run's staged rows to quarantine with its failed checks; gold keeps its last good version."""
    sql = SqlLibrary(settings.sql_dir)
    with connect(settings.database_path) as connection, transaction(connection):
        failed_checks = str(sql.scalar(connection, "meta/failed_blocking_checks", {"run_id": run_id}))
        params = {"run_id": run_id, "failed_checks": failed_checks}
        sql.execute(connection, "gold/quarantine_delete_run", params)
        rows = sql.execute(connection, "gold/quarantine_insert", params).rowcount
        sql.execute(connection, "gold/staging_delete_run", params)
    logger.error("Quarantined %d rows, failed checks: %s", rows, failed_checks, extra={"run_id": run_id})
    return rows


def record_run(settings: Settings, run_id: str, window: Window) -> RunResult:
    """Store one metadata row per run; the status is derived from where the run's rows ended up."""
    sql = SqlLibrary(settings.sql_dir)
    with connect(settings.database_path) as connection:
        summary = dict(sql.execute(connection, "meta/run_summary", {"run_id": run_id}).fetchone())
        status = _status(summary)
        sql.execute(
            connection,
            "meta/upsert_run",
            {"run_id": run_id, "env": settings.env, "status": status} | window.params() | summary,
        )
    result = RunResult(run_id=run_id, status=status, **summary)
    logger.info("Run recorded: %s", result)
    return result


def run(settings: Settings, run_id: str, window: Window) -> RunResult:
    """Run every step in order; raise DataQualityError after quarantining a window that failed its audit."""
    load_bronze(settings, run_id)
    build_gold_staging(settings, run_id, window)
    report = audit(settings, run_id, window)
    if report["passed"]:
        publish(settings, run_id, window)
        return record_run(settings, run_id, window)
    quarantine(settings, run_id)
    record_run(settings, run_id, window)
    raise DataQualityError(f"Run {run_id} quarantined; failed checks: {', '.join(report['failed_checks'])}")


def _status(summary: dict[str, int | str]) -> str:
    if summary["rows_published"]:
        return "published"
    if summary["rows_quarantined"]:
        return "quarantined"
    if summary["failed_checks"]:
        return "failed"
    return "empty"
