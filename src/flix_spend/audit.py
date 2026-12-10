"""Audit step of Write-Audit-Publish: data checks on a run's window before anything reaches gold."""

import sqlite3
from dataclasses import dataclass
from enum import StrEnum

from flix_spend.db import Params, SqlLibrary, transaction


class Severity(StrEnum):
    """`block` stops publishing; `warn` publishes and reports."""

    BLOCK = "block"
    WARN = "warn"


@dataclass(frozen=True, slots=True)
class Check:
    """A check is a SQL file under sql/audit/ that returns the number of failing rows."""

    name: str
    severity: Severity


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Outcome of one check for one run."""

    name: str
    severity: Severity
    failing_rows: int

    @property
    def passed(self) -> bool:
        """A check passes when no rows fail."""
        return self.failing_rows == 0


@dataclass(frozen=True, slots=True)
class AuditReport:
    """All check results of a run."""

    results: tuple[CheckResult, ...]

    @property
    def passed(self) -> bool:
        """True when every blocking check passed."""
        return not self.failed_blocking

    @property
    def failed_blocking(self) -> list[str]:
        """Names of failed blocking checks."""
        return [result.name for result in self.results if not result.passed and result.severity is Severity.BLOCK]

    @property
    def warnings(self) -> list[str]:
        """Names of failed warning checks."""
        return [result.name for result in self.results if not result.passed and result.severity is Severity.WARN]


CHECKS = (
    Check("fx_rate_missing", Severity.BLOCK),
    Check("account_unknown", Severity.BLOCK),
    Check("campaign_grain_unique", Severity.BLOCK),
    Check("negative_spend", Severity.BLOCK),
    Check("spend_reconciles", Severity.BLOCK),
    Check("country_unmapped", Severity.WARN),
    Check("extraction_tie", Severity.WARN),
    Check("extracted_before_spend_date", Severity.WARN),
    Check("window_empty", Severity.WARN),
)


def run_checks(connection: sqlite3.Connection, sql: SqlLibrary, params: Params) -> AuditReport:
    """Run every check against the window and the run's staged gold rows."""
    return AuditReport(
        tuple(
            CheckResult(check.name, check.severity, int(sql.scalar(connection, f"audit/{check.name}", params) or 0))
            for check in CHECKS
        )
    )


def save_report(connection: sqlite3.Connection, sql: SqlLibrary, run_id: str, report: AuditReport) -> None:
    """Persist check results, replacing those of an earlier attempt of the same run."""
    with transaction(connection):
        sql.execute(connection, "meta/delete_check_results", {"run_id": run_id})
        sql.execute_many(
            connection,
            "meta/insert_check_result",
            [
                {
                    "run_id": run_id,
                    "check_name": result.name,
                    "severity": result.severity.value,
                    "failing_rows": result.failing_rows,
                    "passed": int(result.passed),
                }
                for result in report.results
            ],
        )
