"""Data contracts for the landing CSV files: required columns and value formats, checked before bronze."""

import csv
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

from flix_spend.errors import DataContractError

MAX_REPORTED_ERRORS = 20

type Validator = Callable[[str], bool]
type Row = dict[str, str]

_INTEGER = re.compile(r"-?\d+")
_DECIMAL = re.compile(r"\d+(\.\d+)?")
_EXTRACTED_AT = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?")
_FX_TIMESTAMP = re.compile(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}) [+-]\d{4}")
_CURRENCY = re.compile(r"[A-Z]{3}")


def _is_date(value: str) -> bool:
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def _is_timestamp(value: str) -> bool:
    try:
        datetime.fromisoformat(value)
    except ValueError:
        return False
    return True


def _non_empty(value: str) -> bool:
    return value.strip() != ""


def _integer(value: str) -> bool:
    return _INTEGER.fullmatch(value) is not None


def _positive_decimal(value: str) -> bool:
    return _DECIMAL.fullmatch(value) is not None and float(value) > 0


def _extracted_at(value: str) -> bool:
    return _EXTRACTED_AT.fullmatch(value) is not None and _is_timestamp(value)


def _fx_timestamp(value: str) -> bool:
    match = _FX_TIMESTAMP.fullmatch(value)
    return match is not None and _is_timestamp(match.group(1))


def _currency(value: str) -> bool:
    return _CURRENCY.fullmatch(value) is not None


@dataclass(frozen=True, slots=True)
class SourceContract:
    """One landing file: its name, the bronze table it feeds and the rules every row must meet."""

    source: str
    file_name: str
    insert_sql: str
    columns: tuple[str, ...]
    validators: Mapping[str, Validator]
    optional_columns: tuple[str, ...] = ()

    def read(self, path: Path) -> list[Row]:
        """Read and validate the file; raise DataContractError listing the first violations."""
        if not path.is_file():
            raise DataContractError(f"{self.source}: source file not found: {path}")
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            header = [name.strip().upper() for name in reader.fieldnames or []]
            missing = [column for column in self.columns if column not in header]
            if missing:
                raise DataContractError(f"{self.source}: {path.name} is missing columns {missing}")
            absent_optional = dict.fromkeys(set(self.optional_columns) - set(header), "")
            rows = [absent_optional | {key.strip().upper(): value for key, value in row.items()} for row in reader]
        errors = list(self._violations(rows))
        if errors:
            shown = "; ".join(errors[:MAX_REPORTED_ERRORS])
            raise DataContractError(f"{self.source}: {len(errors)} invalid values in {path.name}: {shown}")
        return rows

    def _violations(self, rows: list[Row]) -> list[str]:
        return [
            f"line {line} {column}={row.get(column)!r}"
            for line, row in enumerate(rows, start=2)
            for column, is_valid in self.validators.items()
            if row.get(column) is None or not is_valid(row[column])
        ]


COSTS = SourceContract(
    source="costs",
    file_name="de_case_study_anon_raw_costs.csv",
    insert_sql="bronze/insert_costs",
    columns=(
        "SEGMENTS_DATE",
        "CUSTOMER_ID",
        "CUSTOMER_DESCRIPTIVE_NAME",
        "CAMPAIGN_ID",
        "CAMPAIGN_NAME",
        "LAST_EXTRACTED_AT",
        "METRICS_COST_MICROS",
    ),
    validators={
        "SEGMENTS_DATE": _is_date,
        "CUSTOMER_ID": _non_empty,
        "CAMPAIGN_ID": _non_empty,
        "LAST_EXTRACTED_AT": _extracted_at,
        "METRICS_COST_MICROS": _integer,
    },
)

EXCHANGE_RATES = SourceContract(
    source="exchange_rates",
    file_name="de_case_study_exchange_rates.csv",
    insert_sql="bronze/insert_exchange_rates",
    columns=("CURRENCY", "BASE", "VALID_FROM", "VALID_TO", "RATE"),
    validators={
        "CURRENCY": _currency,
        "BASE": _currency,
        "VALID_FROM": _fx_timestamp,
        "VALID_TO": _fx_timestamp,
        "RATE": _positive_decimal,
    },
)

ACCOUNT_INFO = SourceContract(
    source="account_info",
    file_name="de_case_study_anon_account_info.csv",
    insert_sql="bronze/insert_account_info",
    columns=("ACCOUNT_ID", "CURRENCY", "CHANNEL_TYPE", "AD_PLATFORM", "BRAND", "CAMPAIGN_OBJECTIVE", "DOMAIN"),
    validators={
        "ACCOUNT_ID": _non_empty,
        "CURRENCY": _currency,
        "BRAND": _non_empty,
        "CHANNEL_TYPE": _non_empty,
        "DOMAIN": _non_empty,
    },
    optional_columns=("LANGUAGE",),
)

SOURCES = (COSTS, EXCHANGE_RATES, ACCOUNT_INFO)
