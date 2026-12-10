import csv
import sqlite3
from collections.abc import Callable
from contextlib import closing
from itertools import pairwise
from pathlib import Path

import pytest

from flix_spend.contracts import ACCOUNT_INFO, COSTS, EXCHANGE_RATES
from flix_spend.settings import Settings

ACCOUNT_EUR = "acc_de"
ACCOUNT_BRL = "acc_br"

ACCOUNTS = [
    {
        "ACCOUNT_ID": ACCOUNT_EUR,
        "CURRENCY": "EUR",
        "CHANNEL_TYPE": "mixed",
        "AD_PLATFORM": "Google",
        "BRAND": "FlixTrain",
        "CAMPAIGN_OBJECTIVE": "",
        "DOMAIN": "de",
        "LANGUAGE": "de",
    },
    {
        "ACCOUNT_ID": ACCOUNT_BRL,
        "CURRENCY": "BRL",
        "CHANNEL_TYPE": "nonbrand",
        "AD_PLATFORM": "Google",
        "BRAND": "FlixBus",
        "CAMPAIGN_OBJECTIVE": "",
        "DOMAIN": "br",
        "LANGUAGE": "pt",
    },
]


def cost(
    day: str, account: str, campaign: str, micros: int, extracted_at: str = "2025-01-20 02:00:00.000"
) -> dict[str, str]:
    return {
        "SEGMENTS_DATE": day,
        "CUSTOMER_ID": account,
        "CUSTOMER_DESCRIPTIVE_NAME": f"name_{account}",
        "CAMPAIGN_ID": campaign,
        "CAMPAIGN_NAME": f"name_{campaign}",
        "LAST_EXTRACTED_AT": extracted_at,
        "METRICS_COST_MICROS": str(micros),
    }


def rate(currency: str, valid_from: str, valid_to: str, value: str) -> dict[str, str]:
    return {"CURRENCY": currency, "BASE": "EUR", "VALID_FROM": valid_from, "VALID_TO": valid_to, "RATE": value}


def daily_rates(currency: str, days: list[str], value: str) -> list[dict[str, str]]:
    """Back-to-back daily intervals 00:00:01 CET -> next day 00:00:01 CET, as in the source file."""
    return [
        rate(currency, f"{start} 00:00:01.000 +0100", f"{end} 00:00:01.000 +0100", value)
        for start, end in pairwise(days)
    ]


JANUARY = [f"2025-01-{day:02d}" for day in range(1, 32)] + ["2025-02-01"]


def write_csv(path: Path, columns: tuple[str, ...], rows: list[dict[str, str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(columns), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


type WriteLanding = Callable[..., None]


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    landing = tmp_path / "landing"
    landing.mkdir()
    return Settings(env="test", landing_dir=landing, warehouse_dir=tmp_path / "warehouse")


@pytest.fixture
def write_landing(settings: Settings) -> WriteLanding:
    def write(
        costs: list[dict[str, str]],
        rates: list[dict[str, str]] | None = None,
        accounts: list[dict[str, str]] | None = None,
    ) -> None:
        write_csv(settings.landing_dir / COSTS.file_name, COSTS.columns, costs)
        write_csv(
            settings.landing_dir / EXCHANGE_RATES.file_name,
            EXCHANGE_RATES.columns,
            daily_rates("BRL", JANUARY, "6.25") if rates is None else rates,
        )
        write_csv(
            settings.landing_dir / ACCOUNT_INFO.file_name,
            (*ACCOUNT_INFO.columns, "LANGUAGE"),
            ACCOUNTS if accounts is None else accounts,
        )

    return write


def _query(settings: Settings, statement: str) -> list[tuple]:
    with closing(sqlite3.connect(settings.database_path)) as connection:
        return connection.execute(statement).fetchall()


@pytest.fixture
def query(settings: Settings) -> Callable[[str], list[tuple]]:
    return lambda statement: _query(settings, statement)


@pytest.fixture
def query_for() -> Callable[[Settings, str], list[tuple]]:
    return _query
