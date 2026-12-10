from datetime import date

import pytest

from conftest import ACCOUNT_BRL, ACCOUNT_EUR, ACCOUNTS, JANUARY, cost, daily_rates, rate
from flix_spend import pipeline
from flix_spend.errors import DataQualityError
from flix_spend.window import Window

JAN_10 = Window(date(2025, 1, 10), date(2025, 1, 10))
GOLD = (
    "SELECT spend_date, country, brand, channel, spend_eur_micros, campaign_count FROM gold_daily_spend ORDER BY 1, 2"
)


def test_latest_extraction_wins(settings, write_landing, query):
    write_landing(
        [
            cost("2025-01-10", ACCOUNT_EUR, "c1", 100, "2025-01-11 02:00:00.000"),
            cost("2025-01-10", ACCOUNT_EUR, "c1", 300, "2025-01-12 02:00:00.000"),
        ]
    )

    pipeline.run(settings, "r1", JAN_10)

    assert query(GOLD) == [("2025-01-10", "DE", "FlixTrain", "mixed", 300, 1)]


def test_extraction_tie_takes_highest_cost_and_warns(settings, write_landing, query):
    write_landing(
        [
            cost("2025-01-10", ACCOUNT_EUR, "c1", 100, "2025-01-12 02:00:00.000"),
            cost("2025-01-10", ACCOUNT_EUR, "c1", 250, "2025-01-12 02:00:00.000"),
        ]
    )

    result = pipeline.run(settings, "r1", JAN_10)

    assert query("SELECT spend_eur_micros FROM gold_daily_spend") == [(250,)]
    assert result.warnings == "extraction_tie"


def test_eur_account_is_not_converted(settings, write_landing, query):
    write_landing([cost("2025-01-10", ACCOUNT_EUR, "c1", 1_234_567)])

    pipeline.run(settings, "r1", JAN_10)

    assert query("SELECT spend_eur_micros, spend_eur FROM gold_daily_spend") == [(1_234_567, 1.23)]


def test_foreign_currency_divides_by_rate_valid_on_spend_date(settings, write_landing, query):
    rates = [
        rate("BRL", "2025-01-09 00:00:01.000 +0100", "2025-01-10 00:00:01.000 +0100", "5.00"),
        rate("BRL", "2025-01-10 00:00:01.000 +0100", "2025-01-11 00:00:01.000 +0100", "8.00"),
        rate("BRL", "2025-01-11 00:00:01.000 +0100", "2025-01-12 00:00:01.000 +0100", "10.00"),
    ]
    write_landing([cost("2025-01-10", ACCOUNT_BRL, "c1", 80_000_000)], rates=rates)

    pipeline.run(settings, "r1", JAN_10)

    assert query(GOLD) == [("2025-01-10", "BR", "FlixBus", "nonbrand", 10_000_000, 1)]


@pytest.mark.parametrize(
    ("spend_date", "expected_micros"),
    [("2025-03-29", 4_000_000), ("2025-03-30", 5_000_000), ("2025-03-31", 8_000_000)],
)
def test_fx_interval_lookup_across_dst_switch(settings, write_landing, query, spend_date, expected_micros):
    rates = [
        rate("BRL", "2025-03-29 00:00:01.000 +0100", "2025-03-30 00:00:01.000 +0100", "10.00"),
        rate("BRL", "2025-03-30 00:00:01.000 +0100", "2025-03-31 00:00:01.000 +0200", "8.00"),
        rate("BRL", "2025-03-31 00:00:01.000 +0200", "2025-04-01 00:00:01.000 +0200", "5.00"),
    ]
    write_landing([cost(spend_date, ACCOUNT_BRL, "c1", 40_000_000)], rates=rates)
    day = date.fromisoformat(spend_date)

    pipeline.run(settings, "r1", Window(day, day))

    assert query("SELECT spend_eur_micros FROM gold_daily_spend") == [(expected_micros,)]


def test_missing_fx_rate_quarantines_and_keeps_previous_gold(settings, write_landing, query):
    write_landing([cost("2025-01-10", ACCOUNT_EUR, "c1", 100)])
    pipeline.run(settings, "r1", JAN_10)
    write_landing([cost("2025-01-10", ACCOUNT_BRL, "c2", 500)], rates=daily_rates("BRL", JANUARY[:5], "6.0"))

    with pytest.raises(DataQualityError, match="fx_rate_missing"):
        pipeline.run(settings, "r2", JAN_10)

    assert query("SELECT spend_eur_micros, run_id FROM gold_daily_spend") == [(100, "r1")]
    assert query("SELECT country, failed_checks FROM gold_daily_spend_quarantine ORDER BY 1") == [
        ("BR", "fx_rate_missing"),
        ("DE", "fx_rate_missing"),
    ]
    assert query("SELECT status FROM meta_pipeline_runs WHERE run_id = 'r2'") == [("quarantined",)]


def test_unknown_account_blocks_publish(settings, write_landing, query):
    write_landing([cost("2025-01-10", "acc_missing", "c1", 100)])

    with pytest.raises(DataQualityError, match="account_unknown"):
        pipeline.run(settings, "r1", JAN_10)

    assert query("SELECT COUNT(*) FROM gold_daily_spend") == [(0,)]


def test_unmapped_domain_is_published_as_unmapped_with_warning(settings, write_landing, query):
    accounts = [ACCOUNTS[0] | {"DOMAIN": "xx"}]
    write_landing([cost("2025-01-10", ACCOUNT_EUR, "c1", 100)], accounts=accounts)

    result = pipeline.run(settings, "r1", JAN_10)

    assert query("SELECT country FROM gold_daily_spend") == [("UNMAPPED",)]
    assert "country_unmapped" in result.warnings


def test_rerun_with_same_inputs_is_idempotent(settings, write_landing, query):
    write_landing([cost("2025-01-10", ACCOUNT_EUR, "c1", 100), cost("2025-01-10", ACCOUNT_BRL, "c2", 625)])

    pipeline.run(settings, "r1", JAN_10)
    first = query(GOLD)
    pipeline.run(settings, "r1", JAN_10)
    pipeline.run(settings, "r2", JAN_10)

    assert query(GOLD) == first
    assert query("SELECT COUNT(*) FROM bronze_costs") == [(2,)]


def test_restated_cost_overwrites_window_and_keeps_older_partitions(settings, write_landing, query):
    write_landing([cost("2025-01-05", ACCOUNT_EUR, "c1", 50), cost("2025-01-10", ACCOUNT_EUR, "c1", 100)])
    pipeline.run(settings, "r1", Window(date(2025, 1, 5), date(2025, 1, 10)))
    write_landing([cost("2025-01-10", ACCOUNT_EUR, "c1", 175, "2025-01-25 02:00:00.000")])

    pipeline.run(settings, "r2", JAN_10)

    assert query("SELECT spend_date, spend_eur_micros, run_id FROM gold_daily_spend ORDER BY 1") == [
        ("2025-01-05", 50, "r1"),
        ("2025-01-10", 175, "r2"),
    ]


def test_aggregates_campaigns_to_country_brand_channel_grain(settings, write_landing, query):
    write_landing([cost("2025-01-10", ACCOUNT_EUR, f"c{n}", 100) for n in range(3)])

    pipeline.run(settings, "r1", JAN_10)

    assert query(GOLD) == [("2025-01-10", "DE", "FlixTrain", "mixed", 300, 3)]


def test_empty_window_records_empty_run(settings, write_landing, query):
    write_landing([cost("2025-01-20", ACCOUNT_EUR, "c1", 100)])

    result = pipeline.run(settings, "r1", JAN_10)

    assert result.status == "empty"
    assert result.warnings == "window_empty"
