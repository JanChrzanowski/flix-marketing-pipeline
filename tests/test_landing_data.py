"""Integration test on the real case-study files in landing-data/."""

from datetime import date

from flix_spend import pipeline
from flix_spend.settings import Settings
from flix_spend.window import Window

JANUARY = Window(date(2025, 1, 1), date(2025, 1, 31))
EXPECTED_TOTAL_EUR_MICROS = 345_949_995_928


def test_january_publishes_one_row_per_day_and_group_and_is_idempotent(tmp_path, query_for):
    settings = Settings(env="test", warehouse_dir=tmp_path)

    first = pipeline.run(settings, "january", JANUARY)
    snapshot = query_for(settings, "SELECT * FROM gold_daily_spend ORDER BY 1, 2, 3, 4")
    second = pipeline.run(settings, "january", JANUARY)

    assert first.status == second.status == "published"
    assert first.rows_published == 31 * 3
    assert first.spend_eur_micros == EXPECTED_TOTAL_EUR_MICROS
    assert query_for(settings, "SELECT * FROM gold_daily_spend ORDER BY 1, 2, 3, 4") == snapshot
    assert query_for(settings, "SELECT DISTINCT country, brand, channel FROM gold_daily_spend ORDER BY 1") == [
        ("BR", "FlixBus", "nonbrand"),
        ("DE", "FlixTrain", "mixed"),
        ("HU", "FlixBus", "nonbrand"),
    ]
