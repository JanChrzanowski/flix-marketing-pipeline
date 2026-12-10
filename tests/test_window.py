from datetime import date

import pytest

from flix_spend.window import Window


def test_run_date_window_reaches_back_lookback_days():
    window = Window.for_run_date(date(2025, 1, 31), lookback_days=10)

    assert window == Window(date(2025, 1, 21), date(2025, 1, 31))


def test_start_after_end_is_rejected():
    with pytest.raises(ValueError, match="after end"):
        Window(date(2025, 1, 2), date(2025, 1, 1))
