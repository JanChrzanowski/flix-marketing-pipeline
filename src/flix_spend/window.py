"""The inclusive range of spend dates a run recomputes."""

from dataclasses import dataclass
from datetime import date, timedelta
from typing import Self


@dataclass(frozen=True, slots=True)
class Window:
    """Inclusive spend-date range; every run overwrites exactly these gold partitions."""

    start: date
    end: date

    def __post_init__(self) -> None:
        if self.start > self.end:
            raise ValueError(f"Window start {self.start} is after end {self.end}")

    @classmethod
    def for_run_date(cls, run_date: date, lookback_days: int) -> Self:
        """Window ending on the run date and reaching back far enough to pick up restated costs."""
        return cls(start=run_date - timedelta(days=lookback_days), end=run_date)

    def params(self) -> dict[str, str]:
        """SQL bind parameters for the window."""
        return {"window_start": self.start.isoformat(), "window_end": self.end.isoformat()}

    def __str__(self) -> str:
        return f"{self.start.isoformat()}..{self.end.isoformat()}"
