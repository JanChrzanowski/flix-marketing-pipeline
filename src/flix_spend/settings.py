"""Runtime settings, read from FLIX_* environment variables with repo-relative defaults."""

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Self

from flix_spend.errors import ConfigError

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENVIRONMENTS = ("dev", "test", "prod")
DEFAULT_LOOKBACK_DAYS = 10


@dataclass(frozen=True, slots=True)
class Settings:
    """Where to read sources, where to write the warehouse, and how far back to reprocess."""

    env: str = "dev"
    landing_dir: Path = field(default=PROJECT_ROOT / "landing-data")
    warehouse_dir: Path = field(default=PROJECT_ROOT / "warehouse")
    sql_dir: Path = field(default=PROJECT_ROOT / "sql")
    seeds_dir: Path = field(default=PROJECT_ROOT / "seeds")
    lookback_days: int = DEFAULT_LOOKBACK_DAYS

    def __post_init__(self) -> None:
        if self.env not in ENVIRONMENTS:
            raise ConfigError(f"FLIX_ENV must be one of {ENVIRONMENTS}, got {self.env!r}")
        if self.lookback_days < 0:
            raise ConfigError(f"FLIX_LOOKBACK_DAYS must be >= 0, got {self.lookback_days}")

    @property
    def database_path(self) -> Path:
        """SQLite file of the selected environment: one database per environment."""
        return self.warehouse_dir / f"{self.env}.db"

    @classmethod
    def from_env(cls, env: str | None = None) -> Self:
        """Build settings from FLIX_* variables; `env` overrides FLIX_ENV."""
        defaults = cls()
        return cls(
            env=env or os.environ.get("FLIX_ENV", defaults.env),
            landing_dir=_path_from_env("FLIX_LANDING_DIR", defaults.landing_dir),
            warehouse_dir=_path_from_env("FLIX_WAREHOUSE_DIR", defaults.warehouse_dir),
            sql_dir=_path_from_env("FLIX_SQL_DIR", defaults.sql_dir),
            seeds_dir=_path_from_env("FLIX_SEEDS_DIR", defaults.seeds_dir),
            lookback_days=_int_from_env("FLIX_LOOKBACK_DAYS", defaults.lookback_days),
        )


def _path_from_env(name: str, default: Path) -> Path:
    value = os.environ.get(name)
    return Path(value) if value else default


def _int_from_env(name: str, default: int) -> int:
    value = os.environ.get(name)
    if not value:
        return default
    try:
        return int(value)
    except ValueError as error:
        raise ConfigError(f"{name} must be an integer, got {value!r}") from error
