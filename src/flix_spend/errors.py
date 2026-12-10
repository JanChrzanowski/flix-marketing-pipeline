"""Pipeline exceptions; contract, quality and config errors are never retried."""


class FlixSpendError(Exception):
    """Base class for pipeline errors."""


class ConfigError(FlixSpendError):
    """Invalid or missing configuration."""


class DataContractError(FlixSpendError):
    """A source file is missing or does not match the expected columns and formats."""


class DataQualityError(FlixSpendError):
    """A blocking audit check failed; the window was quarantined instead of published."""
