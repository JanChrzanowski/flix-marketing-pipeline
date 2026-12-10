"""Command line: run the pipeline for a date window without Airflow.

flix-spend run --start 2025-01-01 --end 2025-01-31
flix-spend run --date 2025-01-31            # window = date minus FLIX_LOOKBACK_DAYS .. date
"""

import argparse
import logging
import sys
from datetime import date

from flix_spend import pipeline
from flix_spend.errors import ConfigError, DataContractError, DataQualityError
from flix_spend.settings import ENVIRONMENTS, Settings
from flix_spend.window import Window

EXIT_QUARANTINED = 1
EXIT_INVALID_INPUT = 2

logger = logging.getLogger("flix_spend")


def build_parser() -> argparse.ArgumentParser:
    """Arguments of the `flix-spend` command."""
    parser = argparse.ArgumentParser(
        prog="flix-spend", description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="load, transform, audit and publish one window")
    window = run.add_mutually_exclusive_group(required=True)
    window.add_argument("--date", type=date.fromisoformat, help="run date; reprocesses the lookback window")
    window.add_argument("--start", type=date.fromisoformat, help="first spend date (requires --end)")
    run.add_argument("--end", type=date.fromisoformat, help="last spend date (with --start)")
    run.add_argument("--env", choices=ENVIRONMENTS, help="target database (default: FLIX_ENV or dev)")
    run.add_argument("--run-id", help="defaults to cli__<start>__<end>; reruns with the same id are idempotent")
    return parser


def main(argv: list[str] | None = None) -> int:
    """Entry point; returns 0 when published, 1 when quarantined, 2 on invalid input or config."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = build_parser().parse_args(argv)
    try:
        settings = Settings.from_env(env=args.env)
        window = _window(args, settings)
        run_id = args.run_id or f"cli__{window.start.isoformat()}__{window.end.isoformat()}"
        result = pipeline.run(settings, run_id, window)
    except DataQualityError:
        logger.exception("Window quarantined")
        return EXIT_QUARANTINED
    except (ConfigError, DataContractError, ValueError):
        logger.exception("Invalid input")
        return EXIT_INVALID_INPUT
    logger.info(
        "Done: %s, %d rows, %.2f EUR in %s (%s)",
        result.status,
        result.rows_published,
        result.spend_eur_micros / 1_000_000,
        window,
        settings.database_path,
    )
    return 0


def _window(args: argparse.Namespace, settings: Settings) -> Window:
    if args.date is not None:
        return Window.for_run_date(args.date, settings.lookback_days)
    if args.end is None:
        raise ValueError("--start requires --end")
    return Window(start=args.start, end=args.end)


if __name__ == "__main__":
    sys.exit(main())
