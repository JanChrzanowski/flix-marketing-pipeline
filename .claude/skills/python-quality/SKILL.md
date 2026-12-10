---
name: python-quality
description: Use whenever writing or editing Python in this repo; defines style, typing, ruff rules, error handling, logging and testing conventions.
---

# Python quality

## Style

- Python 3.12, `src/` layout, package `flix_spend`.
- **No inline comments.** Intent goes into names, types, small functions and a one-line module/function docstring where the "why" is not obvious.
- Small pure functions; side effects (I/O, DB) at the edges (`extract`, `load`).
- Full type hints on public functions; `from __future__` not needed on 3.12. Prefer `dataclass(frozen=True, slots=True)` or pydantic models for records and results.
- `pathlib.Path`, never string paths. Timezone-aware datetimes only (ruff `DTZ`).
- Settings via `pydantic-settings` with `FLIX_` env prefix; defaults point at `data/input` and `data/output`.
- SQL in `sql/**/*.sql`, loaded by name; parameters bound, never f-string interpolated (ruff `S608`).
- `logging` with a module logger and structured context (`run_id`, window); no `print` (ruff `T20`).

## Ruff

Ruff is the single linter and formatter (`pyproject.toml`). A PostToolUse hook formats and checks every edited `.py` file; CI and pre-commit enforce the whole repo.

- Fix the cause, do not add `noqa`. If a rule truly does not fit, disable it in `pyproject.toml` with the reason recorded in `docs/DECISIONS.md`.
- Before finishing: `make check` (ruff check, ruff format --check, pytest) must be green.

## Errors

- Custom exceptions in `flix_spend/errors.py`: `DataContractError`, `DataQualityError`, `ConfigError`.
- Validate inputs at the boundary (columns, types) and fail fast with a clear message.
- Never `except Exception: pass`. Catch narrowly, add context, re-raise.
- Database writes inside a transaction; partial writes must be impossible.

## Tests

- pytest, Arrange-Act-Assert, one behaviour per test, descriptive names (`test_latest_extraction_wins_on_tie_uses_tiebreaker`).
- Tiny inline fixtures for edge cases; integration test runs the full pipeline on `data/input` twice and asserts identical output (idempotency).
- Cover: dedup + ties, FX interval boundaries and DST, missing FX rate, unmapped country, empty window, rerun.
- `pytest.mark.parametrize` for rule tables; `tmp_path` for databases.
