"""SQLite connections, explicit transactions and SQL files loaded by name."""

import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from functools import cache
from pathlib import Path

from flix_spend.errors import ConfigError

SCHEMA_SCRIPTS = ("bronze/schema", "seeds/schema", "gold/schema", "meta/schema")
SILVER_VIEWS_DIR = "silver"

type Params = Mapping[str, object]


@contextmanager
def connect(database_path: Path) -> Iterator[sqlite3.Connection]:
    """Open the environment database in autocommit mode; writes use `transaction`."""
    database_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(database_path, isolation_level=None)) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        yield connection


@contextmanager
def transaction(connection: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """All-or-nothing write: commit on success, roll back on any error."""
    connection.execute("BEGIN IMMEDIATE")
    try:
        yield connection
    except BaseException:
        connection.execute("ROLLBACK")
        raise
    connection.execute("COMMIT")


class SqlLibrary:
    """Reads SQL files from the sql/ folder by their path without extension, e.g. `gold/publish_insert`."""

    def __init__(self, root: Path) -> None:
        self._root = root

    def text(self, name: str) -> str:
        """Return the SQL text of `name`."""
        return _read_sql(self._root / f"{name}.sql")

    def execute(self, connection: sqlite3.Connection, name: str, params: Params) -> sqlite3.Cursor:
        """Run one statement with bound parameters."""
        return connection.execute(self.text(name), params)

    def execute_many(self, connection: sqlite3.Connection, name: str, rows: Sequence[Params]) -> None:
        """Run one statement for every parameter set."""
        connection.executemany(self.text(name), rows)

    def scalar(self, connection: sqlite3.Connection, name: str, params: Params) -> object:
        """Run a query and return the first column of its first row."""
        row = self.execute(connection, name, params).fetchone()
        return None if row is None else row[0]

    def migrate(self, connection: sqlite3.Connection) -> None:
        """Create all tables if missing and recreate the silver views."""
        for name in SCHEMA_SCRIPTS:
            connection.executescript(self.text(name))
        for path in sorted((self._root / SILVER_VIEWS_DIR).glob("*.sql")):
            connection.executescript(_read_sql(path))


@cache
def _read_sql(path: Path) -> str:
    if not path.is_file():
        raise ConfigError(f"SQL file not found: {path}")
    return path.read_text(encoding="utf-8")
