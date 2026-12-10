"""Bronze layer: land each source file once, unchanged, and refresh the seed mappings."""

import csv
import hashlib
import logging
import sqlite3
from pathlib import Path

from flix_spend.contracts import SOURCES, SourceContract
from flix_spend.db import SqlLibrary, transaction
from flix_spend.errors import DataContractError

logger = logging.getLogger(__name__)

DOMAIN_COUNTRY_SEED = "domain_country.csv"
_HASH_CHUNK_BYTES = 1 << 20


def load_sources(connection: sqlite3.Connection, sql: SqlLibrary, landing_dir: Path, run_id: str) -> dict[str, int]:
    """Load every landing file into bronze; return rows loaded per source (0 when the file was seen before)."""
    return {contract.source: _load_file(connection, sql, contract, landing_dir, run_id) for contract in SOURCES}


def load_seeds(connection: sqlite3.Connection, sql: SqlLibrary, seeds_dir: Path) -> int:
    """Replace the domain -> country mapping with the version in git."""
    path = seeds_dir / DOMAIN_COUNTRY_SEED
    if not path.is_file():
        raise DataContractError(f"Seed file not found: {path}")
    with path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    with transaction(connection):
        sql.execute(connection, "seeds/delete_domain_country", {})
        sql.execute_many(connection, "seeds/insert_domain_country", rows)
    return len(rows)


def _load_file(
    connection: sqlite3.Connection, sql: SqlLibrary, contract: SourceContract, landing_dir: Path, run_id: str
) -> int:
    path = landing_dir / contract.file_name
    if not path.is_file():
        raise DataContractError(f"{contract.source}: source file not found: {path}")
    digest = _sha256(path)
    if sql.scalar(connection, "bronze/find_batch", {"source": contract.source, "file_sha256": digest}) is not None:
        logger.info("Skipping %s: file already loaded (sha256 %s)", contract.source, digest[:12])
        return 0

    rows = contract.read(path)
    with transaction(connection):
        batch = sql.execute(
            connection,
            "bronze/insert_batch",
            {
                "source": contract.source,
                "file_name": path.name,
                "file_sha256": digest,
                "row_count": len(rows),
                "run_id": run_id,
            },
        )
        params = [
            {"batch_seq": batch.lastrowid, "source_row": line} | {key.lower(): value for key, value in row.items()}
            for line, row in enumerate(rows, start=2)
        ]
        sql.execute_many(connection, contract.insert_sql, params)
    logger.info("Loaded %d rows into bronze_%s", len(rows), contract.source)
    return len(rows)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(_HASH_CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()
