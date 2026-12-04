"""Airflow CSV staging loader. Raw files are never modified."""

from __future__ import annotations

from pathlib import Path

from airflow.sdk import task

from lib.csv_utils import read_csv_rows, write_csv_rows
from lib.log import get_logger, step
from lib.paths import RAW_DIR, STAGING_DIR


def stage_csv(table: str) -> tuple[int, Path]:
    """Copy one source CSV into staging, normalising only its CSV delimiter."""
    source = RAW_DIR / f"{table}.csv"
    destination = STAGING_DIR / f"{table}.csv"
    fieldnames, rows = read_csv_rows(source)
    write_csv_rows(destination, fieldnames, rows, atomic=True)
    return len(rows), destination


def make_loader(table: str):
    """Create one Airflow task that stages a source CSV without transforming data."""

    @task(task_id=f"load_{table}")
    def _load():
        log = get_logger()
        source = RAW_DIR / f"{table}.csv"
        destination = STAGING_DIR / f"{table}.csv"
        log.info(
            "Loader '%s' | source=%s | staging=%s",
            table,
            source,
            destination,
        )

        with step(log, "check source file", path=str(source)):
            if not source.is_file():
                raise FileNotFoundError(f"CSV source introuvable : {source}")
            log.info("source size = %d bytes", source.stat().st_size)

        with step(log, "read source CSV"):
            fieldnames, rows = read_csv_rows(source)
            log.info("columns=%s | rows=%d", fieldnames, len(rows))

        with step(log, "write staging CSV", path=str(destination)):
            write_csv_rows(destination, fieldnames, rows, atomic=True)

        log.info("Loader '%s' finished OK (%d rows)", table, len(rows))
        return {"table": table, "rows": len(rows), "path": str(destination)}

    return _load()
