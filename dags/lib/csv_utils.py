"""Small CSV helpers for staging and audit files."""

from __future__ import annotations

import csv
import os
import tempfile
from pathlib import Path
from typing import Any


def read_csv_rows(
    path: str | Path,
) -> tuple[list[str], list[dict[str, str | None]]]:
    """Read a headered UTF-8 CSV and return its fields and rows."""
    with Path(path).open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError(f"CSV file has no header: {path}")
        return reader.fieldnames, [dict(row) for row in reader]


def write_csv_rows(
    path: str | Path,
    fieldnames: list[str],
    rows: list[dict[str, Any]],
    *,
    atomic: bool = False,
) -> None:
    """Write CSV rows, optionally replacing the destination atomically."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)

    temporary_path: Path | None = None
    try:
        if atomic:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="",
                dir=destination.parent,
                prefix=f".{destination.name}.",
                suffix=".tmp",
                delete=False,
            ) as handle:
                temporary_path = Path(handle.name)
                _write_rows(handle, fieldnames, rows)
                os.fchmod(handle.fileno(), 0o640)
            os.replace(temporary_path, destination)
        else:
            with destination.open("w", encoding="utf-8", newline="") as handle:
                _write_rows(handle, fieldnames, rows)
    finally:
        if temporary_path is not None and temporary_path.exists():
            temporary_path.unlink()


def _write_rows(
    handle: Any,
    fieldnames: list[str],
    rows: list[dict[str, Any]],
) -> None:
    writer = csv.DictWriter(handle, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
