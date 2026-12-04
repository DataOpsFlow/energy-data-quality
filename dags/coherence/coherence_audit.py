"""Concurrent-safe CSV audit persistence for coherence evaluations."""

from __future__ import annotations

import csv
import fcntl
import os
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

from lib.csv_utils import write_csv_rows

DEFAULT_AUDIT_DIR = "/opt/airflow/data/audit"

EVALUATION_FIELDS = [
    "ID", "facteur", "datetime", "metrique", "resultat",
    "total_conformes", "total_lignes", "statut", "message", "run_id",
    "task_id", "source", "attribut", "ref_source", "ref_attribut",
]

OBJET_EVALUE_FIELDS = ["ID", "Source", "Attribut", "ID_Evaluation", "Ref"]


def _paths() -> tuple[Path, Path, Path]:
    audit_dir = Path(os.getenv("COHERENCE_AUDIT_DIR", DEFAULT_AUDIT_DIR))
    return (
        audit_dir / "Evaluation.csv",
        audit_dir / "Objet_evalue.csv",
        audit_dir / ".coherence_audit.lock",
    )


def _read_rows(path: Path, fields: list[str]) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            return []
        missing_headers = [field for field in fields if field not in reader.fieldnames]
        if missing_headers:
            raise ValueError(
                f"Schéma d'audit invalide dans {path}; colonnes absentes : {missing_headers}"
            )
        return [dict(row) for row in reader]


def _atomic_write(path: Path, fields: list[str], rows: list[dict[str, Any]]) -> None:
    write_csv_rows(path, fields, rows, atomic=True)


def write_coherence_eval_log(
    run_id: str,
    task_id: str,
    record: dict[str, Any],
    statut: str,
    message: str = "",
) -> None:
    """Upsert one evaluation and its related objects under a shared file lock."""
    evaluation_path, objects_path, lock_path = _paths()
    evaluation_path.parent.mkdir(parents=True, exist_ok=True)

    with lock_path.open("a+", encoding="utf-8") as lock_handle:
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
        try:
            evaluations = _read_rows(evaluation_path, EVALUATION_FIELDS)
            objects = _read_rows(objects_path, OBJET_EVALUE_FIELDS)

            replaced_ids = {
                row.get("ID", "")
                for row in evaluations
                if row.get("run_id") == run_id and row.get("task_id") == task_id
            }
            evaluations = [
                row for row in evaluations
                if not (row.get("run_id") == run_id and row.get("task_id") == task_id)
            ]
            objects = [
                row for row in objects
                if row.get("ID_Evaluation") not in replaced_ids
            ]

            evaluation_id = str(record["eval_id"])
            result_value = record.get("resultat")
            evaluations.append({
                "ID": evaluation_id,
                "facteur": "Coherence",
                "datetime": datetime.now().astimezone().isoformat(timespec="seconds"),
                "metrique": record["metrique"],
                "resultat": "" if result_value is None else str(result_value),
                "total_conformes": "" if record.get("total_conformes") is None else str(record["total_conformes"]),
                "total_lignes": "" if record.get("total_lignes") is None else str(record["total_lignes"]),
                "statut": statut,
                "message": message,
                "run_id": run_id,
                "task_id": task_id,
                "source": record["source"],
                "attribut": record["attribut"],
                "ref_source": record.get("ref_source") or "",
                "ref_attribut": record.get("ref_attribut") or "",
            })

            objects.append({
                "ID": str(uuid.uuid4()),
                "Source": record["source"],
                "Attribut": record["attribut"],
                "ID_Evaluation": evaluation_id,
                "Ref": "False",
            })
            if record.get("ref_source"):
                objects.append({
                    "ID": str(uuid.uuid4()),
                    "Source": record["ref_source"],
                    "Attribut": record["ref_attribut"],
                    "ID_Evaluation": evaluation_id,
                    "Ref": "True",
                })

            # Both files are updated while holding the same lock. Each individual
            # replacement is atomic; readers must use the same lock for a snapshot.
            _atomic_write(evaluation_path, EVALUATION_FIELDS, evaluations)
            _atomic_write(objects_path, OBJET_EVALUE_FIELDS, objects)
        finally:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)


def read_coherence_run_records(run_id: str) -> list[dict[str, str]]:
    """Read all evaluation records for one run while holding a shared lock."""
    evaluation_path, _objects_path, lock_path = _paths()
    evaluation_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock_handle:
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_SH)
        try:
            return [
                row for row in _read_rows(evaluation_path, EVALUATION_FIELDS)
                if row.get("run_id") == run_id
            ]
        finally:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)


def read_coherence_run_statuts(run_id: str) -> dict[str, str]:
    """Backward-compatible API: {metric: status} for a given Airflow run."""
    return {
        row["metrique"]: row["statut"]
        for row in read_coherence_run_records(run_id)
    }
