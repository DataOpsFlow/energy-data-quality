"""CSV metamodel persistence using the project's Evaluation conventions."""

from __future__ import annotations

import csv
import fcntl
import os
import uuid
from pathlib import Path
from lib.csv_utils import write_csv_rows

EVALUATION_FIELDS = [
    "ID",
    "facteur",
    "datetime",
    "metrique",
    "resultat",
    "total_conformes",
    "total_lignes",
]
OBJECT_FIELDS = ["ID", "Source", "Attribut", "ID_Evaluation", "Réf"]


def _read_rows(path: Path, fields: list[str]) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            return []
        if reader.fieldnames != fields:
            raise ValueError(
                f"Invalid metamodel schema in {path}; "
                f"expected {fields}, found {reader.fieldnames}"
            )
        return [dict(row) for row in reader]


def record_evaluation(
    audit_dir: str | Path,
    *,
    evaluation_id: str,
    timestamp: str,
    metric: str,
    result: float,
    conforming_rows: int,
    total_rows: int,
    objects: list[tuple[str, str, bool]],
) -> None:
    """Idempotently upsert an evaluation and its source/reference objects."""
    directory = Path(audit_dir)
    directory.mkdir(parents=True, exist_ok=True)
    evaluation_path = directory / "Evaluation.csv"
    object_path = directory / "Objet_evalue.csv"

    lock_fd = os.open(directory, os.O_RDONLY)
    fcntl.flock(lock_fd, fcntl.LOCK_EX)
    try:
        evaluations = _read_rows(evaluation_path, EVALUATION_FIELDS)
        evaluated_objects = _read_rows(object_path, OBJECT_FIELDS)
        evaluations = [
            row for row in evaluations if row.get("ID") != evaluation_id
        ]
        evaluated_objects = [
            row for row in evaluated_objects
            if row.get("ID_Evaluation") != evaluation_id
        ]

        evaluations.append({
            "ID": evaluation_id,
            "facteur": "Cohérence",
            "datetime": timestamp,
            "metrique": metric,
            "resultat": f"{result:.4f}",
            "total_conformes": str(conforming_rows),
            "total_lignes": str(total_rows),
        })
        for index, (source, attribute, is_reference) in enumerate(objects):
            object_id = str(uuid.uuid5(
                uuid.UUID(evaluation_id), f"{index}:{source}:{attribute}"
            ))
            evaluated_objects.append({
                "ID": object_id,
                "Source": source,
                "Attribut": attribute,
                "ID_Evaluation": evaluation_id,
                "Réf": "True" if is_reference else "False",
            })

        write_csv_rows(
            evaluation_path, EVALUATION_FIELDS, evaluations, atomic=True)
        write_csv_rows(
            object_path, OBJECT_FIELDS, evaluated_objects, atomic=True)
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


def validate_evaluations(
    audit_dir: str | Path,
    expected_evaluation_ids: set[str],
) -> None:
    """Ensure each current evaluation has its source and reference objects."""
    directory = Path(audit_dir)
    evaluation_path = directory / "Evaluation.csv"
    object_path = directory / "Objet_evalue.csv"
    lock_fd = os.open(directory, os.O_RDONLY)
    fcntl.flock(lock_fd, fcntl.LOCK_SH)
    try:
        evaluations = _read_rows(evaluation_path, EVALUATION_FIELDS)
        objects = _read_rows(object_path, OBJECT_FIELDS)
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)

    evaluation_ids = [row.get("ID", "") for row in evaluations]
    duplicates = sorted(
        evaluation_id for evaluation_id in expected_evaluation_ids
        if evaluation_ids.count(evaluation_id) != 1
    )
    if duplicates:
        raise RuntimeError(
            f"Missing or duplicate coherence evaluations in metamodel: {duplicates}"
        )

    objects_by_evaluation: dict[str, list[dict[str, str]]] = {}
    for row in objects:
        if row.get("ID_Evaluation") in expected_evaluation_ids:
            objects_by_evaluation.setdefault(
                row["ID_Evaluation"], []).append(row)
    invalid_objects = []
    for evaluation_id in expected_evaluation_ids:
        current = objects_by_evaluation.get(evaluation_id, [])
        if (
            sum(row.get("Réf") == "False" for row in current) != 1
            or sum(row.get("Réf") == "True" for row in current) != 1
        ):
            invalid_objects.append(evaluation_id)
    if invalid_objects:
        raise RuntimeError(
            "Coherence metamodel evaluations must have one source and one "
            f"reference object: {sorted(invalid_objects)}"
        )
