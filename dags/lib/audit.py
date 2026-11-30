import csv
import fcntl
import os
from datetime import datetime
from glob import glob

import duckdb
from lib.log import get_logger, step

AUDIT_DIR = "/opt/airflow/data/audit"
COHERENCE_AUDIT_PATH = os.path.join(AUDIT_DIR, "coherence_evaluations.csv")
COHERENCE_LOCK_PATH = f"{COHERENCE_AUDIT_PATH}.lock"

COHERENCE_FIELDS = [
    "eval_id", "task_id", "facteur", "timestamp", "metrique", "resultat",
    "total_conformes", "total_lignes", "statut", "message", "run_id",
    "source", "attribut", "ref_source", "ref_attribut",
]

DDL = [
    """CREATE TABLE IF NOT EXISTS Evaluation (
        ID VARCHAR PRIMARY KEY, facteur VARCHAR, "datetime" TIMESTAMP,
        metrique VARCHAR, resultat DOUBLE, total_conformes BIGINT,
        total_lignes BIGINT, statut VARCHAR, message VARCHAR, run_id VARCHAR
    )""",
    """CREATE TABLE IF NOT EXISTS Objet_evalue (
        Source VARCHAR, Attribut VARCHAR, ID_Evaluation VARCHAR, Ref BOOLEAN
    )""",
]

EVALUATION_COLUMNS = {
    "task_id": "VARCHAR",
    "source": "VARCHAR",
    "attribut": "VARCHAR",
    "ref_source": "VARCHAR",
    "ref_attribut": "VARCHAR",
}


def audit_path(task_id: str) -> str:
    return f"{AUDIT_DIR}/{task_id}.duckdb"


def write_eval_log(run_id: str, task_id: str, record: dict, statut: str, message: str = ""):
    """Écrit l'évaluation dans sa base d'audit DuckDB."""
    log = get_logger()
    path = audit_path(task_id)
    os.makedirs(AUDIT_DIR, exist_ok=True)
    conn = None
    try:
        with step(log, "open audit DB", path=path):
            conn = duckdb.connect(path)
        for ddl in DDL:
            conn.execute(ddl)
        for column, column_type in EVALUATION_COLUMNS.items():
            conn.execute(
                f"ALTER TABLE Evaluation ADD COLUMN IF NOT EXISTS "
                f"{column} {column_type}"
            )
        conn.execute(
            "DELETE FROM Objet_evalue WHERE ID_Evaluation IN "
            "(SELECT ID FROM Evaluation WHERE run_id = ?)", [run_id])
        conn.execute("DELETE FROM Evaluation WHERE run_id = ?", [run_id])
        conn.execute(
            """INSERT INTO Evaluation (
                ID, facteur, "datetime", metrique, resultat, total_conformes,
                total_lignes, statut, message, run_id, task_id, source,
                attribut, ref_source, ref_attribut
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            [
                record["eval_id"],
                "Coherence",
                datetime.now().astimezone(),
                record["metrique"],
                record["resultat"],
                record["total_conformes"],
                record["total_lignes"],
                statut,
                message,
                run_id,
                task_id,
                record["source"],
                record["attribut"],
                record.get("ref_source"),
                record.get("ref_attribut"),
            ],
        )
        conn.execute("INSERT INTO Objet_evalue VALUES (?, ?, ?, ?)",
                     [record["source"], record["attribut"], record["eval_id"], False])
        if record.get("ref_source"):
            conn.execute("INSERT INTO Objet_evalue VALUES (?, ?, ?, ?)",
                         [record["ref_source"], record["ref_attribut"], record["eval_id"], True])
    finally:
        if conn is not None:
            conn.close()


def read_run_statuts(run_id: str) -> dict:
    """Lecture seule de toutes les bases d'audit : {metrique: statut} pour ce run."""
    statuts = {}
    for path in sorted(glob(f"{AUDIT_DIR}/eval_*.duckdb")):
        conn = None
        try:
            conn = duckdb.connect(path, read_only=True)
            for metrique, statut in conn.execute(
                    "SELECT metrique, statut FROM Evaluation WHERE run_id = ?", [run_id]).fetchall():
                statuts[metrique] = statut
        except Exception:
            get_logger().warning("could not read %s, skipping it", path)
        finally:
            if conn is not None:
                conn.close()
    return statuts


def _read_coherence_rows() -> list[dict]:
    if not os.path.exists(COHERENCE_AUDIT_PATH):
        return []
    with open(COHERENCE_AUDIT_PATH, newline="", encoding="utf-8") as audit_file:
        return list(csv.DictReader(audit_file))


def _write_coherence_rows(rows: list[dict]) -> None:
    temporary_path = f"{COHERENCE_AUDIT_PATH}.tmp"
    with open(temporary_path, "w", newline="", encoding="utf-8") as audit_file:
        writer = csv.DictWriter(audit_file, fieldnames=COHERENCE_FIELDS)
        writer.writeheader()
        writer.writerows(rows)
        audit_file.flush()
        os.fsync(audit_file.fileno())
    os.replace(temporary_path, COHERENCE_AUDIT_PATH)


def write_coherence_eval_log(
    run_id: str, task_id: str, record: dict, statut: str, message: str = ""
):
    """Write coherence evaluations to the shared CSV and task DuckDB."""
    write_eval_log(run_id, task_id, record, statut, message)
    os.makedirs(AUDIT_DIR, exist_ok=True)
    with open(COHERENCE_LOCK_PATH, "a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        try:
            rows = [
                row for row in _read_coherence_rows()
                if not (row.get("run_id") == run_id and row.get("task_id") == task_id)
            ]
            rows.append({
                "eval_id": record["eval_id"],
                "task_id": task_id,
                "facteur": "Coherence",
                "timestamp": datetime.now().astimezone().isoformat(timespec="seconds"),
                "metrique": record["metrique"],
                "resultat": record["resultat"],
                "total_conformes": record["total_conformes"],
                "total_lignes": record["total_lignes"],
                "statut": statut,
                "message": message,
                "run_id": run_id,
                "source": record["source"],
                "attribut": record["attribut"],
                "ref_source": record.get("ref_source") or "",
                "ref_attribut": record.get("ref_attribut") or "",
            })
            _write_coherence_rows(rows)
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)


def read_coherence_run_statuts(run_id: str) -> dict:
    """Read coherence statuses for one run from the shared CSV."""
    with open(COHERENCE_LOCK_PATH, "a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_SH)
        try:
            return {
                row["metrique"]: row["statut"]
                for row in _read_coherence_rows()
                if row.get("run_id") == run_id
            }
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)
