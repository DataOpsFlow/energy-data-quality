import os
import re
from datetime import datetime
from glob import glob

import duckdb
from lib.log import get_logger, step

AUDIT_DIR = '/opt/airflow/data/audit'

DDL = [
    """CREATE TABLE IF NOT EXISTS Evaluation (
        ID VARCHAR PRIMARY KEY,
        facteur VARCHAR,
        "datetime" TIMESTAMP,
        metrique VARCHAR,
        resultat DOUBLE,
        total_conformes BIGINT,
        total_lignes BIGINT,
        statut VARCHAR,
        message VARCHAR,
        run_id VARCHAR
    )""",
    """CREATE TABLE IF NOT EXISTS Objet_evalue (
        Source VARCHAR,
        Attribut VARCHAR,
        ID_Evaluation VARCHAR,
        Ref BOOLEAN
    )""",
]


def audit_path(task_id: str) -> str:
    return f"{AUDIT_DIR}/{task_id}.duckdb"


def write_eval_log(run_id: str, task_id: str, record: dict, statut: str, message: str = ""):
    """Écrit l'évaluation dans SA propre base : data/audit/<task_id>.duckdb."""
    log = get_logger()
    path = audit_path(task_id)
    log.info("Audit write | metrique=%s statut=%s db=%s",
             record["metrique"], statut, path)

    with step(log, "prepare audit directory", path=AUDIT_DIR):
        os.makedirs(AUDIT_DIR, exist_ok=True)

    conn = None
    try:
        with step(log, "open audit DB", path=path):
            conn = duckdb.connect(path)

        with step(log, "create tables if missing"):
            for ddl in DDL:
                conn.execute(ddl)

        with step(log, "purge previous rows of this run (idempotent retry)", run_id=run_id):
            conn.execute(
                "DELETE FROM Objet_evalue WHERE ID_Evaluation IN "
                "(SELECT ID FROM Evaluation WHERE run_id = ?)", [run_id])
            conn.execute("DELETE FROM Evaluation WHERE run_id = ?", [run_id])

        with step(log, "insert Evaluation row", eval_id=record["eval_id"]):
            conn.execute(
                "INSERT INTO Evaluation VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [record["eval_id"], "Coherence", datetime.now(), record["metrique"],
                 record["resultat"], record["total_conformes"], record["total_lignes"],
                 statut, message, run_id])

        with step(log, "insert Objet_evalue rows"):
            conn.execute("INSERT INTO Objet_evalue VALUES (?, ?, ?, ?)",
                         [record["source"], record["attribut"], record["eval_id"], False])
            n = 1
            if record.get("ref_source"):
                conn.execute("INSERT INTO Objet_evalue VALUES (?, ?, ?, ?)",
                             [record["ref_source"], record["ref_attribut"], record["eval_id"], True])
                n = 2
            log.info("%d object(s) recorded (Ref=False%s)",
                     n, ", Ref=True" if n == 2 else "")
    finally:
        if conn is not None:
            conn.close()
            log.info("audit connection closed")


def read_run_statuts(run_id: str) -> dict:
    """Lecture seule de toutes les bases d'audit : {metrique: statut} pour ce run."""
    log = get_logger()
    statuts = {}
    files = sorted(glob(f"{AUDIT_DIR}/eval_*.duckdb"))
    log.info("Reading %d audit DB(s) for run_id=%s", len(files), run_id)

    for path in files:
        conn = None
        try:
            with step(log, "read audit DB", path=os.path.basename(path)):
                conn = duckdb.connect(path, read_only=True)
                rows = conn.execute(
                    "SELECT metrique, statut FROM Evaluation WHERE run_id = ?", [run_id]).fetchall()
                if not rows:
                    log.warning("no row for this run in %s",
                                os.path.basename(path))
                for metrique, statut in rows:
                    statuts[metrique] = statut
        except Exception:
            log.warning("could not read %s, skipping it", path)
        finally:
            if conn is not None:
                conn.close()
    return statuts
