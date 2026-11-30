import unicodedata
import uuid
from datetime import datetime

import duckdb
from lib.audit import read_coherence_run_statuts, write_coherence_eval_log
from lib.log import get_logger, step
from lib.make_loader import STAGING_DIR, make_loader

from airflow.sdk import dag, get_current_context, task

SOURCES = [
    "consommation_paris",
    "consommation_evry",
    "population_paris",
    "population_evry",
    "csp",
    "iris",
]

# ==========================================
# RÈGLES DE COHÉRENCE
# "seuil" (optionnel) : % minimum, sinon la tâche échoue
# ==========================================
RULES = [
    # --- Cohérence interne (intra-table) ---
    {
        "metrique": "Positivité_Energie_Paris",
        "source": "consommation_paris", "attribut": "NB_KW_Jour", "ref_source": None, "ref_attribut": None,
        "seuil": None,
        "sql": "SELECT COUNT(*) AS total, COUNT(CASE WHEN NB_KW_Jour >= 0 THEN 1 END) AS conformes FROM consommation_paris"
    },
    {
        "metrique": "Format_Code_Postal_Paris",
        "source": "consommation_paris", "attribut": "Code_Postal", "ref_source": None, "ref_attribut": None,
        "seuil": None,
        "sql": """SELECT COUNT(*) AS total,
            COUNT(CASE WHEN REGEXP_MATCHES(CAST(Code_Postal AS VARCHAR), '^75[0-9]{3}$') THEN 1 END) AS conformes
            FROM consommation_paris"""
    },
    {
        "metrique": "Format_Code_Postal_Evry",
        "source": "consommation_evry", "attribut": "Code_Postal", "ref_source": None, "ref_attribut": None,
        "seuil": None,
        "sql": """SELECT COUNT(*) AS total,
            COUNT(CASE WHEN REGEXP_MATCHES(CAST(Code_Postal AS VARCHAR), '^91[0-9]{3}$') THEN 1 END) AS conformes
            FROM consommation_evry"""
    },
    {
        "metrique": "Hierarchie_Salaires_CSP",
        "source": "csp", "attribut": "Salair_Moyen", "ref_source": None, "ref_attribut": None,
        "seuil": None,
        "sql": """SELECT COUNT(*) AS total,
            COUNT(CASE WHEN
                TRY_CAST(REGEXP_REPLACE(CAST(Salaire_Min AS VARCHAR), '[^0-9]', '', 'g') AS INTEGER) <= Salair_Moyen
                AND Salair_Moyen <= TRY_CAST(REGEXP_REPLACE(CAST(Salaire_Max AS VARCHAR), '[^0-9]', '', 'g') AS INTEGER)
            THEN 1 END) AS conformes
            FROM csp"""
    },
    {
        "metrique": "Logique_ID_Adr_Paris",
        "source": "consommation_paris", "attribut": "ID_Adr", "ref_source": None, "ref_attribut": None,
        "seuil": None,
        "sql": """SELECT COUNT(*) AS total,
            COUNT(CASE WHEN REGEXP_MATCHES(ID_Adr,
                '^' || CAST(N AS VARCHAR) || UPPER(SUBSTRING(Nom_Rue, 1, 1)) || '[A-Za-z]?$')
            THEN 1 END) AS conformes
            FROM consommation_paris"""
    },

    # --- Cohérence inter-tables (intégrité référentielle) ---
    {
        "metrique": "Integrite_population_evry_Vers_CSP",
        "source": "population_evry", "attribut": "CSP", "ref_source": "csp", "ref_attribut": "ID_CSP",
        "seuil": None,
        "sql": "SELECT COUNT(*) AS total, COUNT(CASE WHEN CAST(CSP AS INTEGER) IN (SELECT ID_CSP FROM csp) THEN 1 END) AS conformes FROM population_evry"
    },
    {
        "metrique": "Integrite_Conso_Paris_Vers_IRIS",
        "source": "consommation_paris", "attribut": "Nom_Rue", "ref_source": "iris", "ref_attribut": "ID_Rue",
        "seuil": None,
        "sql": "SELECT COUNT(*) AS total, COUNT(CASE WHEN UPPER(Nom_Rue) IN (SELECT UPPER(ID_Rue) FROM iris WHERE ID_Ville = 'Paris') THEN 1 END) AS conformes FROM consommation_paris"
    },
    {
        "metrique": "Integrite_population_paris_Vers_CSP",
        "source": "population_paris", "attribut": "CSP", "ref_source": "csp", "ref_attribut": "Desc",
        "seuil": None,
        "sql": """
            WITH p AS (
                SELECT strip_accents(lower(trim(CSP))) AS lbl FROM population_paris
            ),
            ref AS (
                SELECT strip_accents(lower("Desc")) AS desc_norm FROM csp
            )
            SELECT COUNT(*) AS total,
                   COUNT(CASE WHEN EXISTS (
                       SELECT 1 FROM ref
                       WHERE ref.desc_norm LIKE '%' || trim(split_part(p.lbl, '/', 1)) || '%'
                          OR ref.desc_norm LIKE '%' || NULLIF(trim(split_part(p.lbl, '/', 2)), '') || '%'
                   ) THEN 1 END) AS conformes
            FROM p
        """
    },
    {
        "metrique": "Integrite_Conso_Evry_Vers_IRIS",
        "source": "consommation_evry", "attribut": "Nom_Rue", "ref_source": "iris", "ref_attribut": "ID_Rue",
        "seuil": None,
        "sql": """
            SELECT COUNT(*) AS total,
                   COUNT(CASE WHEN UPPER(strip_accents(trim(
                            REGEXP_REPLACE(Nom_Rue,
                                '^(RUE|PLACE|SQUARE|BOULEVARD|BD|ALLEE|AVENUE|AV|IMPASSE|CHEMIN|PASSAGE|QUAI|COURS|ESPLANADE|PARVIS|SENTIER|VOIE) +',
                                '', 'i'))))
                        IN (SELECT UPPER(strip_accents(trim(ID_Rue)))
                            FROM iris WHERE ID_Ville = 'Evry-Courcouronnes')
                   THEN 1 END) AS conformes
            FROM consommation_evry
        """
    },
]


def _task_id(metrique: str) -> str:
    """Les task_id Airflow n'acceptent pas les accents."""
    ascii_name = unicodedata.normalize(
        "NFKD", metrique).encode("ascii", "ignore").decode()
    return f"eval_{ascii_name}"


def make_eval_task(rule: dict):
    """Une règle = une tâche Airflow = sa propre base d'audit."""
    tid = _task_id(rule["metrique"])

    @task(task_id=tid)
    def _evaluate():
        log = get_logger()
        run_id = get_current_context()["run_id"]
        log.info("=== Evaluation '%s' | task_id=%s | run_id=%s ===",
                 rule["metrique"], tid, run_id)
        log.info("source=%s.%s | reference=%s.%s | seuil=%s",
                 rule["source"], rule["attribut"],
                 rule["ref_source"], rule["ref_attribut"], rule.get("seuil"))

        record = {
            "eval_id": str(uuid.uuid4()),
            "metrique": rule["metrique"],
            "source": rule["source"],
            "attribut": rule["attribut"],
            "ref_source": rule["ref_source"],
            "ref_attribut": rule["ref_attribut"],
            "total_lignes": None,
            "total_conformes": None,
            "resultat": None,
        }
        log.info("eval_id generated = %s", record["eval_id"])
        statut, message = "OK", ""

        try:
            conn = duckdb.connect(":memory:")
            try:
                with step(log, "attach staging sources (read-only)"):
                    for t in SOURCES:
                        conn.execute(
                            f"ATTACH '{STAGING_DIR}/{t}.duckdb' AS db_{t} (READ_ONLY)")
                        conn.execute(
                            f"CREATE VIEW {t} AS SELECT * FROM db_{t}.{t}")
                        n = conn.execute(
                            f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                        log.info("  view %-20s %d rows", t, n)

                with step(log, "execute rule SQL"):
                    log.info("SQL: %s", " ".join(rule["sql"].split()))
                    total, conformes = conn.execute(rule["sql"]).fetchone()
                    log.info("raw result: total=%s conformes=%s",
                             total, conformes)
            finally:
                conn.close()
                log.info("in-memory connection closed")

            record["total_lignes"], record["total_conformes"] = total, conformes

            with step(log, "compute score"):
                if total == 0:
                    raise ValueError(
                        "table source vide, évaluation impossible")
                record["resultat"] = conformes / total * 100
                log.info("score = %d/%d = %.1f %% (%d non conforme(s))",
                         conformes, total, record["resultat"], total - conformes)

            with step(log, "check threshold", seuil=rule.get("seuil")):
                seuil = rule.get("seuil")
                if seuil is None:
                    log.info("no threshold defined, check skipped")
                elif record["resultat"] < seuil:
                    statut = "SEUIL_NON_ATTEINT"
                    message = f"{record['resultat']:.1f} % < seuil {seuil} %"
                    log.warning("threshold NOT met: %s", message)
                else:
                    log.info("threshold met (%.1f %% >= %s %%)",
                             record["resultat"], seuil)

        except Exception as e:
            log.error("Evaluation '%s' crashed: %s", rule["metrique"], e)
            write_coherence_eval_log(run_id, tid, record, "ERREUR", str(e))
            raise

        write_coherence_eval_log(run_id, tid, record, statut, message)

        if statut != "OK":
            log.error("Evaluation '%s' marked FAILED (%s)",
                      rule["metrique"], statut)
            raise ValueError(message)
        log.info("=== Evaluation '%s' finished OK ===", rule["metrique"])

    return _evaluate()


@dag(
    start_date=datetime(2026, 11, 2),
    schedule=None,
    catchup=False,
    tags=['M2_DataScale', 'Qualité', 'Cohérence']
)
def dag_evaluation_coherence():

    @task(trigger_rule="all_done")
    def check_audit():
        log = get_logger()
        run_id = get_current_context()["run_id"]
        log.info(
            "=== Final audit check | run_id=%s | %d rules expected ===", run_id, len(RULES))

        statuts = read_coherence_run_statuts(run_id)

        log.info("--- Summary ---")
        for metrique, statut in sorted(statuts.items()):
            (log.info if statut == "OK" else log.error)(
                "  %-40s %s", metrique, statut)

        ko = {m: s for m, s in statuts.items() if s != "OK"}
        manquantes = len(RULES) - len(statuts)
        log.info("OK=%d | en échec=%d | non exécutées=%d",
                 len(statuts) - len(ko), len(ko), manquantes)

        if ko or manquantes:
            log.error("Run marked FAILED")
            raise RuntimeError(
                f"Évaluations en échec : {ko} | non exécutées : {manquantes}")
        log.info("All evaluations OK")

    load_tasks = [make_loader(t) for t in SOURCES]
    eval_tasks = [make_eval_task(r) for r in RULES]
    check = check_audit()

    for t in eval_tasks:
        load_tasks >> t
        t >> check


coherence_dag = dag_evaluation_coherence()
