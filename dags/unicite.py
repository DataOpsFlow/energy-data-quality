import os
import glob
import unicodedata
import uuid
from datetime import datetime

import duckdb
import openpyxl
from lib.audit import read_run_statuts, write_eval_log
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

PATH_OUTPUT_DIR = "/opt/airflow/data/output"
PATH_EXCEL = os.path.join(PATH_OUTPUT_DIR, "historique_qualite_donnees.xlsx")
PATH_AUDIT_DIR = "/opt/airflow/data/audit"

# ==========================================
# RÈGLES D'UNICITÉ AVEC SEUILS À 100%
# ==========================================
RULES_UNICITE = [
    # --- Source S_Population ---
    {
        "metrique": "Unicite_ID_Personne_Paris",
        "source": "population_paris", "attribut": "ID_Personne", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT ID_Personne) AS conformes FROM population_paris"
    },
    {
        "metrique": "Unicite_ID_Personne_Evry",
        "source": "population_evry", "attribut": "ID_Personne", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT ID_Personne) AS conformes FROM population_evry"
    },
    {
        "metrique": "Unicite_Identite_Population_Paris",
        "source": "population_paris", "attribut": "Nom,Prénom,Adresse", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT concat_ws('_', UPPER(TRIM(Nom)), UPPER(TRIM(Prénom)), UPPER(TRIM(COALESCE(Adresse, ''))))) AS conformes FROM population_paris"
    },
    {
        "metrique": "Unicite_Identite_Population_Evry",
        "source": "population_evry", "attribut": "Nom,Prénom,Adresse", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT concat_ws('_', UPPER(TRIM(Nom)), UPPER(TRIM(Prénom)), UPPER(TRIM(COALESCE(Adresse, ''))))) AS conformes FROM population_evry"
    },

    # --- Source S_Consommation ---
    {
        "metrique": "Unicite_ID_Adr_Paris",
        "source": "consommation_paris", "attribut": "ID_Adr", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT ID_Adr) AS conformes FROM consommation_paris"
    },
    {
        "metrique": "Unicite_ID_Adr_Evry",
        "source": "consommation_evry", "attribut": "ID_Adr", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT ID_Adr) AS conformes FROM consommation_evry"
    },
    {
        "metrique": "Unicite_Adresse_Physique_Paris",
        "source": "consommation_paris", "attribut": "N,Nom_Rue,Code_Postal", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT concat_ws('_', CAST(N AS VARCHAR), UPPER(TRIM(Nom_Rue)), CAST(Code_Postal AS VARCHAR))) AS conformes FROM consommation_paris"
    },
    {
        "metrique": "Unicite_Adresse_Physique_Evry",
        "source": "consommation_evry", "attribut": "N,Nom_Rue,Code_Postal", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT concat_ws('_', CAST(N AS VARCHAR), UPPER(TRIM(Nom_Rue)), CAST(Code_Postal AS VARCHAR))) AS conformes FROM consommation_evry"
    },

    # --- Source S_CSP ---
    {
        "metrique": "Unicite_ID_CSP",
        "source": "csp", "attribut": "ID_CSP", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT ID_CSP) AS conformes FROM csp"
    },
    {
        "metrique": "Unicite_Desc_CSP_Globale",
        "source": "csp", "attribut": "Desc", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT UPPER(TRIM(\"Desc\"))) AS conformes FROM csp"
    },
    {
        "metrique": "Unicite_Sous_Metiers_CSP",
        "source": "csp", "attribut": "Desc (par sous-métier)", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": """
            WITH sous_metiers AS (
                SELECT 
                    ID_CSP,
                    UPPER(TRIM(UNNEST(STR_SPLIT("Desc", '/')))) AS metier_seul
                FROM csp
            ),
            metiers_groupes AS (
                SELECT 
                    metier_seul,
                    COUNT(DISTINCT ID_CSP) AS nb_csp
                FROM sous_metiers
                WHERE metier_seul != ''
                GROUP BY metier_seul
            )
            SELECT 
                COUNT(*) AS total,
                COUNT(CASE WHEN nb_csp = 1 THEN 1 END) AS conformes
            FROM metiers_groupes
        """
    },

    # --- Source S_IRIS ---
    {
        "metrique": "Unicite_Lignes_IRIS",
        "source": "iris", "attribut": "Ligne_complete", "ref_source": None, "ref_attribut": None,
        "seuil": 100.0,
        "sql": "SELECT COUNT(*) AS total, COUNT(DISTINCT concat_ws('_', UPPER(TRIM(ID_Rue)), UPPER(TRIM(ID_Ville)), CAST(ID_Iris AS VARCHAR))) AS conformes FROM iris"
    },
    {
        "metrique": "Unicite_Mappage_1_Rue_Vers_1_IRIS",
        "source": "iris", "attribut": "ID_Rue,ID_Ville", "ref_source": "iris", "ref_attribut": "ID_Iris",
        "seuil": 100.0,  # Détecte l'anomalie
        "sql": """
            WITH rue_norm AS (
                SELECT 
                    UPPER(TRIM(ID_Rue)) AS rue_clean,
                    UPPER(TRIM(ID_Ville)) AS ville_clean,
                    COUNT(DISTINCT ID_Iris) AS nb_iris
                FROM iris
                GROUP BY UPPER(TRIM(ID_Rue)), UPPER(TRIM(ID_Ville))
            )
            SELECT COUNT(*) AS total,
                   COUNT(CASE WHEN nb_iris = 1 THEN 1 END) AS conformes
            FROM rue_norm
        """
    },
    {
        "metrique": "Unicite_Mappage_1_IRIS_Vers_1_Rue",
        "source": "iris", "attribut": "ID_Iris", "ref_source": "iris", "ref_attribut": "ID_Rue,ID_Ville",
        "seuil": 100.0,
        "sql": """
            WITH iris_norm AS (
                SELECT 
                    ID_Iris,
                    COUNT(DISTINCT concat_ws('_', UPPER(TRIM(ID_Rue)), UPPER(TRIM(ID_Ville)))) AS nb_rues
                FROM iris
                GROUP BY ID_Iris
            )
            SELECT COUNT(*) AS total,
                   COUNT(CASE WHEN nb_rues = 1 THEN 1 END) AS conformes
            FROM iris_norm
        """
    },
]


def _task_id(metrique: str) -> str:
    ascii_name = unicodedata.normalize("NFKD", metrique).encode("ascii", "ignore").decode()
    return f"eval_{ascii_name}"


def make_eval_task(rule: dict):
    tid = _task_id(rule["metrique"])

    @task(task_id=tid)
    def _evaluate():
        log = get_logger()
        run_id = get_current_context()["run_id"]
        log.info("=== Évaluation '%s' | task_id=%s | run_id=%s ===", rule["metrique"], tid, run_id)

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
        statut, message = "OK", ""

        try:
            conn = duckdb.connect(":memory:")
            try:
                with step(log, "attach staging sources (read-only)"):
                    for t in SOURCES:
                        conn.execute(f"ATTACH '{STAGING_DIR}/{t}.duckdb' AS db_{t} (READ_ONLY)")
                        conn.execute(f"CREATE VIEW {t} AS SELECT * FROM db_{t}.{t}")

                with step(log, "execute rule SQL"):
                    log.info("SQL: %s", " ".join(rule["sql"].split()))
                    total, conformes = conn.execute(rule["sql"]).fetchone()
                    log.info("Résultat brut: total=%s conformes=%s", total, conformes)
            finally:
                conn.close()

            record["total_lignes"], record["total_conformes"] = total, conformes

            with step(log, "compute score"):
                if total == 0:
                    raise ValueError("Table source vide, évaluation impossible")
                record["resultat"] = (conformes / total) * 100.0
                log.info("Score = %d/%d = %.1f %% (%d non conforme(s))",
                         conformes, total, record["resultat"], total - conformes)

            with step(log, "check threshold", seuil=rule.get("seuil")):
                seuil = rule.get("seuil")
                if seuil is None:
                    log.info("Aucun seuil défini, contrôle ignoré")
                elif record["resultat"] < seuil:
                    statut = "ANOMALIE"
                    message = f"{total - conformes} doublon(s) / ambiguïté(s) (Score < {seuil}%)"
                    log.warning("Seuil non atteint : %s", message)
                else:
                    log.info("Seuil atteint (%.1f %% >= %s %%)", record["resultat"], seuil)

        except Exception as e:
            log.error("Évaluation '%s' échouée : %s", rule["metrique"], e)
            write_eval_log(run_id, tid, record, "ERREUR", str(e))
            # On n'élève pas d'exception pour permettre la journalisation dans l'Excel
            statut = "ERREUR"
            message = str(e)

        write_eval_log(run_id, tid, record, statut, message)
        log.info("=== Évaluation '%s' terminée avec statut %s ===", rule["metrique"], statut)

    return _evaluate()


@dag(
    start_date=datetime(2026, 11, 2),
    schedule=None,
    catchup=False,
    tags=['M2_DataScale', 'Qualité', 'Unicité', 'Excel']
)
def dag_evaluation_unicite():

    @task(trigger_rule="all_done")
    def export_excel_and_check():
        log = get_logger()
        run_id = get_current_context()["run_id"]
        log.info("=== Contrôle final d'unicité & export Excel | run_id=%s ===", run_id)

        statuts = read_run_statuts(run_id)

        details_audit = []
        audit_files = glob.glob(os.path.join(PATH_AUDIT_DIR, "*.duckdb"))
        
        for fpath in audit_files:
            try:
                conn = duckdb.connect(fpath, read_only=True)
                df_eval = conn.execute(
                    "SELECT metrique, total_lignes, total_conformes, resultat, statut, message FROM Evaluation WHERE run_id = ?",
                    [run_id]
                ).df()
                conn.close()
                
                for _, row in df_eval.iterrows():
                    res_val = round(float(row["resultat"]), 1) if row["resultat"] is not None else 0.0
                    statut_affiche = "OK" if res_val >= 100.0 else "ANOMALIE"
                    details_audit.append({
                        "metrique": row["metrique"],
                        "total_lignes": row["total_lignes"],
                        "total_conformes": row["total_conformes"],
                        "pourcentage": res_val,
                        "statut": statut_affiche,
                        "message": row["message"] if statut_affiche == "ANOMALIE" else "Conforme"
                    })
            except Exception as err:
                log.warning("Impossible de lire %s : %s", fpath, err)

        metriques_traitees = {d["metrique"] for d in details_audit}
        for metrique, statut in statuts.items():
            if metrique not in metriques_traitees:
                details_audit.append({
                    "metrique": metrique,
                    "total_lignes": "N/A",
                    "total_conformes": "N/A",
                    "pourcentage": 100.0 if statut == "OK" else 0.0,
                    "statut": statut if statut in ["OK", "ANOMALIE"] else "ANOMALIE",
                    "message": "N/A"
                })

        details_audit = sorted(details_audit, key=lambda x: x["metrique"])

        os.makedirs(PATH_OUTPUT_DIR, exist_ok=True)
        headers = ["Date_Execution", "DAG_ID", "Metrique", "Total_Lignes", "Total_Conformes", "Score_%", "Statut", "Details"]

        if not os.path.exists(PATH_EXCEL):
            wb = openpyxl.Workbook()
            ws = wb.active
            ws.title = "Historique_Unicite"
            ws.append(headers)
        else:
            wb = openpyxl.load_workbook(PATH_EXCEL)
            if "Historique_Unicite" in wb.sheetnames:
                ws = wb["Historique_Unicite"]
            else:
                ws = wb.create_sheet("Historique_Unicite")
                ws.append(headers)

        date_now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        for d in details_audit:
            ws.append([
                date_now,
                "dag_evaluation_unicite",
                d["metrique"],
                d["total_lignes"],
                d["total_conformes"],
                f"{d['pourcentage']:.1f}%" if isinstance(d['pourcentage'], (int, float)) else d['pourcentage'],
                d["statut"],
                d["message"]
            ])

        wb.save(PATH_EXCEL)
        log.info("Historique Excel mis à jour dans : %s", PATH_EXCEL)

        anomalies = [d for d in details_audit if d["statut"] != "OK"]
        if anomalies:
            log.warning("Audit terminé avec %d anomalie(s) consignée(s) dans l'Excel.", len(anomalies))
        else:
            log.info("Toutes les évaluations d'unicité sont strictement OK (100%)")

    load_tasks = [make_loader(t) for t in SOURCES]
    eval_tasks = [make_eval_task(r) for r in RULES_UNICITE]
    check = export_excel_and_check()

    for t in eval_tasks:
        load_tasks >> t
        t >> check


unicite_dag = dag_evaluation_unicite()