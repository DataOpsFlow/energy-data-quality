import uuid
from datetime import datetime

import duckdb

from airflow.decorators import dag, task

# Configuration globale
DUCKDB_PATH = '/opt/airflow/data/staging_datascale.duckdb'


@dag(
    start_date=datetime(2026, 11, 2),
    schedule_interval=None,
    catchup=False,
    tags=['M2_DataScale', 'Qualité', 'Cohérence']
)
def dag_evaluation_coherence():

    # ==========================================
    # PHASE 1 : EXTRACTION ET STAGING (DUCKDB)
    # ==========================================

    @task
    def load_consommation_paris():
        conn = duckdb.connect(DUCKDB_PATH)
        # Remplace par le chemin réel de ton fichier source S1 (Consommation)
        conn.execute(
            "CREATE OR REPLACE TABLE conso_paris AS SELECT * FROM read_csv_auto('/opt/airflow/data/conso_paris.csv')")
        conn.close()

    @task
    def load_consommation_evry():
        conn = duckdb.connect(DUCKDB_PATH)
        conn.execute(
            "CREATE OR REPLACE TABLE conso_evry AS SELECT * FROM read_csv_auto('/opt/airflow/data/conso_evry.csv')")
        conn.close()

    @task
    def load_population_paris():
        conn = duckdb.connect(DUCKDB_PATH)
        conn.execute(
            "CREATE OR REPLACE TABLE pop_paris AS SELECT * FROM read_csv_auto('/opt/airflow/data/pop_paris.csv')")
        conn.close()

    @task
    def load_population_evry():
        conn = duckdb.connect(DUCKDB_PATH)
        conn.execute(
            "CREATE OR REPLACE TABLE pop_evry AS SELECT * FROM read_csv_auto('/opt/airflow/data/pop_evry.csv')")
        conn.close()

    @task
    def load_csp():
        conn = duckdb.connect(DUCKDB_PATH)
        conn.execute(
            "CREATE OR REPLACE TABLE ref_csp AS SELECT * FROM read_csv_auto('/opt/airflow/data/csp.csv')")
        conn.close()

    @task
    def load_iris():
        conn = duckdb.connect(DUCKDB_PATH)
        conn.execute(
            "CREATE OR REPLACE TABLE ref_iris AS SELECT * FROM read_csv_auto('/opt/airflow/data/iris.csv')")
        conn.close()

    # ==========================================
    # PHASE 2 & 3 : DÉFINITION ET EXÉCUTION DES RÈGLES
    # ==========================================

    @task
    def run_coherence_evaluations(*args):
        """
        Exécute toutes les règles de cohérence (Intra et Inter-tables) 
        et génère les métriques pour le méta-modèle.
        """
        # Définition de toutes les règles identifiées
        rules = [
            # --- PHASE 2 : Cohérence Interne (Intra-table) ---
            {
                "metrique": "Positivité_Energie_Paris",
                "source": "conso_paris", "attribut": "NB_KW_Jour", "ref_source": None, "ref_attribut": None,
                "sql": "SELECT COUNT(*) as total, COUNT(CASE WHEN NB_KW_Jour >= 0 THEN 1 END) as conformes FROM conso_paris"
            },
            {
                "metrique": "Format_Code_Postal_Evry",
                "source": "conso_evry", "attribut": "Code_Postal", "ref_source": None, "ref_attribut": None,
                "sql": "SELECT COUNT(*) as total, COUNT(CASE WHEN CAST(Code_Postal AS VARCHAR) LIKE '91%' AND LENGTH(CAST(Code_Postal AS VARCHAR)) = 5 THEN 1 END) as conformes FROM conso_evry"
            },
            {
                "metrique": "Hierarchie_Salaires_CSP",
                "source": "ref_csp", "attribut": "Salair_Moy", "ref_source": None, "ref_attribut": None,
                "sql": "SELECT COUNT(*) as total, COUNT(CASE WHEN Salaire_Min <= Salair_Moy AND Salair_Moy <= Salaire_Max THEN 1 END) as conformes FROM ref_csp"
            },
            {
                "metrique": "Logique_ID_Adr_Paris",
                "source": "conso_paris", "attribut": "ID_Adr", "ref_source": None, "ref_attribut": None,
                "sql": "SELECT COUNT(*) as total, COUNT(CASE WHEN ID_Adr = CAST(N AS VARCHAR) || SUBSTRING(Nom_Rue, 1, 2) THEN 1 END) as conformes FROM conso_paris"
            },

            # --- PHASE 3 : Cohérence Inter-tables (Intégrité Référentielle) ---
            {
                "metrique": "Integrite_Pop_Evry_Vers_CSP",
                "source": "pop_evry", "attribut": "CSP", "ref_source": "ref_csp", "ref_attribut": "ID_CSP",
                "sql": "SELECT COUNT(*) as total, COUNT(CASE WHEN CAST(CSP AS INTEGER) IN (SELECT ID_CSP FROM ref_csp) THEN 1 END) as conformes FROM pop_evry"
            },
            {
                "metrique": "Integrite_Conso_Paris_Vers_IRIS",
                "source": "conso_paris", "attribut": "Nom_Rue", "ref_source": "ref_iris", "ref_attribut": "ID_Rue",
                "sql": "SELECT COUNT(*) as total, COUNT(CASE WHEN UPPER(Nom_Rue) IN (SELECT UPPER(ID_Rue) FROM ref_iris) THEN 1 END) as conformes FROM conso_paris"
            }
        ]

        conn = duckdb.connect(DUCKDB_PATH)
        results = []

        for rule in rules:
            try:
                res = conn.execute(rule["sql"]).fetchone()
                total_lignes = res[0]
                total_conformes = res[1]
                resultat = (total_conformes / total_lignes) * \
                    100 if total_lignes > 0 else 0

                # Génération de l'ID d'évaluation unique
                eval_id = str(uuid.uuid4())

                results.append({
                    "eval_id": eval_id,
                    "metrique": rule["metrique"],
                    "total_lignes": total_lignes,
                    "total_conformes": total_conformes,
                    "resultat": resultat,
                    "source": rule["source"],
                    "attribut": rule["attribut"],
                    "ref_source": rule["ref_source"],
                    "ref_attribut": rule["ref_attribut"]
                })
            except Exception as e:
                print(
                    f"Erreur lors de l'exécution de la règle {rule['metrique']}: {e}")

        conn.close()
        return results

    # ==========================================
    # PHASE 4 : ALIMENTATION DU MÉTA-MODÈLE
    # ==========================================

    @task
    def log_to_meta_model(evaluation_results):
        """
        Insère les résultats dans les tables 'Evaluation' et 'Objet_evalué'
        (Simulé ici par un affichage/log, à remplacer par un INSERT SQL vers ta base de métadonnées)
        """
        evaluations_table = []
        objets_evalues_table = []

        timestamp = datetime.now().isoformat()

        for res in evaluation_results:
            # 1. Construction de l'enregistrement "Evaluation"
            evaluations_table.append({
                "ID": res["eval_id"],
                "facteur": "Coherence",
                "datetime": timestamp,
                "métrique": res["metrique"],
                "resultat": res["resultat"],
                "total_conformes": res["total_conformes"],
                "total_lignes": res["total_lignes"]
            })

            # 2. Construction de l'enregistrement "Objet_evalué" (Réf = False)
            objets_evalues_table.append({
                "Source": res["source"],
                "Attribut": res["attribut"],
                "ID_Evaluation": res["eval_id"],
                "Réf": False
            })

            # 3. Construction de l'enregistrement "Objet_evalué" pour la référence (Réf = True) si applicable
            if res.get("ref_source"):
                objets_evalues_table.append({
                    "Source": res["ref_source"],
                    "Attribut": res["ref_attribut"],
                    "ID_Evaluation": res["eval_id"],
                    "Réf": True
                })

        print(
            f"--- Enregistrement de {len(evaluations_table)} évaluations dans le méta-modèle ---")
        for e in evaluations_table:
            print(f"Evaluation insérée : {e}")

        print(
            f"--- Enregistrement de {len(objets_evalues_table)} objets évalués ---")
        for o in objets_evalues_table:
            print(f"Objet_evalué inséré : {o}")

    # ==========================================
    # DÉFINITION DES DÉPENDANCES DU DAG
    # ==========================================

    # 1. Lancer les chargements en parallèle
    load_tasks = [
        load_consommation_paris(),
        load_consommation_evry(),
        load_population_paris(),
        load_population_evry(),
        load_csp(),
        load_iris()
    ]

    # 2. Exécuter les évaluations une fois le staging terminé
    evaluations = run_coherence_evaluations(load_tasks)

    # 3. Logger les résultats dans le méta-modèle
    log_to_meta_model(evaluations)


# Instanciation du DAG
coherence_dag = dag_evaluation_coherence()
