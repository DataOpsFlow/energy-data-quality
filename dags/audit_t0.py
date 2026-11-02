import json
import logging
import os
from datetime import datetime

import duckdb

from airflow.decorators import dag, task

# Instanciation du logger dédié aux tâches Airflow
logger = logging.getLogger("airflow.task")


@dag(
    dag_id="audit_t0_qualite_donnees",
    schedule=None,
    start_date=datetime(2026, 10, 1),
    catchup=False,
    tags=["audit", "qualite-donnees"],
)
def audit_t0_qualite_donnees():

    @task
    def calculate_s1_consommation_metrics():
        logger.info("Début de l'analyse de la table s1_consommation.")

        try:
            logger.info("Connexion à DuckDB (in-memory)...")
            con = duckdb.connect()

            file_path = '/opt/airflow/data/raw/s1_consommation.csv'
            logger.info(
                f"Préparation de la requête sur le fichier : {file_path}")

            query = f"""
            SELECT 
                COUNT(*) AS total_lignes,
                COUNT(NB_KW_Jour) AS valeurs_valides,
                (COUNT(NB_KW_Jour) * 100.0 / COUNT(*)) AS score_pct
            FROM read_csv_auto('{file_path}')
            """

            logger.info("Exécution de la requête DuckDB en cours...")
            result = con.execute(query).fetchone()

            logger.info(f"Requête terminée. Résultat brut : {result}")

            return {
                "total_lignes": result[0],
                "valeurs_valides": result[1],
                "score_pct": result[2]
            }

        except Exception as e:
            logger.error(
                f"Une erreur est survenue lors de l'exécution DuckDB : {str(e)}")
            raise  # On lève l'exception pour que la tâche passe en statut 'Failed' dans Airflow

    @task
    def save_audit_completude(metrics_data):
        logger.info("Début de la génération du rapport d'audit.")

        metrics = {
            "table": "s1_consommation",
            "metrique": "Completude",
            "colonne": "NB_KW_Jour",
            "description": "Mesure de la complétude des données de consommation",
            "total_lignes": metrics_data["total_lignes"],
            "valeurs_valides": metrics_data["valeurs_valides"],
            "score_pct": round(metrics_data["score_pct"], 2)
        }

        audit_dir = '/opt/airflow/data/audits'
        audit_file = f"{audit_dir}/audit_t0_s1_consommation.json"

        logger.info(
            f"Vérification de l'existence du dossier de destination : {audit_dir}")
        os.makedirs(audit_dir, exist_ok=True)

        try:
            logger.info(f"Écriture du fichier JSON vers : {audit_file}")
            with open(audit_file, 'w') as f:
                json.dump(metrics, f, indent=4)

            logger.info("Sauvegarde terminée avec succès.")
            logger.info(f"Aperçu des données sauvegardées : {metrics}")

        except Exception as e:
            logger.error(
                f"Impossible de sauvegarder le fichier JSON : {str(e)}")
            raise

        return metrics

    # Construction du graphe
    computed_metrics = calculate_s1_consommation_metrics()
    save_audit_completude(computed_metrics)


audit_t0_qualite_donnees()
