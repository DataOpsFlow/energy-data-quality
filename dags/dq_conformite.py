"""DAG autonome : audit de la conformité des sources S1-S4 (seeds/Donnees.ods, copie de PROJET_DATA/INPUT/Donnees.ods) et des tables cibles.

extraire ─► mesurer_conformite_brut ─► nettoyer_sources ─┬─► mesurer_conformite_propre ─► controler_seuil_conformite ──────────────┬─► exporter_conformite
                                                        └─► rattacher_sources ─► dedoublonner ─► calculer_cibles ─► mesurer_conformite_cibles ─┘

Taux_validite = (nombre de valeurs conformes / nombre de valeurs non nulles contrôlées) x 100.
Chaque règle est qualifiée, pour distinguer les erreurs réelles des différences de représentation :
- anomalie confirmée : compte dans le taux de conformité ;
- à valider et convention du groupe : mesurées règle par règle, hors du taux de conformité ;
- différence de représentation et contrôle hors définition : mesurés à part, sans être des erreurs.
Le métamodèle reçoit une évaluation par objet et par règle, pour ne pas mélanger les taux.
Livrable : data/output/CONFORMITE.ods, limité aux feuilles Evaluation et Objet_evalue. Chaque exécution y ajoute ses mesures.
Ce DAG ne dépend d'aucun autre DAG.
"""
import re
from datetime import datetime, timedelta

from airflow.sdk import dag, get_current_context, task

from dq_energie import pipeline
from dq_energie.config import STAGING_DIR


def _staging():
    ctx = get_current_context()
    return STAGING_DIR / ctx["dag"].dag_id / re.sub(r"[^A-Za-z0-9_.-]", "_", ctx["run_id"])


@dag(
    dag_id="dq_conformite",
    description="Audit de la conformité des sources S1-S4 et des cibles, avant et après nettoyage",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "data-quality", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["qualité", "énergie", "conformité", "M2-DataScale"],
    doc_md=__doc__,
)
def dq_conformite():

    @task
    def extraire():
        return pipeline.extraire(_staging())

    @task
    def mesurer_conformite_brut():
        return pipeline.evaluer_conformite(_staging(), "brut")

    @task
    def nettoyer_sources():
        return pipeline.nettoyer_sources(_staging())

    @task
    def mesurer_conformite_propre():
        return pipeline.evaluer_conformite(_staging(), "propre")

    @task
    def controler_seuil_conformite():
        return pipeline.controler_seuil_conformite(_staging())

    @task
    def rattacher_sources():
        return pipeline.rattacher(_staging())

    @task
    def dedoublonner():
        return pipeline.dedoublonner(_staging())

    @task
    def calculer_cibles():
        return pipeline.calculer_cibles(_staging())

    @task
    def mesurer_conformite_cibles():
        return pipeline.mesurer_conformite_cibles(_staging())

    @task
    def exporter_conformite():
        return pipeline.exporter_conformite(_staging())

    ext, brut, propres = extraire(), mesurer_conformite_brut(), nettoyer_sources()
    propre, seuil = mesurer_conformite_propre(), controler_seuil_conformite()
    rattachement, doublons, cibles = rattacher_sources(), dedoublonner(), calculer_cibles()
    mesure_cibles, export = mesurer_conformite_cibles(), exporter_conformite()

    # La mesure brute précède le nettoyage : l'ordre des datetime suit l'amélioration de la qualité
    ext >> brut >> propres
    propres >> propre >> seuil
    propres >> rattachement >> doublons >> cibles >> mesure_cibles
    [seuil, mesure_cibles] >> export


dq_conformite()
