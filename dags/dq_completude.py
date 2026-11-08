"""DAG autonome : audit de la complétude des sources S1-S4 (seeds/Donnees.ods, copie de PROJET_DATA/INPUT/Donnees.ods) et des tables cibles.

extraire ─► mesurer_completude_brut ─► nettoyer_sources ─┬─► mesurer_completude_propre ─► controler_seuil_completude ──────────────┬─► exporter_completude
                                                        └─► rattacher_sources ─► dedoublonner ─► calculer_cibles ─► mesurer_completude_cibles ─┘

Taux_completude = (nombre de valeurs renseignées / nombre de valeurs attendues) x 100.
Niveaux : attribut, enregistrement, relation, inter-sources et tables cibles.
Une valeur manquante n'est jamais remplacée par zéro : elle est retrouvée, estimée avec trace, ou signalée.
Livrable : data/output/COMPLETUDE.ods, limité aux feuilles Evaluation et Objet_evalue. Chaque exécution y ajoute ses mesures.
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
    dag_id="dq_completude",
    description="Audit de la complétude des sources S1-S4 et des cibles, avant et après nettoyage",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "data-quality", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["qualité", "énergie", "complétude", "M2-DataScale"],
    doc_md=__doc__,
)
def dq_completude():

    @task
    def extraire():
        return pipeline.extraire(_staging())

    @task
    def mesurer_completude_brut():
        return pipeline.evaluer_completude(_staging(), "brut")

    @task
    def nettoyer_sources():
        return pipeline.nettoyer_sources(_staging())

    @task
    def mesurer_completude_propre():
        return pipeline.evaluer_completude(_staging(), "propre")

    @task
    def controler_seuil_completude():
        return pipeline.controler_seuil_completude(_staging())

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
    def mesurer_completude_cibles():
        return pipeline.mesurer_completude_cibles(_staging())

    @task
    def exporter_completude():
        return pipeline.exporter_completude(_staging())

    ext, brut, propres = extraire(), mesurer_completude_brut(), nettoyer_sources()
    propre, seuil = mesurer_completude_propre(), controler_seuil_completude()
    rattachement, doublons, cibles = rattacher_sources(), dedoublonner(), calculer_cibles()
    mesure_cibles, export = mesurer_completude_cibles(), exporter_completude()

    # La mesure brute précède le nettoyage : l'ordre des datetime suit l'amélioration de la qualité
    ext >> brut >> propres
    propres >> propre >> seuil
    propres >> rattachement >> doublons >> cibles >> mesure_cibles
    [seuil, mesure_cibles] >> export


dq_completude()
