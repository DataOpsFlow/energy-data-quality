"""Chaîne complète sans Airflow : audit, nettoyage, doublons, cohérence, cibles et livrables.

Usage : python run_local.py
"""
import logging
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "include"))

from dq_energie import pipeline  # noqa: E402
from dq_energie.config import STAGING_DIR  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s – %(message)s")

staging = STAGING_DIR / "local"
shutil.rmtree(staging, ignore_errors=True)

pipeline.extraire(staging)
pipeline.evaluer(staging, "brut")
for table in ("CSP", "IRIS", "Consommation_Paris", "Consommation_Evry", "Population_Paris", "Population_Evry"):
    pipeline.nettoyer_table(staging, table)
pipeline.evaluer(staging, "propre")
pipeline.rattacher(staging)
pipeline.dedoublonner(staging)
pipeline.calculer_cibles(staging)
pipeline.auditer_cibles(staging)
pipeline.evaluer_coherence(staging)
pipeline.sensibilite(staging)
print(pipeline.controler_seuils(staging))
print(pipeline.exporter(staging))
print(pipeline.generer_rapport(staging))
