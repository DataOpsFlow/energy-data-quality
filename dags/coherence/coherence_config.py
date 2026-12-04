"""Configuration for the inter-source coherence pipeline."""

from __future__ import annotations

import os
from pathlib import Path

DATA_DIR = Path(os.environ.get("DQ_COHERENCE_DATA_DIR", "/opt/airflow/data"))
OUTPUT_DIR = DATA_DIR / "output" / "coherence"
RAW_DIR = DATA_DIR / "raw"
STAGING_DIR = DATA_DIR / "staging" / "dq_coherence_inter_sources"
CLEANED_DIR = OUTPUT_DIR / "cleaned"
BRIDGES_DIR = OUTPUT_DIR / "mappings"
REJECTS_DIR = OUTPUT_DIR / "rejected"
METRICS_DIR = OUTPUT_DIR / "metrics"
AUDIT_DIR = OUTPUT_DIR / "audit"

TABLE_FILES = {
    "consommation_paris": "consommation_paris.csv",
    "consommation_evry": "consommation_evry.csv",
    "population_paris": "population_paris.csv",
    "population_evry": "population_evry.csv",
    "iris": "iris.csv",
    "csp": "csp.csv",
}

REQUIRED_COLUMNS = {
    "consommation_paris": {"ID_Adr", "N", "Nom_Rue", "Code_Postal"},
    "consommation_evry": {"ID_Adr", "N", "Nom_Rue", "Code_Postal"},
    "population_paris": {"ID_Personne", "Adresse", "CSP"},
    "population_evry": {"ID_Personne", "Adresse", "CSP"},
    "iris": {"ID_IRIS", "ID_Rue", "ID_Ville"},
    "csp": {"ID_CSP", "Desc"},
}

SOURCE_IDENTIFIERS = {
    "consommation_paris": "ID_Adr",
    "consommation_evry": "ID_Adr",
    "population_paris": "ID_Personne",
    "population_evry": "ID_Personne",
    "iris": "ID_IRIS",
    "csp": "ID_CSP",
}

CITY_BY_TABLE = {
    "consommation_paris": "Paris",
    "population_paris": "Paris",
    "consommation_evry": "Evry-Courcouronnes",
    "population_evry": "Evry-Courcouronnes",
}

COHERENCE_THRESHOLD = 90.0
PARIS_IRIS_POSTAL_CODES = {
    "HOPITAL SAINT LOUIS 3": "75010",
    "PERE LACHAISE 1": "75020",
    "CLIGNANCOURT 1": "75018",
    "SAINT GEORGES 7": "75009",
    "CROULEBARBE 7": "75013",
    "VAL DE GRACE 1": "75005",
}
