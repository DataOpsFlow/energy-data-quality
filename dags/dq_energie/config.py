"""Paramètres et référentiels du pipeline qualité – consommation énergétique."""
import os
from dataclasses import dataclass, replace
from pathlib import Path

# Chemins du conteneur Airflow (voir docker-compose.yml) ; seeds/Donnees.ods = copie de PROJET_DATA/INPUT/Donnees.ods
INPUT_FILE = Path(os.environ.get("DQ_INPUT_FILE", "/opt/airflow/seeds/Donnees.ods"))
OUTPUT_DIR = Path(os.environ.get("DQ_OUTPUT_DIR", "/opt/airflow/data/output"))
STAGING_DIR = Path(os.environ.get("DQ_STAGING_DIR", "/opt/airflow/data/staging/dq_energie"))

# Schéma des sources tel que défini dans le sujet (S1 à S4)
SCHEMA_ATTENDU = {
    "Consommation_Paris": ["ID_Adr", "N", "Nom_Rue", "Code_Postal", "NB_KW_Jour"],
    "Consommation_Evry": ["ID_Adr", "N", "Nom_Rue", "Code_Postal", "NB_KW_Jour"],
    "Population_Paris": ["ID_Personne", "Nom", "Prénom", "Adresse", "CSP"],
    "Population_Evry": ["ID_Personne", "Nom", "Prénom", "Adresse", "CSP"],
    "CSP": ["ID_CSP", "Desc", "Salaire_Moyen", "Salaire_Min", "Salaire_Max"],
    "IRIS": ["ID_Rue", "ID_Ville", "ID_IRIS"],
}
TABLES = list(SCHEMA_ATTENDU)

IDENTIFIANTS = {
    "Consommation_Paris": "ID_Adr",
    "Consommation_Evry": "ID_Adr",
    "Population_Paris": "ID_Personne",
    "Population_Evry": "ID_Personne",
    "CSP": "ID_CSP",
    "IRIS": "ID_Rue",
}

VILLE_TABLE = {
    "Consommation_Paris": "Paris",
    "Consommation_Evry": "Evry-Courcouronnes",
    "Population_Paris": "Paris",
    "Population_Evry": "Evry-Courcouronnes",
}

# Codes postaux valides par commune (La Poste)
CP_VILLE = {
    "Paris": {f"750{i:02d}" for i in range(1, 21)} | {"75116"},
    "Evry-Courcouronnes": {"91000", "91080"},
}

# Valeurs attendues (GQM) : seuils d'acceptation des facteurs de qualité
SEUIL_COMPLETUDE = 0.95
SEUIL_CONFORMITE = 0.98

# Consommations usuelles d'un logement (INPUT/ANALYSE_PERSO/analyse.md) :
#   sans chauffage électrique 6-9 kWh/j, eau chaude électrique 9-12, tout électrique 20-40,
#   tout électrique en hiver > 50, en été 8-10.
# NB_KW_Jour est une énergie journalière : l'unité réelle est le kWh/jour (et non le kW).
PLAGE_KWH_JOUR = (1.0, 60.0)          # bornes de plausibilité : hors plage = aberrant, exclu
PLAGE_USUELLE_KWH_JOUR = (6.0, 40.0)  # plage usuelle : hors plage = signalé, conservé
# Plages annuelles correspondantes (kWh/an), appliquées aux objets cibles
PLAGE_KWH_AN = (PLAGE_KWH_JOUR[0] * 365, PLAGE_KWH_JOUR[1] * 365)   # 365 – 21 900
PLAGE_USUELLE_KWH_AN = (2200.0, 15000.0)                             # logement : 2 200 – 15 000
MIN_OBSERVATIONS_CIBLE = 2   # en dessous, une moyenne cible est jugée non représentative
PROFILS_LOGEMENT = [                  # (borne haute exclue, libellé)
    (6.0, "Sous les profils usuels (< 6 kWh/j)"),
    (9.0, "Sans chauffage électrique (6-9 kWh/j)"),
    (12.0, "Eau chaude électrique (9-12 kWh/j)"),
    (20.0, "Entre profils (12-20 kWh/j)"),
    (40.0, "Tout électrique (20-40 kWh/j)"),
    (60.0, "Tout électrique, pic hivernal (40-60 kWh/j)"),
]
JOURS_PAR_AN = 365

# Nomenclature PCS 2020 (INSEE) – groupes socioprofessionnels
LIBELLES_PCS = {
    1: "Agriculteurs exploitants / agricultrices exploitantes",
    2: "Artisans / artisanes, commerçants / commerçantes et chefs / cheffes d'entreprise",
    3: "Cadres et professions intellectuelles supérieures",
    4: "Professions intermédiaires",
    5: "Employés / employées",
    6: "Ouvriers / ouvrières",
    7: "Retraités / retraitées",
    8: "Autres personnes sans activité professionnelle",
}
CODES_CSP_S3 = {1, 2, 3, 4, 5, 6}

# Transcodage des libellés libres (Population_Paris) vers ID_CSP (clé normalisée -> code)
CSP_TEXTE_VERS_ID = {
    "AGRICULTEUR": 1, "AGRICULTRICE": 1, "AGRICULTEURS EXPLOITANTS": 1,
    "ARTISAN": 2, "COMMERCANT": 2, "COMMERCANT / ARTISAN": 2, "ARTISAN / COMMERCANT": 2,
    "CHEF D'ENTREPRISE": 2,
    "CADRE": 3, "CADRES": 3, "CADRES ET PROFESSIONS INTELLECTUELLES SUPERIEURES": 3,
    "PROFESSION INTERMEDIAIRE": 4, "PROFESSIONS INTERMEDIAIRES": 4,
    "EMPLOYE": 5, "EMPLOYEE": 5, "EMPLOYES": 5,
    "OUVRIER": 6, "OUVRIERE": 6, "OUVRIERS": 6,
}
# Libellés reconnus mais absents du référentiel S3 (groupes PCS 7 et 8)
CSP_HORS_S3 = {
    "RETRAITE": 7, "RETRAITEE": 7, "RETRAITES": 7,
    "ETUDIANT": 8, "ETUDIANTE": 8, "SANS EMPLOI": 8, "CHOMEUR": 8,
}

# Arrondissement (code postal) des IRIS parisiens – référentiel INSEE, permet de lever
# l'ambiguïté d'une rue traversant plusieurs IRIS (ex. rue Broca : 5e et 13e).
CP_IRIS_PARIS = {
    "HOPITAL SAINT LOUIS 3": "75010",
    "PERE LACHAISE 1": "75020",
    "CLIGNANCOURT 1": "75018",
    "SAINT GEORGES 7": "75009",
    "CROULEBARBE 7": "75013",
    "VAL DE GRACE 1": "75005",
}


@dataclass(frozen=True)
class Parametres:
    """Hypothèses de traitement, modifiables pour l'analyse de sensibilité."""
    facteur_unite_paris: float = 0.001   # H3 : NB_KW_Jour Paris exprimé en Wh/jour (et non kWh/jour)
    exclure_aberrants: bool = True       # valeurs hors PLAGE_KWH_JOUR exclues des agrégats
    apparier_bis: bool = False           # "2bis" rattaché au n°2 si l'adresse bis n'existe pas
    imputer_salaire: bool = True         # Salaire_Moyen manquant estimé depuis Salaire_Max
    eliminer_doublons: bool = True       # doublons inter-sources retirés des moyennes par CSP

    def avec(self, **kw):
        return replace(self, **kw)


PARAMETRES_DEFAUT = Parametres()
