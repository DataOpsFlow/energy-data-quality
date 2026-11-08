"""Fonctions de normalisation textuelle et d'analyse d'adresses."""
import re
import unicodedata

import numpy as np
import pandas as pd

VALEURS_NULLES = {"", "NA", "N/A", "NULL", "NONE", "NAN", "-", "?"}

TYPES_VOIE = {
    "RUE": "rue", "BOULEVARD": "boulevard", "BD": "boulevard", "AVENUE": "avenue",
    "AV": "avenue", "ALLEE": "allée", "PLACE": "place", "SQUARE": "square",
    "IMPASSE": "impasse", "QUAI": "quai", "CHEMIN": "chemin", "PASSAGE": "passage",
    "COURS": "cours",
}

RE_ADRESSE = re.compile(
    r"^\s*(?P<ville>[^,]+?)\s*,\s*(?:(?P<cp>\d{5})\s*,\s*)?"
    r"(?P<num>\d+)\s*(?P<ext>bis|ter|quater)?\s+(?P<voie>.+?)\s*$",
    re.IGNORECASE,
)


def est_vide(v):
    if v is None:
        return True
    try:
        if pd.isna(v):
            return True
    except (TypeError, ValueError):
        pass
    return isinstance(v, str) and v.strip().upper() in VALEURS_NULLES


def est_numerique(v):
    if isinstance(v, (bool, np.bool_)) or est_vide(v):
        return False
    return isinstance(v, (int, float, np.integer, np.floating))


def est_entier(v):
    return est_numerique(v) and float(v).is_integer()


def texte(v):
    """Représentation texte d'une valeur (75005.0 -> '75005')."""
    if est_vide(v):
        return None
    if est_entier(v):
        return str(int(v))
    return str(v)


def sans_accents(s):
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))


def nettoie_espaces(v):
    if not isinstance(v, str):
        return v
    return re.sub(r"\s+", " ", v).strip()


def cle(v):
    """Clé de comparaison : majuscules, sans accents, tirets et espaces normalisés."""
    if est_vide(v):
        return None
    s = sans_accents(str(v)).upper().replace("-", " ")
    return re.sub(r"\s+", " ", s).strip()


def decoupe_voie(nom):
    """'BOULEVARD AGUADO' -> ('boulevard', 'AGUADO') ; 'BROCA' -> (None, 'BROCA')."""
    k = cle(nom)
    if k is None:
        return None, None
    premier, _, reste = k.partition(" ")
    if premier in TYPES_VOIE and reste:
        return TYPES_VOIE[premier], reste
    return None, k


def parse_adresse(v):
    if est_vide(v):
        return None
    m = RE_ADRESSE.match(str(v))
    if not m:
        return None
    type_voie, rue_cle = decoupe_voie(m["voie"])
    libelle = nettoie_espaces(m["voie"])
    if type_voie:
        libelle = libelle.split(" ", 1)[1]
    return {
        "ville": m["ville"].strip(),
        "cp": m["cp"],
        "num": int(m["num"]),
        "ext": m["ext"].lower() if m["ext"] else None,
        "type_voie": type_voie,
        "voie": libelle,
        "rue_cle": rue_cle,
    }


def nombre(v):
    """'16 800' -> 16800 ; renvoie None si non interprétable."""
    if est_vide(v):
        return None
    if est_numerique(v):
        return float(v)
    s = re.sub(r"[\s  ]", "", str(v)).replace(",", ".")
    try:
        return float(s)
    except ValueError:
        return None
