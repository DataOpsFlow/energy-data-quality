"""Catalogue des règles de conformité.

Chaque règle renvoie, pour une table, une série alignée sur ses lignes :
True (conforme), False (non conforme) ou None (non contrôlée : valeur absente).
Les valeurs absentes relèvent de la complétude, pas de la conformité.

Chaque règle appartient à une dimension (voir Définitions Complétude et Conformité.rtf) :
- correction syntaxique : la valeur correspond à son domaine de définition ;
- cohérence syntaxique : les représentations ou les schémas concordent entre sources ;
- contrôle complémentaire : hors de la définition, donc exclu du taux de conformité.

Chaque règle porte aussi une qualification (prd.md), qui distingue les erreurs réelles des
différences de représentation : seules les anomalies confirmées entrent dans le taux de conformité.
"""
import re
from dataclasses import dataclass
from difflib import SequenceMatcher
from typing import Callable

import pandas as pd

from .config import (CODES_CSP_S3, CP_VILLE, CSP_HORS_S3, CSP_TEXTE_VERS_ID, LIBELLES_PCS, PLAGE_KWH_JOUR,
                     PLAGE_USUELLE_KWH_JOUR, SCHEMA_ATTENDU)
from .normalisation import (sans_accents, cle, decoupe_voie, est_entier, est_numerique, est_vide, nombre, parse_adresse,
                            texte, TYPES_VOIE)


CORRECTION = "Correction syntaxique"
COHERENCE = "Cohérence syntaxique"
COMPLEMENTAIRE = "Contrôle complémentaire"

CONFIRMEE = "Anomalie confirmée"
A_VALIDER = "À valider"
CONVENTION = "Convention du groupe"
REPRESENTATION = "Différence de représentation"
HORS_DEFINITION = "Hors définition"
QUALIFICATIONS_METAMODELE = (CONFIRMEE, A_VALIDER, CONVENTION)

REGLES_A_VALIDER = {"PP10", "PE10", "CP03"}
REGLES_CONVENTION = {"CP06", "CE06", "PP04", "PP05", "PE04", "PE05", "PP06", "PE06", "PP11", "PE11", "CS03", "CS04", "IR01", "IR03"}
REGLES_REPRESENTATION = {"CP07", "CE07", "PP07", "PE07", "PP09", "PE09", "IR04"} | {f"SY{i:02d}" for i in range(7, 15)}

# Catégories qui ne portent ni sur le format, ni sur le type, ni sur la codification
CATEGORIES_COMPLEMENTAIRES = {"Unicité", "Plausibilité", "Cohérence intra-ligne"}
# Règles intra-table dont la référence est la représentation d'une autre source
REGLES_COHERENCE = {"CP07", "CE07", "IR01", "PP09", "PE09"}


@dataclass(frozen=True)
class Regle:
    id: str
    table: str
    attribut: str
    categorie: str
    description: str
    controle: Callable[..., pd.Series]   # controle(df), ou controle(df, tables) si references est renseigné
    severite: str = "majeure"
    references: tuple = ()               # autres tables nécessaires au contrôle
    unite: str = "valeur"                # "valeur" (une ligne) ou "attribut" (une colonne du schéma)

    @property
    def dimension(self):
        if self.id.startswith("SY") or self.id in REGLES_COHERENCE:
            return COHERENCE
        return COMPLEMENTAIRE if self.categorie in CATEGORIES_COMPLEMENTAIRES else CORRECTION

    @property
    def qualification(self):
        if self.categorie in CATEGORIES_COMPLEMENTAIRES:
            return HORS_DEFINITION
        if self.id in REGLES_REPRESENTATION:
            return REPRESENTATION
        if self.id in REGLES_CONVENTION:
            return CONVENTION
        return A_VALIDER if self.id in REGLES_A_VALIDER else CONFIRMEE


def _colonne(df, *noms):
    for n in noms:
        if n in df.columns:
            return df[n]
    return pd.Series([None] * len(df), index=df.index, dtype=object)


def par_valeur(col, predicat, *alias):
    def controle(df):
        return _colonne(df, col, *alias).map(lambda v: None if est_vide(v) else bool(predicat(v))).astype(object)
    return controle


def unique(*cols):
    def controle(df):
        sous = df[list(cols)].map(lambda v: cle(texte(v)))
        dup = sous.duplicated(keep=False)
        vide = sous.isna().any(axis=1)
        return pd.Series([None if v else not d for v, d in zip(vide, dup)], index=df.index, dtype=object)
    return controle


RE_NOM = re.compile(r"[A-ZÀ-ÖØ-Þ][a-zà-öø-ÿ]+(?:[ '-][A-ZÀ-ÖØ-Þa-zà-öø-ÿ][a-zà-öø-ÿ]+)*")
TYPES_VOIE_TXT = "|".join(sorted({t for t in TYPES_VOIE.values()}))


def sans_espace_superflu(v):
    return isinstance(v, str) and v == v.strip() and "  " not in v


def majuscules_sans_accent(v):
    return sans_espace_superflu(v) and v == sans_accents(v).upper()


def format_adresse(ville):
    motif = re.compile(rf"{re.escape(ville)}, \d{{5}}, \d+(?:bis|ter)? (?:{TYPES_VOIE_TXT}) \S.*", re.IGNORECASE)
    return lambda v: bool(motif.fullmatch(str(v).strip()))


def domaine_adresse(ville):
    def pred(v):
        p = parse_adresse(v)
        return p is not None and cle(p["ville"]) == cle(ville) and (p["cp"] is None or p["cp"] in CP_VILLE[ville])
    return pred


def csp_transcodable(v):
    if est_entier(v):
        return int(v) in CODES_CSP_S3
    k = cle(v)
    return k in CSP_TEXTE_VERS_ID or any(k == cle(LIBELLES_PCS[c]) for c in CODES_CSP_S3)


def libelle_officiel(row_id, desc):
    if not est_entier(row_id) or int(row_id) not in LIBELLES_PCS:
        return False
    return desc == LIBELLES_PCS[int(row_id)]


def _id_prefixe_n(df):
    def f(r):
        if est_vide(r["ID_Adr"]) or est_vide(r["N"]):
            return None
        m = re.match(r"(\d+)", str(r["ID_Adr"]))
        return bool(m) and texte(r["N"]) == m.group(1)
    return df.apply(f, axis=1).astype(object)


def codes_rue(df):
    """Code alphabétique de chaque ID_Adr et rue « propriétaire » de chaque code (majoritaire)."""
    code = df["ID_Adr"].astype(str).str.extract(r"^\d+([A-Za-z]+)$")[0]
    tab = pd.DataFrame({"code": code, "rue": df["Nom_Rue"].map(cle)}).dropna()
    proprietaire = tab.groupby("code")["rue"].agg(lambda s: s.value_counts().index[0])
    return code, proprietaire


def _code_rue_univoque(df):
    code, proprietaire = codes_rue(df)
    rues = df["Nom_Rue"].map(cle)
    return pd.Series(
        [None if pd.isna(c) or r is None else proprietaire.get(c) == r for c, r in zip(code, rues)],
        index=df.index, dtype=object,
    )


def _id_construit(df):
    def f(r):
        if est_vide(r["ID_Personne"]) or est_vide(r["Nom"]) or est_vide(r["Prénom"]):
            return None
        return str(r["ID_Personne"]) == str(r["Nom"]).strip()[:3] + str(r["Prénom"]).strip()[:3]
    return df.apply(f, axis=1).astype(object)


def _salaires_ordonnes(df):
    moy = _colonne(df, "Salaire_Moyen", "Salair_Moyen").map(nombre)
    mini = df["Salaire_Min"].map(nombre)
    maxi = df["Salaire_Max"].map(nombre)
    return pd.Series(
        [None if pd.isna(a) or pd.isna(b) or pd.isna(c) else b <= a <= c for a, b, c in zip(moy, mini, maxi)],
        index=df.index, dtype=object,
    )


def _desc_officielle(df):
    return pd.Series(
        [None if est_vide(d) else libelle_officiel(i, d) for i, d in zip(df["ID_CSP"], df["Desc"])],
        index=df.index, dtype=object,
    )


def _libelle_iris(v):
    s = str(v)
    return sans_espace_superflu(s) and s != s.upper() and s != s.lower()


def _rue_iris_univoque(df):
    """Après nettoyage, le code postal de l'IRIS (colonne CP) entre dans la clé de rattachement."""
    cles = df["ID_Rue"].map(cle) + "|" + df["ID_Ville"].map(cle)
    if "CP" in df.columns:
        cles = cles + "|" + df["CP"].map(lambda v: "" if est_vide(v) else texte(v))
    return pd.Series([None if pd.isna(k) else not d for k, d in zip(cles, cles.duplicated(keep=False))],
                     index=df.index, dtype=object)


def famille(v):
    """Famille de représentation d'une valeur : numérique, alphabétique, alphanumérique ou composite."""
    t = texte(v)
    if t is None:
        return None
    s = re.sub(r"[\s'-]", "", t)
    if s.isdigit():
        return "numérique"
    if s.isalpha():
        return "alphabétique"
    return "alphanumérique" if s.isalnum() else "composite"


def meme_famille(col, table_ref, col_ref):
    """La valeur a la même famille de représentation que la majorité de l'attribut de référence."""
    def controle(df, tables):
        attendue = tables[table_ref][col_ref].map(famille).mode().iloc[0]
        return _colonne(df, col).map(lambda v: None if est_vide(v) else famille(v) == attendue).astype(object)
    return controle


def meme_libelle_rue(ville):
    """Le libellé de rue est identique à celui d'IRIS. Une rue absente d'IRIS relève de la complétude."""
    def controle(df, tables):
        iris = tables["IRIS"]
        rues = iris.loc[iris["ID_Ville"].map(cle) == cle(ville), "ID_Rue"]
        libelles, connues = set(rues.map(texte)), {decoupe_voie(v)[1] for v in rues}

        def f(v):
            if est_vide(v) or decoupe_voie(v)[1] not in connues:
                return None
            return texte(v) in libelles
        return _colonne(df, "Nom_Rue").map(f).astype(object)
    return controle


def meme_adresse(table_conso):
    """Adresse identique à ID_Adr, ou à la forme N Nom_Rue Code_Postal de la jointure (exemples-calculs.md)."""
    def controle(df, tables):
        c = tables[table_conso]
        formes = set(c["ID_Adr"].map(texte)) | {
            f"{texte(n)} {texte(r)} {texte(p)}" for n, r, p in zip(c["N"], c["Nom_Rue"], c["Code_Postal"])}
        return _colonne(df, "Adresse").map(lambda v: None if est_vide(v) else texte(v) in formes).astype(object)
    return controle


def schema_conforme(table):
    """Contrôle par attribut : le nom attendu par le sujet existe dans la table."""
    def controle(df):
        attendus = SCHEMA_ATTENDU[table]
        return pd.Series([a in df.columns for a in attendus], index=attendus, dtype=object)
    return controle


def regles_coherence_syntaxique():
    R = [Regle(f"SY{i:02d}", t, "(schéma)", "Schéma", "Noms d'attributs identiques au schéma du sujet",
               schema_conforme(t), unite="attribut") for i, t in enumerate(SCHEMA_ATTENDU, 1)]
    return R + [
        Regle("SY07", "Consommation_Paris", "ID_Adr", "Représentation", "ID_Adr représenté comme dans Consommation_Evry (numérique)",
              meme_famille("ID_Adr", "Consommation_Evry", "ID_Adr"), references=("Consommation_Evry",)),
        Regle("SY08", "Population_Paris", "ID_Personne", "Représentation", "ID_Personne représenté comme dans Population_Evry (alphabétique)",
              meme_famille("ID_Personne", "Population_Evry", "ID_Personne"), references=("Population_Evry",)),
        Regle("SY09", "Consommation_Paris", "Nom_Rue", "Représentation", "Nom_Rue identique à IRIS.ID_Rue pour une rue connue d'IRIS",
              meme_libelle_rue("Paris"), references=("IRIS",)),
        Regle("SY10", "Consommation_Evry", "Nom_Rue", "Représentation", "Nom_Rue identique à IRIS.ID_Rue pour une rue connue d'IRIS",
              meme_libelle_rue("Evry-Courcouronnes"), references=("IRIS",)),
        Regle("SY11", "Consommation_Paris", "Code_Postal", "Représentation", "Code_Postal représenté comme IRIS.ID_Ville, son attribut de jointure",
              meme_famille("Code_Postal", "IRIS", "ID_Ville"), references=("IRIS",)),
        Regle("SY12", "Consommation_Evry", "Code_Postal", "Représentation", "Code_Postal représenté comme IRIS.ID_Ville, son attribut de jointure",
              meme_famille("Code_Postal", "IRIS", "ID_Ville"), references=("IRIS",)),
        Regle("SY13", "Population_Paris", "Adresse", "Représentation", "Adresse représentée comme ID_Adr ou « N Nom_Rue Code_Postal » de Consommation_Paris",
              meme_adresse("Consommation_Paris"), references=("Consommation_Paris",)),
        Regle("SY14", "Population_Evry", "Adresse", "Représentation", "Adresse représentée comme ID_Adr ou « N Nom_Rue Code_Postal » de Consommation_Evry",
              meme_adresse("Consommation_Evry"), references=("Consommation_Evry",)),
    ]


def similarite(a, b):
    return SequenceMatcher(None, cle(a) or "", cle(b) or "").ratio()


def catalogue():
    R = []
    lo, hi = PLAGE_KWH_JOUR
    ulo, uhi = PLAGE_USUELLE_KWH_JOUR

    # --- S1/S2 Consommation -------------------------------------------------
    for table, ville, p in (("Consommation_Paris", "Paris", "CP"), ("Consommation_Evry", "Evry-Courcouronnes", "CE")):
        if ville == "Paris":
            R += [
                Regle(f"{p}01", table, "ID_Adr", "Format", "ID_Adr = numéro + code alphabétique de rue (ex. 20AG)",
                      par_valeur("ID_Adr", lambda v: re.fullmatch(r"\d+[A-Za-z]+", str(v)) is not None)),
                Regle(f"{p}02", table, "ID_Adr", "Cohérence intra-ligne", "Le préfixe numérique d'ID_Adr est égal à N", _id_prefixe_n),
                Regle(f"{p}03", table, "ID_Adr", "Codification", "Un code de rue ne désigne qu'une seule rue (codification univoque)", _code_rue_univoque),
            ]
        else:
            R += [Regle(f"{p}01", table, "ID_Adr", "Format", "ID_Adr = identifiant numérique à 6 chiffres",
                        par_valeur("ID_Adr", lambda v: re.fullmatch(r"\d{6}", texte(v)) is not None))]
        R += [
            Regle(f"{p}04", table, "ID_Adr", "Unicité", "ID_Adr unique dans la table", unique("ID_Adr")),
            Regle(f"{p}05", table, "N", "Type", "N est un entier strictement positif", par_valeur("N", lambda v: est_entier(v) and float(v) > 0)),
            Regle(f"{p}06", table, "Nom_Rue", "Format", "Nom_Rue en majuscules non accentuées, sans espace superflu", par_valeur("Nom_Rue", majuscules_sans_accent)),
            Regle(f"{p}07", table, "Nom_Rue", "Format", "Nom_Rue préfixé par un type de voie (RUE, BOULEVARD…) comme dans les autres sources",
                  par_valeur("Nom_Rue", lambda v: (cle(v) or "").split(" ")[0] in TYPES_VOIE), severite="mineure"),
            Regle(f"{p}08", table, "Code_Postal", "Format", "Code postal sur exactement 5 chiffres",
                  par_valeur("Code_Postal", lambda v: re.fullmatch(r"\d{5}", texte(v)) is not None)),
            Regle(f"{p}09", table, "Code_Postal", "Domaine", f"Code postal appartenant à la commune {ville}",
                  par_valeur("Code_Postal", lambda v, ville=ville: texte(v) in CP_VILLE[ville])),
            Regle(f"{p}10", table, "NB_KW_Jour", "Type", "NB_KW_Jour est numérique", par_valeur("NB_KW_Jour", est_numerique)),
            Regle(f"{p}11", table, "NB_KW_Jour", "Domaine", "NB_KW_Jour strictement positif",
                  par_valeur("NB_KW_Jour", lambda v: est_numerique(v) and float(v) > 0)),
            Regle(f"{p}12", table, "NB_KW_Jour", "Plausibilité", f"NB_KW_Jour entre {lo:g} et {hi:g} kWh/jour (bornes d'un logement)",
                  par_valeur("NB_KW_Jour", lambda v: est_numerique(v) and lo <= float(v) <= hi)),
            Regle(f"{p}14", table, "NB_KW_Jour", "Plausibilité", f"NB_KW_Jour dans la plage usuelle {ulo:g}-{uhi:g} kWh/jour (référentiel ANALYSE_PERSO)",
                  par_valeur("NB_KW_Jour", lambda v: est_numerique(v) and ulo <= float(v) <= uhi), severite="mineure"),
            Regle(f"{p}13", table, "(N, Nom_Rue, Code_Postal)", "Unicité", "Une adresse physique n'a qu'une ligne de consommation",
                  unique("N", "Nom_Rue", "Code_Postal")),
        ]

    # --- S1/S2 Population ---------------------------------------------------
    for table, ville, p in (("Population_Paris", "Paris", "PP"), ("Population_Evry", "Evry-Courcouronnes", "PE")):
        R.append(Regle(f"{p}01", table, "ID_Personne", "Unicité", "ID_Personne unique dans la table", unique("ID_Personne")))
        if ville == "Paris":
            R.append(Regle(f"{p}02", table, "ID_Personne", "Type", "ID_Personne entier strictement positif",
                           par_valeur("ID_Personne", lambda v: est_entier(v) and float(v) > 0)))
        else:
            R += [
                Regle(f"{p}02", table, "ID_Personne", "Format", "ID_Personne = 6 lettres",
                      par_valeur("ID_Personne", lambda v: re.fullmatch(r"[A-Za-zÀ-ÿ]{6}", str(v)) is not None)),
                Regle(f"{p}03", table, "ID_Personne", "Cohérence intra-ligne", "ID_Personne = 3 premières lettres du Nom + 3 du Prénom", _id_construit),
            ]
        R += [
            Regle(f"{p}04", table, "Nom", "Format", "Nom capitalisé, sans espace superflu", par_valeur("Nom", lambda v: isinstance(v, str) and RE_NOM.fullmatch(v) is not None)),
            Regle(f"{p}05", table, "Prénom", "Format", "Prénom capitalisé, sans espace superflu", par_valeur("Prénom", lambda v: isinstance(v, str) and RE_NOM.fullmatch(v) is not None)),
            Regle(f"{p}06", table, "Adresse", "Syntaxe", "Adresse sans espace superflu", par_valeur("Adresse", sans_espace_superflu)),
            Regle(f"{p}07", table, "Adresse", "Format", "Adresse au format « Ville, CP, N[bis] type voie nom » (composantes complètes)", par_valeur("Adresse", format_adresse(ville))),
            Regle(f"{p}08", table, "Adresse", "Domaine", f"Ville = {ville} et code postal de la commune", par_valeur("Adresse", domaine_adresse(ville))),
            Regle(f"{p}09", table, "CSP", "Codification", "CSP codée par un ID_CSP du référentiel S3 (1 à 6)",
                  par_valeur("CSP", lambda v: est_entier(v) and int(v) in CODES_CSP_S3)),
            Regle(f"{p}10", table, "CSP", "Référentiel", "CSP rattachable au référentiel S3 (code ou libellé connu)", par_valeur("CSP", csp_transcodable)),
            Regle(f"{p}11", table, "Adresse", "Syntaxe", "Séparateur « , » suivi d'un espace", par_valeur("Adresse", lambda v: not re.search(r",\S", str(v)))),
        ]

    # --- S3 CSP -------------------------------------------------------------
    R += [
        Regle("CS01", "CSP", "ID_CSP", "Unicité", "ID_CSP unique", unique("ID_CSP")),
        Regle("CS02", "CSP", "ID_CSP", "Domaine", "ID_CSP entier de la nomenclature PCS 2020 (1 à 8)",
              par_valeur("ID_CSP", lambda v: est_entier(v) and int(v) in LIBELLES_PCS)),
        Regle("CS03", "CSP", "Desc", "Syntaxe", "Desc sans espace superflu", par_valeur("Desc", sans_espace_superflu)),
        Regle("CS04", "CSP", "Desc", "Référentiel", "Desc identique au libellé officiel PCS 2020 du code", _desc_officielle),
        Regle("CS05", "CSP", "Salaire_Moyen", "Type", "Salaire_Moyen numérique", par_valeur("Salaire_Moyen", est_numerique, "Salair_Moyen")),
        Regle("CS06", "CSP", "Salaire_Min", "Type", "Salaire_Min convertible en nombre à l'import", par_valeur("Salaire_Min", lambda v: nombre(v) is not None)),
        Regle("CS07", "CSP", "Salaire_Max", "Type", "Salaire_Max convertible en nombre à l'import", par_valeur("Salaire_Max", lambda v: nombre(v) is not None)),
        Regle("CS08", "CSP", "Salaire_*", "Cohérence intra-ligne", "Salaire_Min ≤ Salaire_Moyen ≤ Salaire_Max", _salaires_ordonnes),
    ]

    # --- S4 IRIS ------------------------------------------------------------
    R += [
        Regle("IR01", "IRIS", "ID_Rue", "Format", "ID_Rue en majuscules non accentuées (même convention que Nom_Rue)", par_valeur("ID_Rue", majuscules_sans_accent)),
        Regle("IR02", "IRIS", "ID_Ville", "Domaine", "ID_Ville ∈ {Paris, Evry-Courcouronnes}", par_valeur("ID_Ville", lambda v: v in CP_VILLE)),
        Regle("IR03", "IRIS", "ID_IRIS", "Format", "Libellé IRIS en casse homogène (ni tout majuscules ni tout minuscules)", par_valeur("ID_IRIS", _libelle_iris)),
        Regle("IR04", "IRIS", "ID_IRIS", "Codification", "ID_IRIS au format du code INSEE (9 chiffres)",
              par_valeur("ID_IRIS", lambda v: re.fullmatch(r"\d{9}", texte(v)) is not None), severite="mineure"),
        Regle("IR05", "IRIS", "(ID_Rue, ID_Ville)", "Unicité", "Une rue d'une ville correspond à un seul IRIS (clé de rattachement univoque)",
              _rue_iris_univoque),
    ]
    return R + regles_coherence_syntaxique()
