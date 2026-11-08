"""Audit des objets cibles calculés : schéma, complétude, conformité, plausibilité, représentativité.

Unité des cibles : Conso_moyenne_annuelle est une énergie en kWh/an (et non une puissance en kW).
"""
import pandas as pd

from .config import CODES_CSP_S3, MIN_OBSERVATIONS_CIBLE, PLAGE_KWH_AN, PLAGE_USUELLE_KWH_AN, SEUIL_COMPLETUDE, SEUIL_CONFORMITE
from .normalisation import est_numerique
from .regles import Regle, par_valeur, unique

SCHEMA_CIBLES = {
    "Consommation_IRIS_Paris": ["ID_IRIS", "Conso_moyenne_annuelle"],
    "Consommation_IRIS_Evry": ["ID_IRIS", "Conso_moyenne_annuelle"],
    "Consommation_CSP": ["ID_CSP", "Conso_moyenne_annuelle", "Salaire_Moyen"],
}

DICTIONNAIRE = [
    ("Consommation_IRIS_Paris / _Evry", "ID_IRIS", "texte", "-", "Libellé de l'IRIS (référentiel S4 normalisé)"),
    ("Consommation_IRIS_Paris / _Evry", "Conso_moyenne_annuelle", "décimal", "kWh/an",
     "Moyenne, sur les adresses de l'IRIS, de NB_KW_Jour × facteur d'unité × 365 (énergie, et non puissance)"),
    ("Consommation_CSP", "ID_CSP", "entier", "-", "Code du référentiel S3 (PCS 2020, groupes 1 à 6)"),
    ("Consommation_CSP", "Conso_moyenne_annuelle", "décimal", "kWh/an par personne",
     "Moyenne, sur les personnes de la CSP, de la consommation annuelle du logement divisée par son nombre d'occupants"),
    ("Consommation_CSP", "Salaire_Moyen", "décimal", "€/an (unité non précisée par S3)", "Salaire moyen de S3 (imputé pour les ouvriers)"),
]


def strict(cibles):
    """Cibles réduites au schéma exact du sujet."""
    return {c: cibles[c][cols] for c, cols in SCHEMA_CIBLES.items()}


def _complet(col):
    return lambda df: df[col].map(lambda v: pd.notna(v)).astype(object)


def _seuil(col, minimum):
    return lambda df: df[col].map(lambda v: int(v) >= minimum).astype(object)


def _decimal(entiers):
    """Valeur compatible avec DECIMAL(entiers + 2, 2)."""
    return lambda v: est_numerique(v) and abs(v) < 10 ** entiers and round(float(v), 2) == float(v)


def _varchar(taille):
    return lambda v: len(str(v)) <= taille


def regles_cibles():
    lo, hi = PLAGE_KWH_AN
    ulo, uhi = PLAGE_USUELLE_KWH_AN
    R = []
    for c, p in (("Consommation_IRIS_Paris", "TP"), ("Consommation_IRIS_Evry", "TE")):
        R += [
            Regle(f"{p}01", c, "ID_IRIS", "Unicité", "Une ligne par IRIS", unique("ID_IRIS")),
            Regle(f"{p}02", c, "Conso_moyenne_annuelle", "Complétude", "Moyenne calculée pour chaque IRIS du référentiel", _complet("Conso_moyenne_annuelle")),
            Regle(f"{p}03", c, "Conso_moyenne_annuelle", "Type", "Valeur numérique strictement positive (kWh/an)",
                  par_valeur("Conso_moyenne_annuelle", lambda v: est_numerique(v) and v > 0)),
            Regle(f"{p}04", c, "Conso_moyenne_annuelle", "Plausibilité", f"Entre {lo:,.0f} et {hi:,.0f} kWh/an (1 à 60 kWh/jour)".replace(",", " "),
                  par_valeur("Conso_moyenne_annuelle", lambda v: lo <= v <= hi)),
            Regle(f"{p}05", c, "Conso_moyenne_annuelle", "Plausibilité", f"Plage usuelle d'un logement {ulo:,.0f}-{uhi:,.0f} kWh/an (ANALYSE_PERSO)".replace(",", " "),
                  par_valeur("Conso_moyenne_annuelle", lambda v: ulo <= v <= uhi), severite="mineure"),
            Regle(f"{p}06", c, "Nb_valeurs_utilisées", "Représentativité", f"Moyenne calculée sur au moins {MIN_OBSERVATIONS_CIBLE} adresses",
                  _seuil("Nb_valeurs_utilisées", MIN_OBSERVATIONS_CIBLE), severite="mineure"),
            Regle(f"{p}07", c, "Complétude_valeurs", "Complétude", "Toutes les adresses de l'IRIS ont une consommation exploitable",
                  lambda df: df["Complétude_valeurs"].map(lambda v: None if pd.isna(v) else v >= 1).astype(object), severite="mineure"),
            Regle(f"{p}08", c, "ID_IRIS", "Format", "ID_IRIS compatible avec VARCHAR(9) (DDL de la cible)", par_valeur("ID_IRIS", _varchar(9))),
            Regle(f"{p}09", c, "Conso_moyenne_annuelle", "Format", "Conso_moyenne_annuelle compatible avec DECIMAL(12,2)",
                  par_valeur("Conso_moyenne_annuelle", _decimal(10))),
        ]
    c = "Consommation_CSP"
    R += [
        Regle("TC01", c, "ID_CSP", "Unicité", "Une ligne par CSP", unique("ID_CSP")),
        Regle("TC02", c, "ID_CSP", "Référentiel", "ID_CSP appartient au référentiel S3", par_valeur("ID_CSP", lambda v: int(v) in CODES_CSP_S3)),
        Regle("TC03", c, "Conso_moyenne_annuelle", "Complétude", "Moyenne calculée pour chaque CSP", _complet("Conso_moyenne_annuelle")),
        Regle("TC04", c, "Salaire_Moyen", "Complétude", "Salaire moyen renseigné pour chaque CSP", _complet("Salaire_Moyen")),
        Regle("TC05", c, "Conso_moyenne_annuelle", "Type", "Valeur numérique strictement positive (kWh/an)",
              par_valeur("Conso_moyenne_annuelle", lambda v: est_numerique(v) and v > 0)),
        Regle("TC06", c, "Conso_moyenne_annuelle", "Plausibilité", f"Entre {lo:,.0f} et {hi:,.0f} kWh/an par personne".replace(",", " "),
              par_valeur("Conso_moyenne_annuelle", lambda v: lo <= v <= hi)),
        Regle("TC07", c, "Nb_personnes", "Représentativité", f"Moyenne calculée sur au moins {MIN_OBSERVATIONS_CIBLE} personnes",
              _seuil("Nb_personnes", MIN_OBSERVATIONS_CIBLE), severite="mineure"),
        Regle("TC08", c, "Nb_personnes", "Complétude", "Au moins 50 % des personnes de la CSP sont exploitables",
              lambda df: pd.Series([None if t == 0 else n / t >= 0.5 for n, t in zip(df["Nb_personnes"], df["Nb_personnes_CSP"])],
                                   index=df.index, dtype=object), severite="mineure"),
        Regle("TC09", c, "Salaire_Moyen", "Traçabilité", "Salaire moyen issu de la source (non imputé)",
              lambda df: (~df["Salaire_Moyen_Impute"].astype(bool)).astype(object), severite="mineure"),
        Regle("TC10", c, "ID_CSP", "Format", "ID_CSP compatible avec VARCHAR(10)", par_valeur("ID_CSP", _varchar(10))),
        Regle("TC11", c, "Conso_moyenne_annuelle", "Format", "Conso_moyenne_annuelle compatible avec DECIMAL(12,2)",
              par_valeur("Conso_moyenne_annuelle", _decimal(10))),
        Regle("TC12", c, "Salaire_Moyen", "Format", "Salaire_Moyen compatible avec DECIMAL(10,2)", par_valeur("Salaire_Moyen", _decimal(8))),
    ]
    return R


def completude_cibles(cibles):
    """Taux de valeurs renseignées pour chaque attribut du schéma des cibles."""
    return pd.DataFrame([{"Cible": c, "Attribut": a, "Nb renseignées": int(cibles[c][a].notna().sum()), "Nb lignes": len(cibles[c])}
                         for c, cols in SCHEMA_CIBLES.items() for a in cols])


def conformite_cibles(audit):
    """Règles de format, de type, de référentiel et de schéma : celles de la définition de la conformité."""
    return audit["resultats"][audit["resultats"]["Catégorie"].isin(["Conformité schéma", "Format", "Type", "Référentiel"])]


def auditer(cibles):
    resultats, anomalies = [], []
    for c, cols in SCHEMA_CIBLES.items():
        presents = [x for x in cols if x in cibles[c].columns]
        resultats.append({"Règle": "T00", "Cible": c, "Attribut": "(schéma)", "Catégorie": "Conformité schéma", "Sévérité": "majeure",
                          "Description": "Attributs du schéma cible : " + ", ".join(cols), "Nb contrôlées": len(cols),
                          "Nb conformes": len(presents), "Taux": round(len(presents) / len(cols), 4),
                          "Statut": "OK" if presents == cols else "KO"})
    for r in regles_cibles():
        df = cibles[r.table]
        s = r.controle(df)
        n_ctrl, n_ok = int(s.notna().sum()), int((s == True).sum())  # noqa: E712
        taux = round(n_ok / n_ctrl, 4) if n_ctrl else None
        seuil = SEUIL_COMPLETUDE if r.categorie == "Complétude" else SEUIL_CONFORMITE
        resultats.append({"Règle": r.id, "Cible": r.table, "Attribut": r.attribut, "Catégorie": r.categorie, "Sévérité": r.severite,
                          "Description": r.description, "Nb contrôlées": n_ctrl, "Nb conformes": n_ok, "Taux": taux,
                          "Statut": "non évaluable" if taux is None else ("OK" if taux >= seuil else "KO")})
        cle_col = df.columns[0]
        for idx in s.index[s == False]:  # noqa: E712
            anomalies.append({"Cible": r.table, "Clé": df.at[idx, cle_col], "Règle": r.id, "Catégorie": r.categorie,
                              "Sévérité": r.severite, "Attribut": r.attribut,
                              "Valeur": None if r.attribut not in df.columns or pd.isna(df.at[idx, r.attribut]) else df.at[idx, r.attribut],
                              "Description": r.description})
    return {"resultats": pd.DataFrame(resultats), "anomalies": pd.DataFrame(anomalies)}
