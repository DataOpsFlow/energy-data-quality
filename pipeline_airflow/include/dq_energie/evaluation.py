"""Mesure de la complétude (attribut, enregistrement, relation) et de la conformité
(correction syntaxique, cohérence syntaxique), selon Définitions Complétude et Conformité.rtf."""
from difflib import get_close_matches

import pandas as pd

from .config import IDENTIFIANTS, SCHEMA_ATTENDU, SEUIL_COMPLETUDE, SEUIL_CONFORMITE
from .normalisation import est_vide, texte
from .regles import A_VALIDER, CONFIRMEE, CONVENTION, CORRECTION, COHERENCE, HORS_DEFINITION, REPRESENTATION, catalogue


def _taux(n, d):
    return round(n / d, 4) if d else None


def _statut(taux, seuil):
    if taux is None:
        return "non évaluable"
    return "OK" if taux >= seuil else "KO"


def _vue_schema(df, table):
    """Table réduite au schéma attendu : un attribut absent compte comme entièrement nul."""
    return df.rename(columns={"Salair_Moyen": "Salaire_Moyen"}).reindex(columns=SCHEMA_ATTENDU[table])


# ---------------------------------------------------------------- Complétude

def completude_schema(tables):
    lignes = []
    for table, attendus in SCHEMA_ATTENDU.items():
        df = tables.get(table)
        presents = [] if df is None else [str(c) for c in df.columns]
        for attr in attendus:
            proche = get_close_matches(attr, presents, n=1, cutoff=0.8)
            statut = "présent" if attr in presents else ("présent sous un autre nom" if proche else "absent")
            lignes.append({"Table": table, "Attribut attendu": attr, "Attribut trouvé": proche[0] if proche else None,
                           "Statut": statut, "Conforme au schéma": attr in presents})
    return pd.DataFrame(lignes)


def completude_attributs(tables, etape):
    lignes = []
    for table, df in tables.items():
        df = _vue_schema(df, table)
        for attr in df.columns:
            vides = df[attr].map(est_vide)
            n = len(df)
            t = _taux(n - int(vides.sum()), n)
            lignes.append({"Étape": etape, "Table": table, "Attribut": attr, "Nb lignes": n,
                           "Nb renseignées": n - int(vides.sum()), "Nb manquantes": int(vides.sum()),
                           "Taux complétude": t, "Seuil": SEUIL_COMPLETUDE, "Statut": _statut(t, SEUIL_COMPLETUDE)})
    return pd.DataFrame(lignes)


def completude_enregistrements(tables, etape):
    lignes = []
    for table, df in tables.items():
        df = _vue_schema(df, table)
        attrs = list(df.columns)
        ident = IDENTIFIANTS[table]
        for idx, row in df.iterrows():
            manquants = [a for a in attrs if est_vide(row[a])]
            lignes.append({"Étape": etape, "Table": table, "Ligne source": idx + 2, "Identifiant": texte(row[ident]),
                           "Nb attributs": len(attrs), "Nb renseignés": len(attrs) - len(manquants),
                           "Densité": _taux(len(attrs) - len(manquants), len(attrs)),
                           "Attributs manquants": ", ".join(manquants) or None})
    return pd.DataFrame(lignes)


def completude_relations(tables, etape):
    lignes = []
    for table, df in tables.items():
        df = _vue_schema(df, table)
        attrs = list(df.columns)
        vides = df.map(est_vide)
        n_cel = vides.size
        n_complets = int((~vides.any(axis=1)).sum())
        t = _taux(n_cel - int(vides.values.sum()), n_cel)
        lignes.append({"Étape": etape, "Table": table, "Nb tuples": len(df), "Nb attributs": len(attrs),
                       "Nb valeurs attendues": n_cel, "Nb valeurs renseignées": n_cel - int(vides.values.sum()),
                       "Complétude relation": t, "Nb tuples complets": n_complets,
                       "Taux tuples complets": _taux(n_complets, len(df)),
                       "Statut": _statut(t, SEUIL_COMPLETUDE)})
    return pd.DataFrame(lignes)


# ---------------------------------------------------------------- Conformité

def _resultats_regles(tables):
    for r in catalogue():
        df = tables.get(r.table)
        if df is not None and all(t in tables for t in r.references):
            yield r, df, r.controle(df, tables) if r.references else r.controle(df)


def conformite_regles(tables, etape):
    lignes = []
    for r, _, s in _resultats_regles(tables):
        n_ctrl = int(s.notna().sum())
        n_ok = int((s == True).sum())  # noqa: E712 – série objet (True/False/None)
        t = _taux(n_ok, n_ctrl)
        lignes.append({"Étape": etape, "Règle": r.id, "Table": r.table, "Attribut": r.attribut,
                       "Dimension": r.dimension, "Qualification": r.qualification, "Catégorie": r.categorie,
                       "Sévérité": r.severite, "Description": r.description, "Nb contrôlées": n_ctrl, "Nb conformes": n_ok, "Nb non conformes": n_ctrl - n_ok,
                       "Taux conformité": t, "Statut": _statut(t, SEUIL_CONFORMITE)})
    return pd.DataFrame(lignes)


def conformite_attributs(tables, etape):
    """Une valeur est conforme si elle respecte toutes les règles confirmées qui la concernent."""
    groupes = {}
    for r, df, s in _resultats_regles(tables):
        if r.qualification == CONFIRMEE and r.unite == "valeur":
            groupes.setdefault((r.table, r.attribut), []).append(s)
    lignes = []
    for (table, attr), series in groupes.items():
        m = pd.concat(series, axis=1)
        ctrl = m.notna().any(axis=1)
        ok = ctrl & ~(m == False).any(axis=1)  # noqa: E712
        t = _taux(int(ok.sum()), int(ctrl.sum()))
        lignes.append({"Étape": etape, "Table": table, "Attribut": attr, "Nb règles": len(series),
                       "Nb valeurs contrôlées": int(ctrl.sum()), "Nb valeurs conformes": int(ok.sum()),
                       "Taux conformité": t, "Statut": _statut(t, SEUIL_CONFORMITE)})
    return pd.DataFrame(lignes)


def conformite_dimensions(regles, etape):
    """Taux par table. « Conformité » ne compte que les anomalies confirmées ; le reste est mesuré à part."""
    lignes = []

    def ajouter(table, dimension, g):
        n_ctrl, n_ok = int(g["Nb contrôlées"].sum()), int(g["Nb conformes"].sum())
        t = _taux(n_ok, n_ctrl)
        lignes.append({"Étape": etape, "Table": table, "Dimension": dimension, "Nb règles": len(g), "Nb contrôlées": n_ctrl,
                       "Nb conformes": n_ok, "Taux conformité": t, "Seuil": SEUIL_CONFORMITE,
                       "Statut": _statut(t, SEUIL_CONFORMITE)})

    for table, g in [("Toutes les tables", regles)] + list(regles.groupby("Table", sort=False)):
        confirmees = g[g["Qualification"] == CONFIRMEE]
        ajouter(table, "Conformité", confirmees)
        for dimension in (CORRECTION, COHERENCE):
            ajouter(table, dimension, confirmees[confirmees["Dimension"] == dimension])
        for qualification in (A_VALIDER, CONVENTION, REPRESENTATION, HORS_DEFINITION):
            ajouter(table, qualification, g[g["Qualification"] == qualification])
    return pd.DataFrame(lignes)


def anomalies(tables, etape):
    lignes = []
    for r, df, s in _resultats_regles(tables):
        ident = IDENTIFIANTS[r.table]
        if r.unite == "attribut":
            for attr in s.index[s == False]:  # noqa: E712
                proche = get_close_matches(attr, [str(c) for c in df.columns], n=1, cutoff=0.8)
                lignes.append({"Étape": etape, "Table": r.table, "Ligne source": 1, "Identifiant": None, "Attribut": attr,
                               "Valeur": proche[0] if proche else None, "Règle": r.id, "Dimension": r.dimension,
                               "Qualification": r.qualification, "Catégorie": r.categorie, "Sévérité": r.severite, "Description": r.description})
            continue
        for idx in s.index[s == False]:  # noqa: E712
            valeur = df.at[idx, r.attribut] if r.attribut in df.columns else None
            if r.attribut == "Salaire_Moyen" and r.attribut not in df.columns:
                valeur = df.at[idx, "Salair_Moyen"]
            lignes.append({"Étape": etape, "Table": r.table, "Ligne source": idx + 2,
                           "Identifiant": texte(df.at[idx, ident]), "Attribut": r.attribut,
                           "Valeur": None if est_vide(valeur) else repr(valeur) if isinstance(valeur, str) else texte(valeur),
                           "Règle": r.id, "Dimension": r.dimension, "Qualification": r.qualification,
                           "Catégorie": r.categorie, "Sévérité": r.severite, "Description": r.description})
    return pd.DataFrame(lignes)


def synthese(compl_rel, conf_regles, conf_attr):
    """Indicateurs agrégés par table et par étape."""
    lignes = []

    def taux(g):
        return _taux(int(g["Nb conformes"].sum()), int(g["Nb contrôlées"].sum()))

    for (etape, table), tout in conf_regles.groupby(["Étape", "Table"], sort=False):
        g = tout[tout["Qualification"] == CONFIRMEE]
        rel = compl_rel[(compl_rel["Étape"] == etape) & (compl_rel["Table"] == table)].iloc[0]
        att = conf_attr[(conf_attr["Étape"] == etape) & (conf_attr["Table"] == table)]
        t_conf = taux(g)
        t_val = _taux(int(att["Nb valeurs conformes"].sum()), int(att["Nb valeurs contrôlées"].sum()))
        lignes.append({"Étape": etape, "Table": table, "Nb tuples": int(rel["Nb tuples"]),
                       "Complétude relation": rel["Complétude relation"],
                       "Taux tuples complets": rel["Taux tuples complets"],
                       "Conformité (contrôles)": t_conf, "Conformité (valeurs)": t_val,
                       "Correction syntaxique": taux(g[g["Dimension"] == CORRECTION]),
                       "Cohérence syntaxique": taux(g[g["Dimension"] == COHERENCE]),
                       "Nb règles KO": int((g["Statut"] == "KO").sum()),
                       "Nb violations": int(g["Nb non conformes"].sum()),
                       "Nb violations complémentaires": int(tout["Nb non conformes"].sum() - g["Nb non conformes"].sum()),
                       "Statut complétude": _statut(rel["Complétude relation"], SEUIL_COMPLETUDE),
                       "Statut conformité": _statut(t_conf, SEUIL_CONFORMITE)})
    return pd.DataFrame(lignes)


def evaluer_completude(tables, etape):
    return {
        "completude_attributs": completude_attributs(tables, etape),
        "completude_enregistrements": completude_enregistrements(tables, etape),
        "completude_relations": completude_relations(tables, etape),
    }


def evaluer_conformite(tables, etape):
    regles = conformite_regles(tables, etape)
    return {
        "conformite_regles": regles,
        "conformite_dimensions": conformite_dimensions(regles, etape),
        "conformite_attributs": conformite_attributs(tables, etape),
        "anomalies": anomalies(tables, etape),
    }


def evaluer(tables, etape):
    res = {**evaluer_completude(tables, etape), **evaluer_conformite(tables, etape)}
    res["synthese"] = synthese(res["completude_relations"], res["conformite_regles"], res["conformite_attributs"])
    return res
