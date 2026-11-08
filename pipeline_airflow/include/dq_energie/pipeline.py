"""Étapes du pipeline, appelées par les DAG Airflow (une tâche = une fonction) ou par run_local.py.

Les tâches échangent leurs données via un répertoire de staging (fichiers pickle) ;
seuls de petits résumés transitent par XCom.
"""
import json
import logging
from datetime import datetime
from pathlib import Path

import pandas as pd

from . import audit_cibles, coherence, doublons, evaluation, integration, metadonnees, nettoyage
from .config import INPUT_FILE, OUTPUT_DIR, SCHEMA_ATTENDU, SEUIL_COMPLETUDE, SEUIL_CONFORMITE, TABLES, Parametres
from .regles import QUALIFICATIONS_METAMODELE

log = logging.getLogger(__name__)

SCENARIOS = {
    "S0 – Référence": {},
    "S1 – Paris brut (sans conversion, sans exclusion)": {"facteur_unite_paris": 1.0, "exclure_aberrants": False},
    "S2 – Valeur aberrante conservée": {"exclure_aberrants": False},
    "S3 – « 2bis » apparié au n°2": {"apparier_bis": True},
    "S4 – Salaire_Moyen non imputé": {"imputer_salaire": False},
    "S5 – Doublons conservés": {"eliminer_doublons": False},
}

LIBELLES_ETAPE = {"brut": "Avant", "propre": "Après"}


# ---------------------------------------------------------------- staging

def _ecrire(staging, nom, obj):
    chemin = Path(staging) / f"{nom}.pkl"
    chemin.parent.mkdir(parents=True, exist_ok=True)
    pd.to_pickle(obj, chemin)


def _lire(staging, nom):
    return pd.read_pickle(Path(staging) / f"{nom}.pkl")


def _lire_tables(staging, etape):
    return {t: _lire(staging, f"{etape}/{t}") for t in TABLES}


# ---------------------------------------------------------------- tâches

def extraire(staging, fichier=INPUT_FILE):
    feuilles = pd.read_excel(fichier, engine="odf", sheet_name=None, dtype=object)
    manquantes = [t for t in TABLES if t not in feuilles]
    if manquantes:
        raise ValueError(f"Feuilles absentes du classeur : {manquantes}")
    resume = {}
    for t in TABLES:
        df = feuilles[t].dropna(how="all").reset_index(drop=True)
        df.columns = [str(c) for c in df.columns]
        _ecrire(staging, f"brut/{t}", df)
        resume[t] = {"lignes": len(df), "colonnes": list(df.columns),
                     "schema_conforme": list(df.columns) == SCHEMA_ATTENDU[t]}
    _ecrire(staging, "schema", evaluation.completude_schema({t: feuilles[t] for t in TABLES}))
    log.info("Extraction : %s", resume)
    return resume


def evaluer(staging, etape):
    """etape = 'brut' (audit des sources) ou 'propre' (après amélioration)."""
    libelle = LIBELLES_ETAPE[etape]
    res = evaluation.evaluer(_lire_tables(staging, etape), libelle)
    _ecrire(staging, f"evaluation_{etape}", res)
    syn = res["synthese"]
    log.info("Synthèse qualité (%s) :\n%s", libelle, syn.to_string())
    return {"tables_KO_completude": syn.loc[syn["Statut complétude"] == "KO", "Table"].tolist(),
            "tables_KO_conformite": syn.loc[syn["Statut conformité"] == "KO", "Table"].tolist(),
            "nb_anomalies": int(syn["Nb violations"].sum())}


def evaluer_completude(staging, etape):
    """Complétude seule (DAG dq_completude) : attribut, enregistrement et relation."""
    libelle = LIBELLES_ETAPE[etape]
    res = evaluation.evaluer_completude(_lire_tables(staging, etape), libelle)
    _ecrire(staging, f"completude_{etape}", res)
    _ecrire(staging, f"horodatage_completude_{etape}", datetime.now())
    rel = res["completude_relations"]
    log.info("Complétude (%s) :\n%s", libelle, rel.to_string())
    return {"tables_KO": rel.loc[rel["Statut"] == "KO", "Table"].tolist(),
            "nb_valeurs_manquantes": int(res["completude_attributs"]["Nb manquantes"].sum())}


def evaluer_conformite(staging, etape):
    """Conformité seule (DAG dq_conformite) : correction et cohérence syntaxiques, contrôles complémentaires à part."""
    libelle = LIBELLES_ETAPE[etape]
    res = evaluation.evaluer_conformite(_lire_tables(staging, etape), libelle)
    _ecrire(staging, f"conformite_{etape}", res)
    _ecrire(staging, f"horodatage_conformite_{etape}", datetime.now())
    regles = res["conformite_regles"]
    definition = regles[regles["Qualification"].isin(QUALIFICATIONS_METAMODELE)]
    dims = res["conformite_dimensions"]
    log.info("Conformité par qualification (%s) :\n%s", libelle, dims[dims["Table"] == "Toutes les tables"].to_string())
    log.info("Conformité par règle (%s) :\n%s", libelle, regles.drop(columns="Description").to_string())
    return {"regles_KO": definition.loc[definition["Statut"] == "KO", "Règle"].tolist(),
            "nb_anomalies": int(definition["Nb non conformes"].sum())}


def nettoyer_table(staging, table, p: Parametres = Parametres()):
    df = _lire(staging, f"brut/{table}")
    if table.startswith("Consommation"):
        propre, journal = nettoyage.nettoyer_consommation(df, table, p)
    elif table == "CSP":
        propre, journal = nettoyage.nettoyer_csp(df, p)
    elif table == "IRIS":
        propre, journal = nettoyage.nettoyer_iris(df)
    else:
        conso = _lire(staging, f"propre/{table.replace('Population', 'Consommation')}")
        propre, journal = nettoyage.nettoyer_population(df, table, conso)
    _ecrire(staging, f"propre/{table}", propre)
    _ecrire(staging, f"journal/{table}", journal)
    log.info("%s : %d corrections/marquages", table, len(journal))
    return {"table": table, "nb_actions": len(journal)}


def nettoyer_sources(staging):
    """Nettoie les six tables ; chaque Population a besoin de sa Consommation déjà nettoyée."""
    return [nettoyer_table(staging, t) for t in ("CSP", "IRIS", "Consommation_Paris", "Consommation_Evry",
                                                 "Population_Paris", "Population_Evry")]


def rattacher(staging, p: Parametres = Parametres()):
    res = integration.rattacher(_lire_tables(staging, "propre"), p)
    _ecrire(staging, "rattachement", res)
    return res["inter_sources"].set_index("Contrôle")["Taux"].round(3).to_dict()


def dedoublonner(staging, p: Parametres = Parametres()):
    rat = _lire(staging, "rattachement")
    personnes, table = doublons.dedoublonner(rat["personnes"])
    syn = doublons.synthese_doublons(_lire_tables(staging, "propre"), rat["conso_integree"], personnes)
    _ecrire(staging, "doublons", {"personnes": personnes, "table": table, "synthese": syn})
    log.info("Doublons inter-sources :\n%s", table.to_string())
    return {"groupes": len(table), "elimines": int((personnes["Statut_Doublon"] == "doublon éliminé").sum())}


def calculer_cibles(staging, p: Parametres = Parametres()):
    personnes = _lire(staging, "doublons")["personnes"]
    cibles = integration.calculer_cibles(_lire(staging, "rattachement")["conso_integree"],
                                         doublons.personnes_retenues(personnes, p), _lire_tables(staging, "propre"))
    _ecrire(staging, "cibles", cibles)
    return {c: int(df["Conso_moyenne_annuelle"].notna().sum()) for c, df in cibles.items()}


def auditer_cibles(staging):
    audit = audit_cibles.auditer(_lire(staging, "cibles"))
    _ecrire(staging, "audit_cibles", audit)
    ko = audit["resultats"].query("Statut == 'KO'")
    for _, r in ko.iterrows():
        log.warning("Cible %s – %s (%s) : %s", r["Cible"], r["Règle"], r["Description"], r["Taux"])
    return {"regles": len(audit["resultats"]), "regles_KO": len(ko)}


def evaluer_coherence(staging):
    rat, dd = _lire(staging, "rattachement"), _lire(staging, "doublons")
    res = coherence.evaluer_coherence(rat["conso_integree"], dd["personnes"], dd["table"])
    _ecrire(staging, "coherence", res)
    log.info("Cohérence inter-sources :\n%s", res[["Contrôle", "Nb contrôlés", "Nb cohérents"]].to_string())
    return res.set_index("Contrôle")["Taux cohérence"].to_dict()


def sensibilite(staging):
    """Recalcule les cibles sous chaque jeu d'hypothèses pour mesurer leur influence."""
    brut = _lire_tables(staging, "brut")
    lignes = []
    for nom, surcharge in SCENARIOS.items():
        p = Parametres().avec(**surcharge)
        propres = {}
        propres["CSP"], _ = nettoyage.nettoyer_csp(brut["CSP"], p)
        propres["IRIS"], _ = nettoyage.nettoyer_iris(brut["IRIS"])
        for t in ("Consommation_Paris", "Consommation_Evry"):
            propres[t], _ = nettoyage.nettoyer_consommation(brut[t], t, p)
        for t in ("Population_Paris", "Population_Evry"):
            propres[t], _ = nettoyage.nettoyer_population(brut[t], t, propres[t.replace("Population", "Consommation")])
        res = integration.integrer(propres, p)
        for cible, cle in (("Consommation_IRIS_Paris", "ID_IRIS"), ("Consommation_IRIS_Evry", "ID_IRIS"), ("Consommation_CSP", "ID_CSP")):
            for _, r in res[cible].iterrows():
                lignes.append({"Scénario": nom, "Cible": cible, "Clé": r[cle], "Conso_moyenne_annuelle": r["Conso_moyenne_annuelle"],
                               "Salaire_Moyen": r.get("Salaire_Moyen")})
    df = pd.DataFrame(lignes)
    _ecrire(staging, "sensibilite", df)
    return {"scenarios": len(SCENARIOS)}


def mesurer_completude_cibles(staging):
    """Complétude des tables cibles calculées : une évaluation par attribut."""
    res = audit_cibles.completude_cibles(_lire(staging, "cibles"))
    _ecrire(staging, "completude_cibles", res)
    _ecrire(staging, "horodatage_completude_cibles", datetime.now())
    log.info("Complétude des cibles :\n%s", res.to_string())
    return {"attributs_incomplets": int((res["Nb renseignées"] < res["Nb lignes"]).sum())}


def mesurer_conformite_cibles(staging):
    """Conformité des tables cibles calculées, dont leur compatibilité avec le DDL."""
    res = audit_cibles.conformite_cibles(audit_cibles.auditer(_lire(staging, "cibles")))
    _ecrire(staging, "conformite_cibles", res)
    _ecrire(staging, "horodatage_conformite_cibles", datetime.now())
    log.info("Conformité des cibles :\n%s", res.drop(columns="Description").to_string())
    return {"regles_KO": res.loc[res["Statut"] == "KO", "Règle"].tolist()}


def controler_seuil_completude(staging, nom="completude_propre"):
    ko = _lire(staging, nom)["completude_attributs"].query("Statut == 'KO'")
    for _, r in ko.iterrows():
        log.warning("Complétude < %.0f%% : %s.%s = %.1f%%", SEUIL_COMPLETUDE * 100, r["Table"], r["Attribut"], r["Taux complétude"] * 100)
    return {"attributs_KO": len(ko)}


def controler_seuil_conformite(staging, nom="conformite_propre"):
    ko = _lire(staging, nom)["conformite_regles"].query("Statut == 'KO'")
    suivies = ko["Qualification"].isin(QUALIFICATIONS_METAMODELE)
    complementaires, ko = ko[~suivies], ko[suivies]
    for _, r in ko.iterrows():
        log.warning("Conformité < %.0f%% : %s %s [%s] (%s) = %.1f%%", SEUIL_CONFORMITE * 100, r["Règle"], r["Table"], r["Qualification"], r["Description"], r["Taux conformité"] * 100)
    for _, r in complementaires.iterrows():
        log.info("%s, hors conformité : %s %s (%s) = %.1f%%", r["Qualification"], r["Règle"], r["Table"], r["Description"], r["Taux conformité"] * 100)
    return {"regles_KO": len(ko), "controles_complementaires_KO": len(complementaires)}


def controler_seuils(staging):
    """Porte qualité : compare les valeurs effectives aux valeurs attendues après amélioration."""
    return {**controler_seuil_completude(staging, "evaluation_propre"), **controler_seuil_conformite(staging, "evaluation_propre")}


def _journal(staging):
    return pd.concat([_lire(staging, f"journal/{t}") for t in TABLES], ignore_index=True)


def _resultats(staging):
    return {
        "schema": _lire(staging, "schema"),
        "avant": _lire(staging, "evaluation_brut"),
        "apres": _lire(staging, "evaluation_propre"),
        "journal": _journal(staging),
        "brut": _lire_tables(staging, "brut"),
        "propres": _lire_tables(staging, "propre"),
        "rattachement": _lire(staging, "rattachement"),
        "doublons": _lire(staging, "doublons"),
        "cibles": _lire(staging, "cibles"),
        "audit": _lire(staging, "audit_cibles"),
        "coherence": _lire(staging, "coherence"),
        "sensibilite": _lire(staging, "sensibilite"),
        "run": Path(staging).name,
    }


def exporter(staging, dossier=OUTPUT_DIR):
    """Écrit les classeurs ANALYSE.ods et CIBLES.ods, les CSV des cibles et metriques.json."""
    from .rapport import CIBLES, ecrire_analyse, ecrire_cibles
    dossier = Path(dossier)
    dossier.mkdir(parents=True, exist_ok=True)
    d = _resultats(staging)
    ecrire_analyse(dossier / "ANALYSE.ods", d)
    ecrire_cibles(dossier / "CIBLES.ods", d["cibles"], d["audit"])
    for cible, df in audit_cibles.strict(d["cibles"]).items():
        df.to_csv(dossier / f"{cible}.csv", index=False, sep=";", encoding="utf-8-sig")
    metriques = {
        "sources": pd.concat([d["avant"]["synthese"], d["apres"]["synthese"]]).to_dict(orient="records"),
        "coherence": d["coherence"].to_dict(orient="records"),
        "cibles": d["audit"]["resultats"].to_dict(orient="records"),
    }
    (dossier / "metriques.json").write_text(pd.Series(metriques).to_json(force_ascii=False, indent=2), encoding="utf-8")
    log.info("Livrables écrits dans %s", dossier)
    return {"classeurs": ["ANALYSE.ods", "CIBLES.ods"]}


def _mesures(staging, facteur, avant, apres):
    """Mesures du facteur avec leur horodatage, dans l'ordre chronologique."""
    return [(_lire(staging, f"horodatage_{facteur}_brut"), avant), (_lire(staging, f"horodatage_{facteur}_propre"), apres)]


def _exporter_metadonnees(chemin, registre):
    from .rapport import ecrire_metadonnees
    chemin.parent.mkdir(parents=True, exist_ok=True)
    evaluations, objets = metadonnees.historiser(registre, chemin)
    ecrire_metadonnees(chemin, evaluations, objets)
    log.info("%s : %d évaluations dans l'historique", chemin.name, len(evaluations))
    return {"classeur": chemin.name, "evaluations": len(evaluations)}


def exporter_completude(staging, dossier=OUTPUT_DIR):
    """Ajoute les mesures de complétude de l'exécution à l'historique de COMPLETUDE.ods."""
    avant, apres = _lire(staging, "completude_brut"), _lire(staging, "completude_propre")
    cibles = (_lire(staging, "horodatage_completude_cibles"), _lire(staging, "completude_cibles"))
    registre = metadonnees.completude(_mesures(staging, "completude", avant, apres), _lire(staging, "rattachement")["inter_sources"], cibles)
    return _exporter_metadonnees(Path(dossier) / "COMPLETUDE.ods", registre)


def exporter_conformite(staging, dossier=OUTPUT_DIR):
    """Ajoute les mesures de conformité de l'exécution à l'historique de CONFORMITE.ods."""
    avant, apres = _lire(staging, "conformite_brut"), _lire(staging, "conformite_propre")
    cibles = (_lire(staging, "horodatage_conformite_cibles"), _lire(staging, "conformite_cibles"))
    return _exporter_metadonnees(Path(dossier) / "CONFORMITE.ods", metadonnees.conformite(_mesures(staging, "conformite", avant, apres), cibles))


def generer_rapport(staging, dossier=OUTPUT_DIR):
    """Régénère les blocs chiffrés de RAPPORT.md à partir des résultats de l'exécution."""
    from .rapport_md import mettre_a_jour
    chemin = Path(dossier) / "RAPPORT.md"
    if not chemin.exists():
        log.warning("%s absent : rapport non mis à jour", chemin)
        return {"blocs": []}
    return {"blocs": mettre_a_jour(chemin, _resultats(staging))}
