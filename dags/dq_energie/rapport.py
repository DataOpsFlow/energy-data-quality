"""Export des classeurs ANALYSE.ods (audit complet), CIBLES.ods (objets cibles livrables),
COMPLETUDE.ods et CONFORMITE.ods (métamodèle de chaque DAG : feuilles Evaluation et Objet_evalue)."""
from datetime import datetime

import pandas as pd

from .audit_cibles import DICTIONNAIRE, strict
from .config import (PLAGE_KWH_AN, PLAGE_KWH_JOUR, PLAGE_USUELLE_KWH_AN, PLAGE_USUELLE_KWH_JOUR, SEUIL_COMPLETUDE,
                     SEUIL_CONFORMITE, Parametres)
from .metadonnees import FEUILLE_EVALUATION, FEUILLE_OBJET
from .regles import A_VALIDER, CONFIRMEE, CONVENTION, HORS_DEFINITION, QUALIFICATIONS_METAMODELE, REPRESENTATION, catalogue
from .suivi import codes_postaux, suivi_completude, suivi_conformite, valeurs_manquantes

CIBLES = ("Consommation_IRIS_Paris", "Consommation_IRIS_Evry", "Consommation_CSP")

SOURCE_DEFINITIONS = "Définitions Complétude et Conformité.rtf (cours de Mme Zoubida Kedad, p. 13 à 16)"
COLONNES_DEFINITIONS = ["Notion", "Définition", "Mesure", "Feuille"]
DEFINITIONS_COMPLETUDE = [
    ("Complétude", "Degré auquel les données sont présentes, renseignées et représentatives des informations nécessaires à une tâche.",
     "Trois niveaux ci-dessous, sur les attributs du schéma du sujet.", "Compl_Relations"),
    ("Taux_completude", "Présence des données nécessaires aux jointures et aux calculs : Adresse, CSP, Nom_Rue, Code_Postal, NB_KW_Jour, ID_CSP et Salaire_Moyen.",
     "(nombre de valeurs renseignées / nombre de valeurs attendues) x 100", FEUILLE_EVALUATION),
    ("Complétude d'un attribut", "Nombre de valeurs non nulles d'un attribut.", "Nb renseignées, et taux sur le nombre de lignes.", "Compl_Attributs"),
    ("Complétude d'un enregistrement", "Nombre d'attributs possédant une valeur non nulle.", "Nb renseignés, et densité sur le nombre d'attributs.", "Compl_Enregistrements"),
    ("Complétude d'une relation", "Proportion des valeurs non nulles par rapport au nombre total de valeurs de la relation.",
     "Valeurs renseignées / valeurs attendues. Un attribut absent compte comme entièrement nul.", "Compl_Relations"),
    ("Monde réel", "Proportion des informations du monde réel représentées dans la base.",
     "Approchée seulement, en monde fermé : aucune source externe ne donne le réel. Les taux inter-sources mesurent ce qui se correspond entre les sources.",
     "Compl_Inter_Sources"),
]
DEFINITIONS_CONFORMITE = [
    ("Conformité", "Respect des formats, des représentations et des domaines de valeurs définis pour les données.",
     "Valeurs conformes / valeurs contrôlées sur les règles des deux dimensions ci-dessous. Une valeur nulle relève de la complétude.", "Conf_Dimensions"),
    ("Taux_validite", "Les valeurs respectent les formats, types et règles attendus.",
     "(nombre de valeurs conformes / nombre de valeurs non nulles contrôlées) x 100", FEUILLE_EVALUATION),
    ("Correction syntaxique", "Correspondance d'une valeur avec son domaine de définition.", "Règles de format, type, domaine, codification, référentiel et syntaxe.", "Conf_Regles"),
    ("Cohérence syntaxique", "Conformité entre différentes représentations ou différents schémas.",
     "Noms d'attributs par rapport au schéma, et représentation d'une même information entre sources.", "Conf_Regles"),
    (CONFIRMEE, "Erreur réellement présente dans les données (prd.md).", "Seule qualification comptée dans le taux de conformité.", "Conf_Regles"),
    (A_VALIDER, "Écart qui demande une décision du groupe, comme Etudiant et Retraitée.", "Mesuré règle par règle, hors du taux de conformité.", "Conf_Regles"),
    (CONVENTION, "Espaces, casse, séparateurs et libellés : leur qualification dépend des règles du groupe.", "Mesuré règle par règle, hors du taux de conformité.", "Conf_Regles"),
    (REPRESENTATION, "Différence entre sources qui n'est pas forcément une erreur, comme une CSP en texte ou en code.", "Mesuré à part, hors du métamodèle.", "Controles_Complementaires"),
    (HORS_DEFINITION, "Unicité, plausibilité et cohérence intra-ligne.", "Mesuré à part, hors du métamodèle.", "Controles_Complementaires"),
]


def _propre(df):
    df = df.copy()
    for c in df.columns:
        df[c] = df[c].astype(object).where(df[c].notna(), None)
    return df


def _ecrire(chemin, feuilles):
    with pd.ExcelWriter(chemin, engine="odf") as w:
        for nom, df in feuilles.items():
            _propre(df).to_excel(w, sheet_name=nom, index=False)
    return chemin


def _avant_apres(avant, apres, cles, mesures):
    a = avant[cles + mesures].rename(columns={m: f"{m} (avant)" for m in mesures})
    b = apres[cles + mesures].rename(columns={m: f"{m} (après)" for m in mesures})
    return a.merge(b, on=cles, how="outer", sort=False)


def lisez_moi():
    p = Parametres()
    lignes = [
        ("Objet", "Audit de la qualité des sources S1-S4 et des cibles calculées (projet M2 DataScale)."),
        ("Généré par", f"pipeline_airflow/run_local.py, le {datetime.now():%d/%m/%Y %H:%M}."),
        ("Valeur attendue – complétude", f"≥ {SEUIL_COMPLETUDE:.0%}"),
        ("Valeur attendue – conformité / cohérence", f"≥ {SEUIL_CONFORMITE:.0%}"),
        ("Unité NB_KW_Jour", "Énergie journalière : kWh/jour (le nom « KW » désigne à tort une puissance). Paris : Wh/jour."),
        ("Règle de conversion", "Conso_Annuelle_kWh = NB_KW_Jour × facteur (0,001 Paris ; 1 Evry) × 365"),
        ("Plage plausible conso", f"{PLAGE_KWH_JOUR[0]:g} à {PLAGE_KWH_JOUR[1]:g} kWh/jour par logement (hors plage = aberrant, exclu)"),
        ("Plage usuelle conso", f"{PLAGE_USUELLE_KWH_JOUR[0]:g} à {PLAGE_USUELLE_KWH_JOUR[1]:g} kWh/jour, soit "
                                f"{PLAGE_USUELLE_KWH_AN[0]:,.0f} à {PLAGE_USUELLE_KWH_AN[1]:,.0f} kWh/an (INPUT/ANALYSE_PERSO)".replace(",", " ")),
        ("Hypothèse H1", "Jointure Consommation ↔ IRIS sur (nom de rue normalisé, ville), désambiguïsée par code postal."),
        ("Hypothèse H2", "Jointure Population ↔ Consommation sur (nom de rue normalisé, numéro)."),
        ("Hypothèse H3", f"NB_KW_Jour Paris en Wh/jour : facteur {p.facteur_unite_paris:g}."),
        ("Hypothèse H4", f"Valeurs hors plage exclues des moyennes : {p.exclure_aberrants}."),
        ("Hypothèse H5", f"« 2bis » apparié au n°2 : {p.apparier_bis}."),
        ("Hypothèse H6", f"Salaire_Moyen manquant imputé : {p.imputer_salaire}."),
        ("Hypothèse H7", "Consommation d'un logement répartie à parts égales entre ses occupants connus."),
        ("Hypothèse H8", f"Doublons inter-sources (même Nom + Prénom + CSP) éliminés des moyennes par CSP : {p.eliminer_doublons}."),
        ("Ligne source", "Numéro de ligne dans la feuille d'origine de Donnees.ods (en-tête = ligne 1)."),
    ]
    return pd.DataFrame(lignes, columns=["Rubrique", "Contenu"])


def _table_regles():
    return pd.DataFrame([{"Règle": r.id, "Table": r.table, "Attribut": r.attribut, "Dimension": r.dimension,
                          "Qualification": r.qualification, "Catégorie": r.categorie, "Sévérité": r.severite, "Description": r.description} for r in catalogue()])


def _conformite_regles_avant_apres(avant, apres):
    mesures = ["Nb contrôlées", "Nb non conformes", "Taux conformité", "Statut"]
    return avant["conformite_regles"][["Règle", "Table", "Attribut", "Dimension", "Qualification", "Catégorie", "Description"] + mesures].merge(
        apres["conformite_regles"][["Règle"] + mesures], on="Règle", suffixes=(" (avant)", " (après)"))


def _feuilles_conformite(avant, apres):
    """Sépare les règles suivies dans le métamodèle des contrôles complémentaires."""
    regles = _conformite_regles_avant_apres(avant, apres)
    hors_regles = ~regles["Qualification"].isin(QUALIFICATIONS_METAMODELE)

    def suivies(df):
        return df[df["Qualification"].isin(QUALIFICATIONS_METAMODELE)]

    return {
        "Conf_Dimensions": pd.concat([avant["conformite_dimensions"], apres["conformite_dimensions"]], ignore_index=True),
        "Conf_Regles": regles[~hors_regles],
        "Conf_Attributs": pd.concat([avant["conformite_attributs"], apres["conformite_attributs"]], ignore_index=True),
        "Anomalies": suivies(avant["anomalies"]),
        "Anomalies_Residuelles": suivies(apres["anomalies"]),
        "Controles_Complementaires": regles[hors_regles],
        "Anomalies_Complementaires": pd.concat([df[~df["Qualification"].isin(QUALIFICATIONS_METAMODELE)] for df in (avant["anomalies"], apres["anomalies"])],
                                               ignore_index=True),
    }


def _definitions(lignes):
    return pd.DataFrame(lignes, columns=COLONNES_DEFINITIONS)


def ecrire_metadonnees(chemin, evaluations, objets):
    """COMPLETUDE.ods et CONFORMITE.ods : uniquement l'historique du métamodèle."""
    return _ecrire(chemin, {FEUILLE_EVALUATION: evaluations, FEUILLE_OBJET: objets})


def ecrire_analyse(chemin, d):
    """d : dictionnaire des résultats du pipeline (voir pipeline.exporter)."""
    avant, apres = d["avant"], d["apres"]
    sens = d["sensibilite"].set_index(["Cible", "Clé", "Scénario"])["Conso_moyenne_annuelle"].unstack("Scénario").reset_index()
    feuilles = {
        "Lisez-moi": lisez_moi(),
        "Suivi_Problemes": pd.concat([suivi_completude(avant, apres), suivi_conformite(avant, apres)], ignore_index=True),
        "Valeurs_Manquantes": valeurs_manquantes(avant, apres, d["brut"]),
        "Codes_Postaux": codes_postaux(d["journal"]),
        "Definitions": _definitions(DEFINITIONS_COMPLETUDE + DEFINITIONS_CONFORMITE),
        "Synthese": pd.concat([avant["synthese"], apres["synthese"]], ignore_index=True),
        "Schema": d["schema"],
        "Regles": _table_regles(),
        "Compl_Attributs": _avant_apres(avant["completude_attributs"], apres["completude_attributs"], ["Table", "Attribut"],
                                        ["Nb manquantes", "Taux complétude", "Statut"]),
        "Compl_Enregistrements": avant["completude_enregistrements"],
        "Compl_Relations": pd.concat([avant["completude_relations"], apres["completude_relations"]], ignore_index=True),
        "Compl_Inter_Sources": d["rattachement"]["inter_sources"],
        **_feuilles_conformite(avant, apres),
        "Journal_Corrections": d["journal"],
        "Doublons_Synthese": d["doublons"]["synthese"],
        "Doublons_Detail": d["doublons"]["table"],
        "Coherence": d["coherence"],
        "Audit_Cibles": d["audit"]["resultats"],
        "Anomalies_Cibles": d["audit"]["anomalies"],
        "Cible_IRIS_Paris": d["cibles"]["Consommation_IRIS_Paris"],
        "Cible_IRIS_Evry": d["cibles"]["Consommation_IRIS_Evry"],
        "Cible_CSP": d["cibles"]["Consommation_CSP"],
        "Sensibilite": sens,
        "Donnees_Conso": d["rattachement"]["conso_integree"],
        "Donnees_Personnes": d["doublons"]["personnes"],
        "Donnees_CSP": d["propres"]["CSP"],
        "Donnees_IRIS": d["propres"]["IRIS"],
    }
    return _ecrire(chemin, feuilles)


def ecrire_cibles(chemin, cibles, audit):
    """Classeur livrable : schéma exact du sujet, dictionnaire des données et contrôle qualité."""
    lo, hi = PLAGE_KWH_AN
    infos = pd.DataFrame([
        ("Objet", "Objets cibles du schéma « Consommation d'énergie » (sujet, p. 4)."),
        ("Généré par", f"pipeline_airflow/run_local.py, le {datetime.now():%d/%m/%Y %H:%M}."),
        ("Unité", "Conso_moyenne_annuelle est une énergie en kWh/an (et non une puissance en kW)."),
        ("Règle de conversion", "NB_KW_Jour × facteur d'unité (0,001 Paris, 1 Evry) × 365"),
        ("Plausibilité", f"{lo:,.0f} à {hi:,.0f} kWh/an ; plage usuelle d'un logement {PLAGE_USUELLE_KWH_AN[0]:,.0f} à "
                         f"{PLAGE_USUELLE_KWH_AN[1]:,.0f} kWh/an".replace(",", " ")),
        ("Valeur nulle", "Aucune consommation exploitable pour cette clé (voir Controle_Qualite)."),
        ("Détail", "Feuilles *_Detail : nombre d'observations, complétude, salaire imputé."),
    ], columns=["Rubrique", "Contenu"])
    feuilles = {"Lisez-moi": infos}
    for c, df in strict(cibles).items():
        feuilles[c] = df
    for c in CIBLES:
        feuilles[f"{c.replace('Consommation_', '')}_Detail"] = cibles[c]
    feuilles["Dictionnaire"] = pd.DataFrame(DICTIONNAIRE, columns=["Cible", "Attribut", "Type", "Unité", "Définition"])
    feuilles["Controle_Qualite"] = audit["resultats"]
    feuilles["Anomalies"] = audit["anomalies"]
    return _ecrire(chemin, feuilles)
