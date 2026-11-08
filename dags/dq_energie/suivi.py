"""Suivi des problèmes listés dans prd.md : constat, traitement et résultat, un par un."""
import pandas as pd

from .normalisation import cle

COLONNES = ["Problème", "Priorité", "Table", "Attribut", "Avant", "Après", "Traitement", "Statut"]

# Problème, priorité, table, attribut, traitement
COMPLETUDE = [
    ("Complétude A", "Haute", "Consommation_Evry", "NB_KW_Jour",
     "Aucune autre source ne contient ces valeurs. Elles ne sont ni imputées ni remplacées par zéro : marquées « manquante » et exclues des moyennes."),
    ("Complétude B", "Haute", "Population_Evry", "Adresse",
     "Aucune source ne donne ces adresses à Evry. Les personnes sont signalées dans Valeurs_Manquantes et exclues de Consommation_CSP."),
    ("Complétude C", "Haute", "CSP", "Salaire_Moyen",
     "Estimé par Salaire_Max × ratio médian Moyen/Max des autres CSP. Valeur marquée par Salaire_Moyen_Impute et tracée dans Journal_Corrections."),
]

# Problème, priorité, règle, traitement
CONFORMITE = [
    ("Conformité A", "Haute", "CP08", "Détecté puis corrigé, car le bon code est confirmé (voir Codes_Postaux)."),
    ("Conformité A", "Haute", "CE08", "Détectés puis corrigés, car le bon code est confirmé (voir Codes_Postaux)."),
    ("Conformité B", "Moyenne", "SY05", "Colonne Salair_Moyen renommée Salaire_Moyen au nettoyage."),
    ("Conformité C", "Complémentaire", "PP06", "TRIM des espaces superflus."),
    ("Conformité C", "Complémentaire", "PE06", "TRIM des espaces superflus."),
    ("Conformité C", "Complémentaire", "PE04", "TRIM des espaces superflus."),
    ("Conformité C", "Complémentaire", "CS03", "TRIM des espaces superflus."),
    ("Conformité D", "À valider", "PP10", "Etudiant et Retraitée sont conservés tels quels et exclus de Consommation_CSP, en attendant la décision du groupe."),
    ("Conformité D", "Non comptée", "PP09", "CSP en texte à Paris, code à Evry : différence de représentation, pas une erreur. Libellés transcodés vers ID_CSP pour les calculs."),
    ("Conformité E", "Complémentaire", "IR01", "Convention retenue : majuscules sans accent, comme Nom_Rue."),
    ("Conformité E", "Complémentaire", "IR03", "Convention retenue : une seule graphie par IRIS, en casse mixte."),
    ("Conformité E", "Complémentaire", "PP11", "Convention retenue : séparateur « , » suivi d'un espace."),
    ("Conformité E", "Complémentaire", "CS04", "Libellé remplacé par le libellé officiel PCS 2020, dont « algricultrices »."),
    ("Salaires", "Non comptée", "CS06", "Montants en texte acceptés : seule la conversion en nombre est contrôlée."),
    ("Salaires", "Non comptée", "CS07", "Montants en texte acceptés : seule la conversion en nombre est contrôlée."),
]


def _compte(ok, total):
    return f"{ok}/{total} ({ok / total * 100:.2f} %)".replace(".", ",") if total else "non évaluable"


def suivi_completude(avant, apres):
    a = avant["completude_attributs"].set_index(["Table", "Attribut"])
    b = apres["completude_attributs"].set_index(["Table", "Attribut"])
    lignes = []
    for probleme, priorite, table, attribut, traitement in COMPLETUDE:
        ra, rb = a.loc[(table, attribut)], b.loc[(table, attribut)]
        statut = "Estimé et tracé" if rb["Nb manquantes"] == 0 else "Signalé, non récupérable"
        lignes.append((probleme, priorite, table, attribut, _compte(ra["Nb renseignées"], ra["Nb lignes"]),
                       _compte(rb["Nb renseignées"], rb["Nb lignes"]), traitement, statut))
    return pd.DataFrame(lignes, columns=COLONNES)


def _statut_regle(ra, rb):
    if rb["Nb non conformes"] > 0:
        return "À valider par le groupe" if rb["Qualification"].startswith("À valider") else "Non comptée comme erreur"
    return "Corrigé" if ra["Nb non conformes"] > 0 else "Conforme"


def suivi_conformite(avant, apres):
    a, b = (r["conformite_regles"].set_index("Règle") for r in (avant, apres))
    lignes = []
    for probleme, priorite, regle, traitement in CONFORMITE:
        ra, rb = a.loc[regle], b.loc[regle]
        statut = "Non comptée comme erreur" if priorite == "Non comptée" else _statut_regle(ra, rb)
        lignes.append((f"{probleme} ({regle})", priorite, ra["Table"], ra["Attribut"], _compte(ra["Nb conformes"], ra["Nb contrôlées"]),
                       _compte(rb["Nb conformes"], rb["Nb contrôlées"]), traitement, statut))
    return pd.DataFrame(lignes, columns=COLONNES)


def _autre_source(table, ligne, brut):
    """Cherche une personne de même nom et prénom dans l'autre table de population."""
    autre = "Population_Paris" if table == "Population_Evry" else "Population_Evry"
    df, r = brut[autre], brut[table].iloc[ligne - 2]
    meme = df[(df["Nom"].map(cle) == cle(r["Nom"])) & (df["Prénom"].map(cle) == cle(r["Prénom"]))]
    if meme.empty:
        return "Aucune autre source"
    return f"Présente dans {autre} ({meme['Adresse'].iloc[0].strip()}) : adresse d'une autre commune, non reportée"


def valeurs_manquantes(avant, apres, brut):
    """Une ligne par valeur manquante dans les sources, avec la recherche effectuée et le résultat."""
    restants = apres["completude_enregistrements"].dropna(subset=["Attributs manquants"])
    encore = {(r["Table"], r["Ligne source"]): r["Attributs manquants"] for r in restants.to_dict("records")}
    lignes = []
    for r in avant["completude_enregistrements"].dropna(subset=["Attributs manquants"]).to_dict("records"):
        table, ligne = r["Table"], r["Ligne source"]
        population = table.startswith("Population")
        personne = f"{brut[table].iloc[ligne - 2]['Nom'].strip()} {brut[table].iloc[ligne - 2]['Prénom'].strip()}" if population else None
        for attribut in r["Attributs manquants"].split(", "):
            lignes.append({"Table": table, "Ligne source": ligne, "Identifiant": r["Identifiant"], "Personne": personne, "Attribut": attribut,
                           "Recherche": _autre_source(table, ligne, brut) if population else "Aucune autre source",
                           "Résultat": "Toujours manquante, signalée" if attribut in encore.get((table, ligne), "") else "Estimée, tracée"})
    return pd.DataFrame(lignes)


def codes_postaux(journal):
    """Codes postaux hors format : valeur d'origine, valeur retenue et preuve de la correction."""
    j = journal[journal["Attribut"] == "Code_Postal"]
    return j.rename(columns={"Avant": "Valeur incorrecte", "Après": "Valeur retenue", "Motif": "Confirmation"})[
        ["Table", "Ligne source", "Identifiant", "Valeur incorrecte", "Valeur retenue", "Action", "Confirmation"]]
