"""Métadonnées d'évaluation, au format de « structure métadonnées.jpeg ».

Evaluation    : ID, facteur, datetime, metrique, resultat, total_conformes, total_lignes
Objet_evalue  : ID, Source, Attribut, ID_Evaluation, Réf

Métriques (Définitions Complétude et Conformité.rtf), resultat en pourcentage :
Taux_completude = valeurs renseignées / valeurs attendues x 100
Taux_validite   = valeurs conformes / valeurs non nulles contrôlées x 100

total_lignes est le dénominateur de la métrique calculée, recalculé pour chaque évaluation.
Réf = True désigne la table de référence de l'évaluation, quand il y en a une.
La conformité compte une évaluation par objet et par règle, pour ne pas mélanger les taux (prd.md).

La mesure avant nettoyage et la mesure après nettoyage sont deux lignes de même métrique,
distinguées par datetime. Chaque exécution s'ajoute aux précédentes.
"""
import logging
import re

import pandas as pd

from .regles import QUALIFICATIONS_METAMODELE

log = logging.getLogger(__name__)

COLONNES_EVALUATION = ["ID", "facteur", "datetime", "metrique", "resultat", "total_conformes", "total_lignes"]
COLONNES_OBJET = ["ID", "Source", "Attribut", "ID_Evaluation", "Réf"]
FEUILLE_EVALUATION, FEUILLE_OBJET = "Evaluation", "Objet_evalue"
COMPLETUDE, CONFORMITE = "Complétude", "Conformité"
PREFIXES = {COMPLETUDE: "COMP", CONFORMITE: "CONF"}
TAUX_COMPLETUDE, TAUX_VALIDITE = "Taux_completude", "Taux_validite"
TOUS_LES_ATTRIBUTS = "*"
FORMAT_DATE = "%d/%m/%Y %H:%M:%S"   # format européen ; les millisecondes séparent les mesures avant et après


def horodatage(quand):
    return f"{quand.strftime(FORMAT_DATE)}.{quand.microsecond // 1000:03d}"

# Données nécessaires aux jointures et aux calculs, d'après la définition de la métrique
ATTRIBUTS_NECESSAIRES = {"Adresse", "CSP", "Nom_Rue", "Code_Postal", "NB_KW_Jour", "ID_CSP", "Salaire_Moyen"}

# Contrôle inter-sources -> (attribut de la colonne Source, attribut de la colonne Référence)
ATTRIBUTS_INTER_SOURCES = {
    "Adresses de consommation rattachées à un IRIS": ("ID_Adr", "ID_Rue"),
    "Rues de consommation présentes dans IRIS": ("Nom_Rue", "ID_Rue"),
    "IRIS disposant d'au moins une consommation exploitable": ("ID_IRIS", "NB_KW_Jour"),
    "Adresses de consommation exploitables (valeur valide)": ("NB_KW_Jour", None),
    "Adresses de consommation ayant au moins un habitant connu": ("ID_Adr", "Adresse"),
    "Personnes appariées à une adresse de consommation": ("Adresse", "ID_Adr"),
    "Personnes dont la CSP est rattachée au référentiel S3": ("CSP", "ID_CSP"),
    "Personnes exploitables pour Consommation_CSP (adresse + conso + CSP)": (TOUS_LES_ATTRIBUTS, None),
    "Groupes PCS 2020 (1-8) couverts par le référentiel S3": ("ID_CSP", "Groupe"),
}

# Règle de conformité -> objet de référence
REFERENCES_REGLES = {
    "PP09": ("CSP", "ID_CSP"), "PE09": ("CSP", "ID_CSP"), "PP10": ("CSP", "ID_CSP"), "PE10": ("CSP", "ID_CSP"),
    "SY07": ("Consommation_Evry", "ID_Adr"), "SY08": ("Population_Evry", "ID_Personne"),
    "SY09": ("IRIS", "ID_Rue"), "SY10": ("IRIS", "ID_Rue"), "SY11": ("IRIS", "ID_Ville"), "SY12": ("IRIS", "ID_Ville"),
    "SY13": ("Consommation_Paris", "ID_Adr"), "SY14": ("Consommation_Evry", "ID_Adr"),
}


class Registre:
    """Évaluations d'une exécution, dans l'ordre chronologique, avant attribution des identifiants."""

    def __init__(self, facteur):
        self.facteur = facteur
        self.mesures = []

    def ajouter(self, quand, metrique, total_conformes, total_lignes, objets):
        self.mesures.append((quand, metrique, int(total_conformes), int(total_lignes), objets))


def completude(mesures, inter_sources, cibles):
    """mesures : [(horodatage, résultats)] dans l'ordre chronologique ; cibles : (horodatage, résultats)."""
    reg = Registre(COMPLETUDE)
    for quand, res in mesures:
        for r in res["completude_attributs"].to_dict("records"):
            if r["Attribut"] in ATTRIBUTS_NECESSAIRES:
                reg.ajouter(quand, f"{TAUX_COMPLETUDE} (attribut)", r["Nb renseignées"], r["Nb lignes"],
                            [(r["Table"], r["Attribut"], False)])
        for r in res["completude_relations"].to_dict("records"):
            objet = [(r["Table"], TOUS_LES_ATTRIBUTS, False)]
            reg.ajouter(quand, f"{TAUX_COMPLETUDE} (enregistrement)", r["Nb tuples complets"], r["Nb tuples"], objet)
            reg.ajouter(quand, f"{TAUX_COMPLETUDE} (relation)", r["Nb valeurs renseignées"], r["Nb valeurs attendues"], objet)
    quand = mesures[-1][0]   # le rattachement porte sur les sources nettoyées
    for r in inter_sources.to_dict("records"):
        reg.ajouter(quand, f"{TAUX_COMPLETUDE} (inter-sources : {r['Contrôle']})", r["Nb trouvés"], r["Nb attendus"],
                    _objets_inter_sources(r))
    quand, res = cibles
    for r in res.to_dict("records"):
        reg.ajouter(quand, f"{TAUX_COMPLETUDE} (table cible)", r["Nb renseignées"], r["Nb lignes"], [(r["Cible"], r["Attribut"], False)])
    return reg


def _objets_inter_sources(r):
    attribut, attribut_ref = ATTRIBUTS_INTER_SOURCES[r["Contrôle"]]
    objets = [(r["Source"], attribut, False)]
    if attribut_ref is not None:
        reference = "Nomenclature PCS 2020" if r["Référence"] == "Nomenclature INSEE" else r["Référence"]
        objets.append((reference, attribut_ref, True))
    return objets


def _objets_regle(r):
    objets = [(r["Table"], r["Attribut"], False)]
    if r["Règle"] in REFERENCES_REGLES:
        objets.append((*REFERENCES_REGLES[r["Règle"]], True))
    return objets


def conformite(mesures, cibles):
    """mesures : [(horodatage, résultats)] dans l'ordre chronologique ; cibles : (horodatage, résultats)."""
    reg = Registre(CONFORMITE)
    for quand, res in mesures:
        for r in res["conformite_regles"].to_dict("records"):
            if r["Qualification"] in QUALIFICATIONS_METAMODELE:
                reg.ajouter(quand, f"{TAUX_VALIDITE} (règle {r['Règle']} : {r['Description']})", r["Nb conformes"],
                            r["Nb contrôlées"], _objets_regle(r))
    quand, res = cibles
    for r in res.to_dict("records"):
        reg.ajouter(quand, f"{TAUX_VALIDITE} (règle {r['Règle']} : {r['Description']})", r["Nb conformes"], r["Nb contrôlées"],
                    [(r["Cible"], r["Attribut"], False)])
    return reg


def lire_historique(chemin):
    """Feuilles Evaluation et Objet_evalue du classeur existant, vides à la première exécution."""
    vides = pd.DataFrame(columns=COLONNES_EVALUATION), pd.DataFrame(columns=COLONNES_OBJET)
    if not chemin.exists():
        return vides
    with pd.ExcelFile(chemin, engine="odf") as x:
        if not {FEUILLE_EVALUATION, FEUILLE_OBJET} <= set(x.sheet_names):
            return vides
        return (pd.read_excel(x, sheet_name=FEUILLE_EVALUATION, dtype=object),
                pd.read_excel(x, sheet_name=FEUILLE_OBJET, dtype=object))


def _suivant(ids):
    return 1 + max((int(re.search(r"\d+$", str(i)).group()) for i in ids), default=0)


def historiser(reg, chemin):
    """Ajoute les évaluations de l'exécution à l'historique et attribue leurs identifiants."""
    evaluations, objets = lire_historique(chemin)
    prefixe = PREFIXES[reg.facteur]
    n_eval, n_obj = _suivant(evaluations["ID"]), _suivant(objets["ID"])
    nouvelles, nouveaux = [], []
    for quand, metrique, conformes, lignes, liste in reg.mesures:
        id_eval = f"{prefixe}-E{n_eval:06d}"
        n_eval += 1
        resultat = round(conformes / lignes * 100, 2) if lignes else None
        nouvelles.append((id_eval, reg.facteur, horodatage(quand), metrique, resultat, conformes, lignes))
        for source, attribut, ref in liste:
            nouveaux.append((f"{prefixe}-O{n_obj:06d}", source, attribut, id_eval, ref))
            n_obj += 1
    log.info("%s : %d évaluations et %d objets ajoutés à l'historique (%d évaluations déjà présentes)",
             reg.facteur, len(nouvelles), len(nouveaux), len(evaluations))
    return _empiler(evaluations, nouvelles, COLONNES_EVALUATION), _empiler(objets, nouveaux, COLONNES_OBJET)


def _empiler(historique, lignes, colonnes):
    nouveau = pd.DataFrame(lignes, columns=colonnes)
    return nouveau if historique.empty else pd.concat([historique, nouveau], ignore_index=True)

