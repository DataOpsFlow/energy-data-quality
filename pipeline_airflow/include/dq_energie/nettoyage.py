"""Amélioration de la qualité : corrections, harmonisation et marquage, avec journal.

Les lignes ne sont jamais supprimées : l'index d'origine est conservé (traçabilité vers
la ligne source) et les valeurs non corrigeables sont marquées pour être exclues des agrégats.
"""
import re

import pandas as pd

from .config import (CP_IRIS_PARIS, CP_VILLE, CSP_HORS_S3, CSP_TEXTE_VERS_ID, IDENTIFIANTS, LIBELLES_PCS,
                     PLAGE_KWH_JOUR, PROFILS_LOGEMENT, VILLE_TABLE, Parametres)
from .normalisation import cle, decoupe_voie, est_entier, est_vide, nettoie_espaces, nombre, parse_adresse, sans_accents, texte
from .regles import codes_rue, similarite


class Journal:
    def __init__(self, table):
        self.table = table
        self.lignes = []

    def note(self, df, idx, attribut, avant, apres, action, motif):
        self.lignes.append({"Table": self.table, "Ligne source": idx + 2,
                            "Identifiant": texte(df.at[idx, IDENTIFIANTS[self.table]]),
                            "Attribut": attribut, "Avant": None if est_vide(avant) else str(avant),
                            "Après": None if est_vide(apres) else str(apres), "Action": action, "Motif": motif})

    def df(self):
        return pd.DataFrame(self.lignes, columns=["Table", "Ligne source", "Identifiant", "Attribut", "Avant",
                                                  "Après", "Action", "Motif"])


def _trim(df, cols, j):
    for c in cols:
        for idx, v in df[c].items():
            n = nettoie_espaces(v)
            if isinstance(v, str) and n != v:
                df.at[idx, c] = n
                j.note(df, idx, c, repr(v), repr(n), "Suppression espaces superflus", "Syntaxe")


# ---------------------------------------------------------------- Consommation

def profil_logement(kwh_jour):
    """Profil de consommation usuel (référentiel ANALYSE_PERSO) correspondant à une valeur en kWh/jour."""
    if pd.isna(kwh_jour):
        return None
    for borne, libelle in PROFILS_LOGEMENT:
        if kwh_jour < borne:
            return libelle
    return "Hors plage plausible (≥ 60 kWh/j)"


def _corrige_cp(df, ville, j):
    valides = CP_VILLE[ville]
    cp_txt = df["Code_Postal"].map(texte)
    rue = df["Nom_Rue"].map(cle)
    ok = cp_txt.isin(valides)
    mode_rue = cp_txt[ok].groupby(rue[ok]).agg(lambda s: s.value_counts().index[0])
    nouveau = []
    for idx, v in cp_txt.items():
        if v in valides:
            nouveau.append(v)
            continue
        candidat = re.sub(r"\D", "", v or "")[:5]
        meme_rue = mode_rue.get(rue[idx])
        if candidat not in valides or meme_rue not in (None, candidat):
            nouveau.append(v)
            j.note(df, idx, "Code_Postal", v, v, "Code postal non corrigé", "Bon code non confirmé : valeur conservée et signalée")
            continue
        nouveau.append(candidat)
        preuve = ("5 premiers chiffres identiques au code des autres lignes de la rue" if meme_rue
                  else "5 premiers chiffres dans le domaine de la commune ; aucune autre ligne pour cette rue")
        j.note(df, idx, "Code_Postal", v, candidat, "Correction code postal", f"Confirmé : {preuve}")
    df["Code_Postal"] = pd.Series(nouveau, index=df.index, dtype=object)


def _recode_id_adr(df, j):
    code, proprietaire = codes_rue(df)
    rues = df["Nom_Rue"].map(cle)
    code_de_rue = {r: c for c, r in proprietaire.items()}
    for idx in df.index:
        c, r = code[idx], rues[idx]
        if pd.isna(c) or proprietaire.get(c) == r:
            continue
        nouveau_code = code_de_rue.get(r) or sans_accents(r).replace(" ", "")[:2].capitalize()
        nouveau = f"{texte(df.at[idx, 'N'])}{nouveau_code}"
        j.note(df, idx, "ID_Adr", df.at[idx, "ID_Adr"], nouveau, "Recodage identifiant",
               f"Code « {c} » déjà attribué à la rue {proprietaire.get(c)} ; code de la rue {r} = « {nouveau_code} »")
        df.at[idx, "ID_Adr"] = nouveau


def nettoyer_consommation(df, table, p: Parametres):
    ville = VILLE_TABLE[table]
    j = Journal(table)
    df = df.copy()
    _trim(df, ["Nom_Rue"], j)
    for idx, v in df["Nom_Rue"].items():
        n = sans_accents(v).upper() if isinstance(v, str) else v
        if n != v:
            df.at[idx, "Nom_Rue"] = n
            j.note(df, idx, "Nom_Rue", v, n, "Normalisation casse/accents", "Format")
    if df["ID_Adr"].map(lambda v: isinstance(v, str)).all():
        _recode_id_adr(df, j)
    _corrige_cp(df, ville, j)

    df["Ville"] = ville
    voies = df["Nom_Rue"].map(decoupe_voie)
    df["Type_Voie"] = voies.map(lambda t: t[0])
    df["Rue_Cle"] = voies.map(lambda t: t[1])

    facteur = p.facteur_unite_paris if ville == "Paris" else 1.0
    df["NB_KW_Jour_Source"] = df["NB_KW_Jour"]
    df["NB_KW_Jour"] = df["NB_KW_Jour"].map(lambda v: None if est_vide(v) else round(float(v) * facteur, 6)).astype("Float64")
    if facteur != 1.0:
        for idx in df.index[df["NB_KW_Jour"].notna()]:
            j.note(df, idx, "NB_KW_Jour", df.at[idx, "NB_KW_Jour_Source"], df.at[idx, "NB_KW_Jour"],
                   "Harmonisation d'échelle", f"Valeurs ~1000× supérieures à Evry : Wh/jour → kWh/jour (×{facteur:g})")

    lo, hi = PLAGE_KWH_JOUR
    statut = []
    for idx, v in df["NB_KW_Jour"].items():
        if pd.isna(v):
            statut.append("manquante")
            j.note(df, idx, "NB_KW_Jour", None, None, "Marquage – non imputée",
                   "Consommation absente : ligne exclue des moyennes (pas d'imputation)")
        elif not lo <= v <= hi:
            statut.append("aberrante")
            j.note(df, idx, "NB_KW_Jour", v, v, "Marquage valeur aberrante",
                   f"Hors plage plausible [{lo}; {hi:g}] kWh/j" + (" ; exclue des moyennes" if p.exclure_aberrants else ""))
        else:
            statut.append("valide")
    df["Statut_Conso"] = statut
    df["Profil_Logement"] = df["NB_KW_Jour"].map(profil_logement)
    df["Utilisable"] = (df["Statut_Conso"] == "valide") | ((df["Statut_Conso"] == "aberrante") & (not p.exclure_aberrants))
    df["Conso_Annuelle_kWh"] = (df["NB_KW_Jour"] * 365).round(2)
    return df, j.df()


# ---------------------------------------------------------------- CSP (S3)

def nettoyer_csp(df, p: Parametres):
    j = Journal("CSP")
    df = df.copy()
    if "Salair_Moyen" in df.columns:
        df = df.rename(columns={"Salair_Moyen": "Salaire_Moyen"})
        j.lignes.append({"Table": "CSP", "Ligne source": 1, "Identifiant": None, "Attribut": "Salair_Moyen",
                         "Avant": "Salair_Moyen", "Après": "Salaire_Moyen", "Action": "Renommage attribut",
                         "Motif": "Nom d'attribut non conforme au schéma S3"})
    _trim(df, ["Desc"], j)
    for idx, row in df.iterrows():
        code = int(row["ID_CSP"]) if est_entier(row["ID_CSP"]) else None
        officiel = LIBELLES_PCS.get(code)
        if officiel and row["Desc"] != officiel and similarite(row["Desc"], officiel) >= 0.9:
            j.note(df, idx, "Desc", row["Desc"], officiel, "Correction libellé", "Coquille par rapport au libellé PCS 2020")
            df.at[idx, "Desc"] = officiel
    for c in ("Salaire_Moyen", "Salaire_Min", "Salaire_Max"):
        for idx, v in df[c].items():
            n = nombre(v)
            if isinstance(v, str) and n is not None:
                j.note(df, idx, c, repr(v), int(n), "Conversion de type", "Nombre stocké en texte avec séparateur de milliers")
        df[c] = df[c].map(nombre).astype("Float64")

    df["Salaire_Moyen_Impute"] = False
    if p.imputer_salaire:
        complets = df.dropna(subset=["Salaire_Moyen", "Salaire_Max"])
        ratio = float((complets["Salaire_Moyen"] / complets["Salaire_Max"]).median())
        for idx in df.index[df["Salaire_Moyen"].isna() & df["Salaire_Max"].notna()]:
            estime = round(float(df.at[idx, "Salaire_Max"]) * ratio, -1)
            df.at[idx, "Salaire_Moyen"] = estime
            df.at[idx, "Salaire_Moyen_Impute"] = True
            j.note(df, idx, "Salaire_Moyen", None, int(estime), "Imputation",
                   f"Salaire_Max × ratio médian Moyen/Max des autres CSP ({ratio:.4f}) ; valeur marquée imputée")
    return df, j.df()


# ---------------------------------------------------------------- IRIS (S4)

def nettoyer_iris(df):
    j = Journal("IRIS")
    df = df.copy()
    _trim(df, ["ID_Rue", "ID_Ville", "ID_IRIS"], j)
    for idx, v in df["ID_Rue"].items():
        n = sans_accents(v).upper() if isinstance(v, str) else v
        if n != v:
            df.at[idx, "ID_Rue"] = n
            j.note(df, idx, "ID_Rue", v, n, "Normalisation casse/accents", "Aligner sur la convention de Nom_Rue")
    # Une même IRIS ne doit avoir qu'une graphie : on retient la graphie en casse mixte
    cles = df["ID_IRIS"].map(cle)
    for k, g in df.groupby(cles)["ID_IRIS"]:
        mixtes = [v for v in g if v != v.upper() and v != v.lower()]
        canon = mixtes[0] if mixtes else g.iloc[0].title()
        for idx, v in g.items():
            if v != canon:
                df.at[idx, "ID_IRIS"] = canon
                j.note(df, idx, "ID_IRIS", v, canon, "Unification libellé", f"Même IRIS que « {canon} » (casse différente)")
    df["Rue_Cle"] = df["ID_Rue"].map(cle)
    df["CP"] = [CP_IRIS_PARIS.get(cle(i)) if v == "Paris" else None for i, v in zip(df["ID_IRIS"], df["ID_Ville"])]
    for idx in df.index[df[["ID_Rue", "ID_Ville"]].map(cle).duplicated(keep=False)]:
        j.note(df, idx, "CP", None, df.at[idx, "CP"], "Enrichissement",
               "Rue rattachée à plusieurs IRIS : ajout de l'arrondissement (INSEE) pour lever l'ambiguïté")
    return df, j.df()


# ---------------------------------------------------------------- Population

def _transcode_csp(v):
    """Renvoie (code S3 ou None, motif)."""
    if est_entier(v):
        code = int(v)
        return (code, "code S3") if code in LIBELLES_PCS and code <= 6 else (None, "code hors référentiel S3")
    k = cle(v)
    if k in CSP_TEXTE_VERS_ID:
        return CSP_TEXTE_VERS_ID[k], "libellé transcodé"
    for code, lib in LIBELLES_PCS.items():
        if k == cle(lib) and code <= 6:
            return code, "libellé officiel"
    if k in CSP_HORS_S3:
        pcs = CSP_HORS_S3[k]
        return None, f"PCS {pcs} « {LIBELLES_PCS[pcs]} » absent du référentiel S3"
    return None, "libellé inconnu"


def nettoyer_population(df, table, conso_propre):
    ville = VILLE_TABLE[table]
    j = Journal(table)
    df = df.copy()
    _trim(df, ["Nom", "Prénom", "Adresse"], j)

    # CP connu par (rue, numéro) puis par rue dans les consommations nettoyées
    cp_adr = {(r, int(n)): cp for r, n, cp in zip(conso_propre["Rue_Cle"], conso_propre["N"], conso_propre["Code_Postal"]) if cp}
    cp_rue = conso_propre.dropna(subset=["Code_Postal"]).groupby("Rue_Cle")["Code_Postal"].agg(lambda s: s.value_counts().index[0])

    composantes = {k: [] for k in ("Num", "Ext", "Type_Voie", "Rue_Cle", "CP", "CP_Adresse_Source")}
    for idx, v in df["Adresse"].items():
        a = parse_adresse(v)
        if a is None:
            for k in composantes:
                composantes[k].append(None)
            if est_vide(v):
                j.note(df, idx, "Adresse", None, None, "Marquage – non imputée",
                       "Adresse absente : personne exclue de Consommation_CSP")
            continue
        cp = a["cp"] or cp_adr.get((a["rue_cle"], a["num"])) or cp_rue.get(a["rue_cle"])
        canon = f"{ville}, {cp}, {a['num']}{a['ext'] or ''} {a['type_voie'] or 'rue'} {a['voie']}"
        if canon != v:
            motif = "Format harmonisé « Ville, CP, N type voie »" + ("" if a["cp"] else " ; CP ajouté depuis la source Consommation")
            j.note(df, idx, "Adresse", v, canon, "Standardisation adresse", motif)
            df.at[idx, "Adresse"] = canon
        for k, val in zip(composantes, (a["num"], a["ext"], a["type_voie"], a["rue_cle"], cp, a["cp"])):
            composantes[k].append(val)
    for k, vals in composantes.items():
        df[k] = pd.Series(vals, index=df.index, dtype=object)

    # Une CSP absente du référentiel n'est pas remplacée : sa valeur reste dans CSP, sans ID_CSP
    df["CSP_Source"] = df["CSP"]
    codes = []
    for idx, v in df["CSP"].items():
        code, motif = _transcode_csp(v)
        codes.append(code)
        if code is None:
            j.note(df, idx, "CSP", v, v, "Marquage – à valider", f"{motif} ; valeur conservée, exclue de Consommation_CSP")
        elif not est_entier(v):
            j.note(df, idx, "CSP", v, code, "Transcodage", f"Libellé libre → ID_CSP ({motif})")
            df.at[idx, "CSP"] = code
    df["ID_CSP"] = pd.Series(codes, index=df.index, dtype="Int64")
    return df, j.df()
