"""Détection et élimination des doublons (intra-source et inter-sources)."""
import pandas as pd

from .config import Parametres
from .normalisation import cle, est_vide, texte

RANG_SOURCE = {"Population_Paris": 0, "Population_Evry": 1}   # S1 prioritaire en cas d'égalité


def _score(r):
    """Nombre d'informations exploitables portées par l'enregistrement."""
    return int(pd.notna(r["CSP"])) + int(pd.notna(r["ID_Adr"])) + int(pd.notna(r["Conso_Annuelle_Personne_kWh"]))


def dedoublonner(personnes):
    """Regroupe les personnes par (Nom, Prénom) normalisés.

    Dans chaque groupe, l'enregistrement le plus complet survit (égalité : source S1).
    Un groupe dont les CSP divergent est signalé comme homonyme probable et n'est pas fusionné.
    Le nombre d'occupants des logements n'est pas modifié : le doublon habite bien l'adresse déclarée,
    seule sa seconde contribution à la moyenne par CSP est retirée.
    """
    df = personnes.copy()
    df["Cle_Personne"] = df["Nom"].map(cle) + " " + df["Prénom"].map(cle)
    df["Score_Completude"] = df.apply(_score, axis=1)
    df["Statut_Doublon"] = "unique"
    df["Doublon_De"] = None
    lignes = []
    for k, g in df.groupby("Cle_Personne", sort=True):
        if len(g) < 2:
            continue
        ordre = g.assign(_rang=g["Source"].map(RANG_SOURCE)).sort_values(["Score_Completude", "_rang"], ascending=[False, True])
        survivant = ordre.index[0]
        csp_coherente = g["CSP"].dropna().nunique() <= 1
        nature = "intra-source" if g["Source"].nunique() == 1 else "inter-sources"
        if csp_coherente:
            df.loc[survivant, "Statut_Doublon"] = "survivant"
            for idx in ordre.index[1:]:
                df.loc[idx, "Statut_Doublon"] = "doublon éliminé"
                df.loc[idx, "Doublon_De"] = df.at[survivant, "ID_Personne"]
            decision = "fusion : survivant = enregistrement le plus complet" + (" (égalité → S1)" if ordre["Score_Completude"].nunique() == 1 else "")
        else:
            df.loc[g.index, "Statut_Doublon"] = "homonyme à vérifier"
            decision = "non fusionné : CSP divergentes"
        lignes.append({
            "Personne": f"{df.at[survivant, 'Nom']} {df.at[survivant, 'Prénom']}", "Type": nature, "Nb enregistrements": len(g),
            "Enregistrements": "; ".join(f"{s.split('_')[1]}:{i}" for s, i in zip(g["Source"], g["ID_Personne"])),
            "CSP par source": "; ".join(f"{s.split('_')[1]}:{'—' if pd.isna(c) else int(c)}" for s, c in zip(g["Source"], g["CSP"])),
            "Adresses": "; ".join(f"{s.split('_')[1]}:{'—' if est_vide(a) else a}" for s, a in zip(g["Source"], g["Adresse"])),
            "Exploitable (conso)": "; ".join(f"{s.split('_')[1]}:{'oui' if pd.notna(v) else 'non'}" for s, v in zip(g["Source"], g["Conso_Annuelle_Personne_kWh"])),
            "CSP cohérente": csp_coherente,
            "Survivant": df.at[survivant, "ID_Personne"] if csp_coherente else None,
            "Éliminés": ", ".join(df.loc[ordre.index[1:], "ID_Personne"]) if csp_coherente else None,
            "Décision": decision,
        })
    return df, pd.DataFrame(lignes)


def personnes_retenues(personnes, p: Parametres):
    if not p.eliminer_doublons:
        return personnes
    return personnes[personnes["Statut_Doublon"] != "doublon éliminé"]


def synthese_doublons(propres, conso_r, personnes):
    """Doublons par table : identifiants répétés, lignes identiques, clés naturelles répétées."""
    cles_naturelles = {
        "Consommation_Paris": ["Rue_Cle", "N"], "Consommation_Evry": ["Rue_Cle", "N"],
        "Population_Paris": ["Nom", "Prénom"], "Population_Evry": ["Nom", "Prénom"],
        "CSP": ["Desc"], "IRIS": ["ID_Rue", "ID_Ville", "CP"],
    }
    ids = {"Consommation_Paris": "ID_Adr", "Consommation_Evry": "ID_Adr", "Population_Paris": "ID_Personne",
           "Population_Evry": "ID_Personne", "CSP": "ID_CSP", "IRIS": None}
    lignes = []
    for t, df in propres.items():
        nat = df[cles_naturelles[t]].map(lambda v: cle(texte(v)) or "")
        lignes.append({"Table": t, "Nb lignes": len(df),
                       "Identifiants répétés": int(df[ids[t]].duplicated().sum()) if ids[t] else None,
                       "Lignes identiques": int(df.astype(str).duplicated().sum()),
                       "Clé naturelle répétée": int(nat.duplicated().sum()),
                       "Clé naturelle": " + ".join(cles_naturelles[t])})
    nb = int((personnes["Statut_Doublon"] == "doublon éliminé").sum())
    lignes.append({"Table": "Population_Paris ∪ Population_Evry", "Nb lignes": len(personnes),
                   "Identifiants répétés": int(personnes["ID_Personne"].duplicated().sum()), "Lignes identiques": 0,
                   "Clé naturelle répétée": nb, "Clé naturelle": "Nom + Prénom (inter-sources)"})
    return pd.DataFrame(lignes)
