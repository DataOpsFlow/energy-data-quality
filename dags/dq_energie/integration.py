"""Rattachements inter-sources, complétude référentielle et calcul des objets cibles."""
import pandas as pd

from .config import LIBELLES_PCS, VILLE_TABLE, Parametres
from .normalisation import texte


def rattacher_iris(conso, iris):
    """Rattache chaque adresse de consommation à un IRIS via (rue, ville) puis code postal."""
    ids, statuts = [], []
    for _, r in conso.iterrows():
        cand = iris[(iris["Rue_Cle"] == r["Rue_Cle"]) & (iris["ID_Ville"] == r["Ville"])]
        if len(cand) > 1:
            cand = cand[cand["CP"].isna() | (cand["CP"] == r["Code_Postal"])]
            statut = "rattaché (désambiguïsé par CP)" if len(cand) == 1 else None
        else:
            statut = "rattaché" if len(cand) == 1 else None
        if len(cand) == 1:
            ids.append(cand["ID_IRIS"].iloc[0])
            statuts.append(statut)
        else:
            ids.append(None)
            statuts.append("rue absente du référentiel IRIS" if cand.empty else "rattachement ambigu")
    out = conso.copy()
    out["ID_IRIS"] = ids
    out["Statut_IRIS"] = statuts
    return out


def rattacher_population(pop, conso, p: Parametres):
    """Apparie chaque personne à une adresse de consommation (rue normalisée + numéro)."""
    index = {(r, int(n)): i for r, n, i in zip(conso["Rue_Cle"], conso["N"], conso["ID_Adr"])}
    adr, statuts = [], []
    for _, r in pop.iterrows():
        if r["Rue_Cle"] is None:
            adr.append(None)
            statuts.append("adresse manquante")
            continue
        cle = (r["Rue_Cle"], int(r["Num"]))
        if r["Ext"]:
            if p.apparier_bis and cle in index:
                adr.append(index[cle])
                statuts.append(f"apparié approx. ({r['Num']}{r['Ext']} → {r['Num']})")
            else:
                adr.append(None)
                statuts.append(f"adresse {r['Num']}{r['Ext']} absente des consommations")
        elif cle in index:
            adr.append(index[cle])
            statuts.append("apparié")
        else:
            adr.append(None)
            statuts.append("adresse absente des consommations")
    out = pop.copy()
    out["ID_Adr"] = pd.Series(adr, index=pop.index, dtype=object)
    out["Statut_Adresse"] = statuts
    return out


def consommation_par_personne(pop_r, conso):
    """Consommation annuelle du logement répartie à parts égales entre ses occupants."""
    occupants = pop_r.dropna(subset=["ID_Adr"]).groupby("ID_Adr").size()
    c = conso.set_index("ID_Adr")
    out = pop_r.copy()
    out["Nb_Occupants"] = out["ID_Adr"].map(occupants)
    out["Conso_Logement_kWh"] = out["ID_Adr"].map(lambda a: c.at[a, "Conso_Annuelle_kWh"] if a in c.index and c.at[a, "Utilisable"] else None)
    out["Conso_Annuelle_Personne_kWh"] = (pd.to_numeric(out["Conso_Logement_kWh"]) / out["Nb_Occupants"]).round(2)
    return out


# ---------------------------------------------------------------- Complétude inter-sources

def _ligne(controle, source, reference, n_ok, n, detail):
    return {"Contrôle": controle, "Source": source, "Référence": reference, "Nb attendus": n,
            "Nb trouvés": n_ok, "Taux": round(n_ok / n, 4) if n else None, "Détail des manquants": detail or None}


def completude_inter_sources(conso_r, pop_r, iris, csp):
    L = []
    for ville in ("Paris", "Evry-Courcouronnes"):
        c = conso_r[conso_r["Ville"] == ville]
        p = pop_r[pop_r["Ville"] == ville]
        it = iris[iris["ID_Ville"] == ville]
        src_c, src_p = f"Consommation_{ville.split('-')[0]}", f"Population_{ville.split('-')[0]}"

        ok = c["ID_IRIS"].notna()
        L.append(_ligne("Adresses de consommation rattachées à un IRIS", src_c, "IRIS", int(ok.sum()), len(c),
                        "; ".join(f"{n} {r} ({s})" for n, r, s in zip(c.loc[~ok, "N"], c.loc[~ok, "Nom_Rue"], c.loc[~ok, "Statut_IRIS"]))))
        rues = c.drop_duplicates("Rue_Cle")
        ok_r = rues["ID_IRIS"].notna() | rues["Rue_Cle"].isin(it["Rue_Cle"])
        L.append(_ligne("Rues de consommation présentes dans IRIS", src_c, "IRIS", int(ok_r.sum()), len(rues),
                        ", ".join(rues.loc[~ok_r, "Nom_Rue"])))
        iris_ids = it["ID_IRIS"].drop_duplicates()
        couverts = iris_ids.isin(c.loc[c["Utilisable"], "ID_IRIS"])
        L.append(_ligne("IRIS disposant d'au moins une consommation exploitable", "IRIS", src_c, int(couverts.sum()), len(iris_ids),
                        ", ".join(iris_ids[~couverts])))
        ok_u = c["Utilisable"]
        L.append(_ligne("Adresses de consommation exploitables (valeur valide)", src_c, "-", int(ok_u.sum()), len(c),
                        "; ".join(f"{a} ({s})" for a, s in zip(c.loc[~ok_u, "ID_Adr"].map(texte), c.loc[~ok_u, "Statut_Conso"]))))
        habite = c["ID_Adr"].isin(p["ID_Adr"].dropna())
        L.append(_ligne("Adresses de consommation ayant au moins un habitant connu", src_c, src_p, int(habite.sum()), len(c),
                        ", ".join(c.loc[~habite, "ID_Adr"].map(texte))))
        ok_p = p["ID_Adr"].notna()
        L.append(_ligne("Personnes appariées à une adresse de consommation", src_p, src_c, int(ok_p.sum()), len(p),
                        "; ".join(f"{i} ({s})" for i, s in zip(p.loc[~ok_p, "ID_Personne"].map(texte), p.loc[~ok_p, "Statut_Adresse"]))))
        ok_csp = p["CSP"].notna()
        L.append(_ligne("Personnes dont la CSP est rattachée au référentiel S3", src_p, "CSP", int(ok_csp.sum()), len(p),
                        "; ".join(f"{i} ({v})" for i, v in zip(p.loc[~ok_csp, "ID_Personne"].map(texte), p.loc[~ok_csp, "CSP_Source"]))))
        ok_all = p["Conso_Annuelle_Personne_kWh"].notna() & ok_csp
        L.append(_ligne("Personnes exploitables pour Consommation_CSP (adresse + conso + CSP)", src_p, "-", int(ok_all.sum()), len(p),
                        ", ".join(p.loc[~ok_all, "ID_Personne"].map(texte))))
    absents = [f"{c} {LIBELLES_PCS[c]}" for c in LIBELLES_PCS if c not in set(csp["ID_CSP"].astype(int))]
    L.append(_ligne("Groupes PCS 2020 (1-8) couverts par le référentiel S3", "CSP", "Nomenclature INSEE",
                    len(LIBELLES_PCS) - len(absents), len(LIBELLES_PCS), ", ".join(absents)))
    return pd.DataFrame(L)


# ---------------------------------------------------------------- Objets cibles

def cible_iris(conso_r, iris, ville):
    c = conso_r[(conso_r["Ville"] == ville) & conso_r["ID_IRIS"].notna()]
    ref = iris.loc[iris["ID_Ville"] == ville, "ID_IRIS"].drop_duplicates()
    g = c.groupby("ID_IRIS")
    detail = pd.DataFrame({"ID_IRIS": ref}).merge(
        pd.DataFrame({
            "Conso_moyenne_annuelle": c[c["Utilisable"]].groupby("ID_IRIS")["Conso_Annuelle_kWh"].mean().round(2),
            "Nb_adresses": g.size(),
            "Nb_valeurs_utilisées": g["Utilisable"].sum(),
        }).reset_index(), on="ID_IRIS", how="left")
    detail["Nb_adresses"] = detail["Nb_adresses"].fillna(0).astype(int)
    detail["Nb_valeurs_utilisées"] = detail["Nb_valeurs_utilisées"].fillna(0).astype(int)
    detail["Complétude_valeurs"] = (detail["Nb_valeurs_utilisées"] / detail["Nb_adresses"].where(detail["Nb_adresses"] > 0)).round(4)
    return detail.reset_index(drop=True)


def cible_csp(personnes, csp):
    ok = personnes.dropna(subset=["CSP", "Conso_Annuelle_Personne_kWh"])
    agg = ok.groupby("CSP").agg(Conso_moyenne_annuelle=("Conso_Annuelle_Personne_kWh", "mean"),
                                Nb_personnes=("ID_Personne", "size"))
    tot = personnes.dropna(subset=["CSP"]).groupby("CSP").size().rename("Nb_personnes_CSP")
    out = csp[["ID_CSP", "Salaire_Moyen", "Salaire_Moyen_Impute"]].copy()
    out["ID_CSP"] = out["ID_CSP"].astype(int)
    out = out.merge(agg, left_on="ID_CSP", right_index=True, how="left").merge(tot, left_on="ID_CSP", right_index=True, how="left")
    out["Conso_moyenne_annuelle"] = out["Conso_moyenne_annuelle"].astype(float).round(2)
    out[["Nb_personnes", "Nb_personnes_CSP"]] = out[["Nb_personnes", "Nb_personnes_CSP"]].fillna(0).astype(int)
    return out[["ID_CSP", "Conso_moyenne_annuelle", "Salaire_Moyen", "Salaire_Moyen_Impute", "Nb_personnes", "Nb_personnes_CSP"]]


def rattacher(propres, p: Parametres):
    """Rattachements inter-sources : consommations ↔ IRIS, personnes ↔ adresses de consommation."""
    conso = pd.concat([propres["Consommation_Paris"], propres["Consommation_Evry"]], ignore_index=True)
    conso["ID_Adr"] = conso["ID_Adr"].map(texte)
    conso_r = rattacher_iris(conso, propres["IRIS"])
    pops = []
    for t in ("Population_Paris", "Population_Evry"):
        ville = VILLE_TABLE[t]
        pr = rattacher_population(propres[t], conso_r[conso_r["Ville"] == ville], p)
        pr["Ville"] = ville
        pr["Source"] = t
        pr["CSP"] = pr["ID_CSP"]   # les calculs ne portent que sur les CSP du référentiel
        pops.append(pr)
    pop_r = pd.concat(pops, ignore_index=True)
    pop_r["ID_Personne"] = pop_r["ID_Personne"].map(texte)
    personnes = consommation_par_personne(pop_r, conso_r)
    return {
        "conso_integree": conso_r,
        "personnes": personnes,
        "inter_sources": completude_inter_sources(conso_r, personnes, propres["IRIS"], propres["CSP"]),
    }


def calculer_cibles(conso_r, personnes_retenues, propres):
    """Les moyennes par CSP portent sur les personnes retenues après dédoublonnage."""
    return {
        "Consommation_IRIS_Paris": cible_iris(conso_r, propres["IRIS"], "Paris"),
        "Consommation_IRIS_Evry": cible_iris(conso_r, propres["IRIS"], "Evry-Courcouronnes"),
        "Consommation_CSP": cible_csp(personnes_retenues, propres["CSP"]),
    }


def integrer(propres, p: Parametres):
    """Chaîne complète rattachement → dédoublonnage → cibles (utilisée par l'analyse de sensibilité)."""
    from .doublons import dedoublonner, personnes_retenues
    res = rattacher(propres, p)
    personnes, doublons = dedoublonner(res["personnes"])
    res.update(personnes=personnes, doublons=doublons)
    res.update(calculer_cibles(res["conso_integree"], personnes_retenues(personnes, p), propres))
    return res
