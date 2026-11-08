"""Cohérence inter-sources : une même information portée par plusieurs sources doit concorder."""
import pandas as pd

from .config import CP_IRIS_PARIS
from .normalisation import cle, decoupe_voie, est_vide, texte


def _ligne(id_, controle, sources, n_ok, n, detail):
    return {"Contrôle": id_, "Description": controle, "Sources": sources, "Nb contrôlés": n, "Nb cohérents": n_ok,
            "Taux cohérence": round(n_ok / n, 4) if n else None, "Incohérences": detail or None}


def evaluer_coherence(conso_r, personnes, doublons):
    L = []
    conso = conso_r.set_index("ID_Adr")
    app = personnes.dropna(subset=["ID_Adr"])

    # CH01 – code postal saisi dans l'adresse de la personne vs code postal de la consommation
    m = app[app["CP_Adresse_Source"].map(lambda v: not est_vide(v))]
    cp_conso = m["ID_Adr"].map(conso["Code_Postal"])
    ok = m["CP_Adresse_Source"] == cp_conso
    L.append(_ligne("CH01", "Code postal de l'adresse (Population) = code postal de l'adresse de consommation appariée",
                    "Population ↔ Consommation", int(ok.sum()), len(m),
                    "; ".join(f"{i}: {a} ≠ {b}" for i, a, b in zip(m.loc[~ok, "ID_Personne"], m.loc[~ok, "CP_Adresse_Source"], cp_conso[~ok]))))

    # CH02 – type de voie de l'adresse de la personne vs type de voie du Nom_Rue
    type_conso = app["ID_Adr"].map(conso["Nom_Rue"]).map(lambda v: decoupe_voie(v)[0])
    m2 = app["Type_Voie"].notna() & type_conso.notna()
    ok2 = app.loc[m2, "Type_Voie"] == type_conso[m2]
    L.append(_ligne("CH02", "Type de voie de l'adresse (Population) = type de voie de Nom_Rue (Consommation)",
                    "Population ↔ Consommation", int(ok2.sum()), int(m2.sum()),
                    "; ".join(f"{i}: {a} ≠ {b}" for i, a, b in zip(app.loc[m2][~ok2]["ID_Personne"], app.loc[m2][~ok2]["Type_Voie"], type_conso[m2][~ok2]))
                    + ("" if (~m2).sum() == 0 else f" — {int((~m2).sum())} non évaluables (type de voie absent de Consommation_Paris)")))

    # CH03 – code postal de la consommation vs arrondissement de l'IRIS rattaché (Paris)
    p = conso_r[(conso_r["Ville"] == "Paris") & conso_r["ID_IRIS"].notna()]
    cp_iris = p["ID_IRIS"].map(lambda i: CP_IRIS_PARIS.get(cle(i)))
    ok3 = p["Code_Postal"] == cp_iris
    L.append(_ligne("CH03", "Code postal de l'adresse = arrondissement de l'IRIS rattaché (Paris)", "Consommation ↔ IRIS",
                    int(ok3.sum()), len(p), "; ".join(f"{a}: {c} ≠ {i}" for a, c, i in zip(p.loc[~ok3, "ID_Adr"], p.loc[~ok3, "Code_Postal"], cp_iris[~ok3]))))

    # CH04 – une rue n'a qu'un code postal dans une ville
    g = conso_r.groupby(["Ville", "Rue_Cle"])["Code_Postal"].nunique()
    L.append(_ligne("CH04", "Une rue d'une ville porte un seul code postal", "Consommation",
                    int((g == 1).sum()), len(g), ", ".join(f"{r} ({n} CP)" for (_, r), n in g[g > 1].items())))

    # CH05 – doublons inter-sources : la CSP doit être la même dans les deux sources
    if len(doublons):
        ok5 = doublons["CSP cohérente"]
        L.append(_ligne("CH05", "Personne présente dans S1 et S2 : même CSP dans les deux sources", "Population_Paris ↔ Population_Evry",
                        int(ok5.sum()), len(doublons), "; ".join(doublons.loc[~ok5, "Personne"])))

    # CH06 – ville de l'adresse = ville de la source
    ok6 = personnes["Adresse"].map(lambda a: None if est_vide(a) else cle(str(a).split(",")[0]))
    m6 = ok6.notna()
    good6 = ok6[m6] == personnes.loc[m6, "Ville"].map(cle)
    L.append(_ligne("CH06", "Ville de l'adresse = ville de la source", "Population",
                    int(good6.sum()), int(m6.sum()), ", ".join(personnes.loc[m6][~good6]["ID_Personne"].map(texte))))
    return pd.DataFrame(L)
