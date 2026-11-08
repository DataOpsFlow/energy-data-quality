"""Mise à jour des blocs chiffrés de RAPPORT.md.

Le texte d'analyse reste rédigé à la main ; seuls les blocs délimités par
<!-- AUTO:nom --> ... <!-- /AUTO:nom --> sont régénérés à chaque exécution du DAG.
"""
import logging
import re
from datetime import datetime

import pandas as pd

from .suivi import suivi_completude, suivi_conformite

log = logging.getLogger(__name__)


def nb(v, dec=2):
    if v is None or pd.isna(v):
        return "*null*"
    return f"{float(v):,.{dec}f}".replace(",", " ").replace(".", ",")


def pct(v):
    return "–" if v is None or pd.isna(v) else f"{float(v) * 100:.1f} %".replace(".", ",")


def table(df):
    df = df.astype(object).where(df.notna(), "")
    lignes = ["| " + " | ".join(map(str, df.columns)) + " |", "|" + "---|" * len(df.columns)]
    lignes += ["| " + " | ".join(str(v).replace("|", "/") for v in r) + " |" for r in df.itertuples(index=False)]
    return "\n".join(lignes)


def bloc_synthese(d):
    av = d["avant"]["synthese"].set_index("Table")
    ap = d["apres"]["synthese"].set_index("Table")
    df = pd.DataFrame([{
        "Table": t, "Tuples": int(av.at[t, "Nb tuples"]),
        "Complétude relation (avant → après)": f"{pct(av.at[t, 'Complétude relation'])} → {pct(ap.at[t, 'Complétude relation'])}",
        "Conformité des valeurs (avant → après)": f"{pct(av.at[t, 'Conformité (valeurs)'])} → {pct(ap.at[t, 'Conformité (valeurs)'])}",
        "Correction syntaxique (avant → après)": f"{pct(av.at[t, 'Correction syntaxique'])} → {pct(ap.at[t, 'Correction syntaxique'])}",
        "Cohérence syntaxique (avant → après)": f"{pct(av.at[t, 'Cohérence syntaxique'])} → {pct(ap.at[t, 'Cohérence syntaxique'])}",
        "Violations (avant → après)": f"{int(av.at[t, 'Nb violations'])} → {int(ap.at[t, 'Nb violations'])}",
    } for t in av.index])
    n_av, n_ap = int(av["Nb violations"].sum()), int(ap["Nb violations"].sum())
    c_av, c_ap = int(av["Nb violations complémentaires"].sum()), int(ap["Nb violations complémentaires"].sum())
    total = (f"\n\n*Total : {n_av} violations de conformité avant amélioration, {n_ap} après. "
             f"Contrôles complémentaires, hors conformité : {c_av} avant, {c_ap} après.*")
    return table(df) + total


def bloc_problemes(d):
    suivi = pd.concat([suivi_completude(d["avant"], d["apres"]), suivi_conformite(d["avant"], d["apres"])], ignore_index=True)
    return table(suivi)


def bloc_doublons(d):
    t = d["doublons"]["table"]
    if t.empty:
        return "Aucun doublon détecté."
    cols = ["Personne", "Type", "Enregistrements", "CSP par source", "Exploitable (conso)", "Survivant", "Éliminés", "Décision"]
    syn = d["doublons"]["synthese"]
    intra = syn[~syn["Table"].str.contains("∪")]
    resume = (f"Doublons intra-source : {int(intra['Identifiants répétés'].fillna(0).sum())} identifiant répété, "
              f"{int(intra['Lignes identiques'].sum())} ligne identique, {int(intra['Clé naturelle répétée'].sum())} clé naturelle répétée "
              f"(feuille `Doublons_Synthese`).\n\nDoublons inter-sources : **{len(t)} personnes** présentes dans S1 et S2, "
              f"**{int((d['doublons']['personnes']['Statut_Doublon'] == 'doublon éliminé').sum())} enregistrements éliminés** des moyennes par CSP.")
    return resume + "\n\n" + table(t[cols])


def bloc_coherence(d):
    c = d["coherence"].copy()
    c["Taux cohérence"] = c["Taux cohérence"].map(pct)
    return table(c[["Contrôle", "Description", "Nb contrôlés", "Nb cohérents", "Taux cohérence", "Incohérences"]])


def bloc_cibles(d):
    out = []
    for c, cle, cols in (("Consommation_IRIS_Paris", "ID_IRIS", ["Nb_adresses", "Nb_valeurs_utilisées"]),
                         ("Consommation_IRIS_Evry", "ID_IRIS", ["Nb_adresses", "Nb_valeurs_utilisées"]),
                         ("Consommation_CSP", "ID_CSP", ["Nb_personnes", "Nb_personnes_CSP"])):
        df = d["cibles"][c]
        lignes = []
        for _, r in df.iterrows():
            ligne = {cle: r[cle], "Conso_moyenne_annuelle (kWh/an)": nb(r["Conso_moyenne_annuelle"])}
            if c == "Consommation_CSP":
                ligne["Salaire_Moyen"] = nb(r["Salaire_Moyen"], 0) + (" *(imputé)*" if r["Salaire_Moyen_Impute"] else "")
                ligne["Personnes utilisées / connues"] = f"{r['Nb_personnes']}/{r['Nb_personnes_CSP']}"
            else:
                ligne["Valeurs utilisées / adresses"] = f"{r['Nb_valeurs_utilisées']}/{r['Nb_adresses']}"
            lignes.append(ligne)
        n_ok = int(df["Conso_moyenne_annuelle"].notna().sum())
        out.append(f"**{c}** – complétude de la cible : {n_ok}/{len(df)}\n\n" + table(pd.DataFrame(lignes)))
    return "\n\n".join(out)


def bloc_audit_cibles(d):
    r = d["audit"]["resultats"].copy()
    syn = r.groupby("Cible").agg(Règles=("Règle", "size"), KO=("Statut", lambda s: int((s == "KO").sum()))).reset_index()
    ko = r[r["Statut"] == "KO"].copy()
    ko["Taux"] = ko["Taux"].map(pct)
    anomalies = d["audit"]["anomalies"].groupby("Règle")["Clé"].agg(lambda s: ", ".join(map(str, s)))
    ko["Clés concernées"] = ko["Règle"].map(anomalies)
    return (table(syn) + "\n\nRègles en échec :\n\n"
            + table(ko[["Règle", "Cible", "Catégorie", "Sévérité", "Description", "Taux", "Clés concernées"]]))


def bloc_sensibilite(d):
    s = d["sensibilite"].copy()
    s["Conso_moyenne_annuelle"] = s["Conso_moyenne_annuelle"].map(lambda v: nb(v, 0))
    piv = s.set_index(["Cible", "Clé", "Scénario"])["Conso_moyenne_annuelle"].unstack("Scénario").reset_index()
    piv.columns = [str(c).split(" – ")[0] if " – " in str(c) else c for c in piv.columns]
    legende = "  \n".join(f"**{k.split(' – ')[0]}** : {k.split(' – ')[1]}" for k in d["sensibilite"]["Scénario"].unique())
    return legende + "\n\n" + table(piv)


def bloc_execution(d):
    return f"*Blocs chiffrés régénérés automatiquement le {datetime.now():%d/%m/%Y à %H:%M} (exécution `{d['run']}`).*"


BLOCS = {"execution": bloc_execution, "synthese": bloc_synthese, "problemes": bloc_problemes, "doublons": bloc_doublons, "coherence": bloc_coherence,
         "cibles": bloc_cibles, "audit_cibles": bloc_audit_cibles, "sensibilite": bloc_sensibilite}


def mettre_a_jour(chemin, d):
    texte = chemin.read_text(encoding="utf-8")
    faits = []
    for nom, f in BLOCS.items():
        motif = re.compile(rf"(<!-- AUTO:{nom} -->).*?(<!-- /AUTO:{nom} -->)", re.S)
        if not motif.search(texte):
            log.warning("Bloc AUTO:%s absent de %s", nom, chemin)
            continue
        contenu = f(d)
        texte = motif.sub(lambda m: f"{m.group(1)}\n{contenu}\n{m.group(2)}", texte)
        faits.append(nom)
    chemin.write_text(texte, encoding="utf-8")
    return faits
