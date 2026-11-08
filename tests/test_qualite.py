"""Tests des règles et des corrections (python -m pytest tests)."""
import os
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))
# Hors conteneur Airflow : lire seeds/Donnees.ods du dépôt
os.environ.setdefault("DQ_INPUT_FILE", str(ROOT / "seeds" / "Donnees.ods"))

from dq_energie import nettoyage  # noqa: E402
from dq_energie.config import Parametres  # noqa: E402
from dq_energie.evaluation import (completude_attributs, completude_relations, conformite_attributs,  # noqa: E402
                                   conformite_regles, anomalies)
from dq_energie.normalisation import decoupe_voie, nombre, parse_adresse  # noqa: E402
from dq_energie.regles import (A_VALIDER, CONFIRMEE, CONVENTION, HORS_DEFINITION, REPRESENTATION, catalogue,  # noqa: E402
                               famille)


def conso_evry():
    return pd.DataFrame({
        "ID_Adr": [231901, 236474, 235743, 236002],
        "N": [19, 6, 8, 2],
        "Nom_Rue": ["BOULEVARD AGUADO", "SQUARE GUTENBERG", "RUE PABLO PICASSO", "RUE VOLTAIRE"],
        "Code_Postal": [91000, 9100000, "91000a", 910000],
        "NB_KW_Jour": [12.58, 7.44, 548.49, None],
    }, dtype=object)


def test_parse_adresse():
    a = parse_adresse("Paris,20 rue Arthur Groussier ")
    assert (a["num"], a["rue_cle"], a["cp"]) == (20, "ARTHUR GROUSSIER", None)
    b = parse_adresse("Evry-Courcouronnes, 91000, 2bis rue Voltaire")
    assert (b["num"], b["ext"], b["cp"], b["rue_cle"]) == (2, "bis", "91000", "VOLTAIRE")


def test_normalisations():
    assert decoupe_voie("ALLEE PABLO NERUDA") == ("allée", "PABLO NERUDA")
    assert decoupe_voie("BROCA") == (None, "BROCA")
    assert nombre("16 800") == 16800


def test_completude_et_conformite_brutes():
    tables = {"Consommation_Evry": conso_evry()}
    compl = completude_attributs(tables, "Avant").set_index("Attribut")
    assert compl.at["NB_KW_Jour", "Taux complétude"] == 0.75
    conf = conformite_regles(tables, "Avant").set_index("Règle")
    assert conf.at["CE08", "Nb non conformes"] == 3   # codes postaux hors format
    assert conf.at["CE12", "Nb non conformes"] == 1   # 548 kWh/j


def test_qualification_du_catalogue():
    q = {r.id: r.qualification for r in catalogue()}
    assert len(q) == 74
    hors = {i for i, v in q.items() if v == HORS_DEFINITION}
    assert hors == {"CP04", "CP13", "CE04", "CE13", "PP01", "PE01", "CS01", "IR05", "CP12", "CP14", "CE12", "CE14", "CP02", "PE03", "CS08"}
    # prd.md : ni la CSP en texte, ni les identifiants propres à une source ne sont des erreurs
    assert {i for i in ("PP09", "SY07", "SY08", "SY11", "SY13", "CP07", "IR04") if q[i] == REPRESENTATION} == {"PP09", "SY07", "SY08", "SY11", "SY13", "CP07", "IR04"}
    assert q["PP10"] == A_VALIDER
    assert all(q[i] == CONVENTION for i in ("PP06", "PE06", "PE04", "CS03", "IR01", "IR03", "PP11", "CS04"))
    assert all(q[i] == CONFIRMEE for i in ("CP08", "CE08", "SY05", "CS06", "CS07", "CP11", "CE10", "CS05"))


def test_unicite_adresse_inclut_le_code_postal():
    df = conso_evry().assign(N=[2, 2, 2, 3], Nom_Rue="RUE BROCA", Code_Postal=[75005, 75013, 75013, 75013])
    r = conformite_regles({"Consommation_Evry": df}, "Avant").set_index("Règle")
    assert r.at["CE13", "Nb non conformes"] == 2   # seules les deux lignes du même code postal sont en double


def test_attribut_absent_compte_comme_nul():
    df = pd.DataFrame({"ID_Rue": ["A", "B"], "ID_Ville": ["Paris", "Paris"]}, dtype=object)
    rel = completude_relations({"IRIS": df}, "Avant").iloc[0]
    assert (rel["Nb valeurs attendues"], rel["Nb valeurs renseignées"]) == (6, 4)
    attrs = completude_attributs({"IRIS": df}, "Avant").set_index("Attribut")
    assert attrs.at["ID_IRIS", "Taux complétude"] == 0


def test_valeur_nulle_hors_du_taux_de_conformite():
    r = conformite_regles({"Consommation_Evry": conso_evry()}, "Avant").set_index("Règle")
    assert r.at["CE10", "Nb contrôlées"] == 3   # NB_KW_Jour : une valeur nulle sur quatre


def test_controles_complementaires_hors_des_attributs():
    tables = {"Consommation_Evry": conso_evry().assign(ID_Adr=231901)}   # ID_Adr en double : violation d'unicité seule
    attrs = conformite_attributs(tables, "Avant").set_index("Attribut")
    assert attrs.at["ID_Adr", "Taux conformité"] == 1
    assert "(N, Nom_Rue, Code_Postal)" not in attrs.index
    assert HORS_DEFINITION in set(anomalies(tables, "Avant")["Qualification"])


def test_coherence_syntaxique_entre_sources():
    assert (famille(231901), famille("20AG"), famille("DupJul"), famille("Evry-Courcouronnes")) == (
        "numérique", "alphanumérique", "alphabétique", "alphabétique")
    conso = conso_evry()
    iris = pd.DataFrame({"ID_Rue": ["AGUADO", "VOLTAIRE"], "ID_Ville": ["Evry-Courcouronnes"] * 2, "ID_IRIS": ["a", "b"]}, dtype=object)
    r = conformite_regles({"Consommation_Evry": conso, "IRIS": iris}, "Avant").set_index("Règle")
    assert (r.at["SY10", "Nb contrôlées"], r.at["SY10", "Nb non conformes"]) == (2, 2)   # préfixe de voie en plus
    assert r.at["SY12", "Nb non conformes"] == 4                                         # code postal contre nom de ville
    seule = conformite_regles({"Consommation_Evry": conso}, "Avant")
    assert "SY10" not in set(seule["Règle"])   # non évaluable sans la table de référence


def test_ecart_de_schema_trace_dans_les_anomalies():
    csp = pd.DataFrame({"ID_CSP": [1], "Desc": ["x"], "Salair_Moyen": [1], "Salaire_Min": [1], "Salaire_Max": [2]}, dtype=object)
    a = anomalies({"CSP": csp}, "Avant").query("Règle == 'SY05'").iloc[0]
    assert (a["Attribut"], a["Valeur"], a["Ligne source"]) == ("Salaire_Moyen", "Salair_Moyen", 1)


def test_salaires_en_texte_convertibles_ne_sont_pas_des_erreurs():
    csp = pd.DataFrame({"ID_CSP": [1, 2], "Desc": ["a", "b"], "Salair_Moyen": [1, 2], "Salaire_Min": ["16 800", "abc"], "Salaire_Max": [3, 4]}, dtype=object)
    r = conformite_regles({"CSP": csp}, "Avant").set_index("Règle")
    assert r.at["CS06", "Nb non conformes"] == 1   # seul « abc » ne se convertit pas


def test_code_postal_corrige_seulement_si_confirme():
    df = pd.DataFrame({"ID_Adr": [1, 2, 3], "N": [1, 2, 3], "Nom_Rue": ["RUE A", "RUE A", "RUE B"], "Code_Postal": [91000, 9108000, "abc"],
                       "NB_KW_Jour": [10, 10, 10]}, dtype=object)
    propre, journal = nettoyage.nettoyer_consommation(df, "Consommation_Evry", Parametres())
    assert list(propre["Code_Postal"]) == ["91000", "9108000", "abc"]   # 91080 contredit la rue, abc n'a aucun candidat
    assert (journal["Action"] == "Code postal non corrigé").sum() == 2


def test_csp_hors_referentiel_conservee():
    conso, _ = nettoyage.nettoyer_consommation(pd.DataFrame({"ID_Adr": ["1A"], "N": [1], "Nom_Rue": ["BROCA"], "Code_Postal": [75005], "NB_KW_Jour": [5000]}, dtype=object),
                                               "Consommation_Paris", Parametres())
    pop = pd.DataFrame({"ID_Personne": [1, 2], "Nom": ["Petit", "Roux"], "Prénom": ["Lucas", "Léa"],
                        "Adresse": ["Paris, 1 rue Broca", "Paris, 1 rue Broca"], "CSP": ["Etudiant", "Cadre"]}, dtype=object)
    propre, journal = nettoyage.nettoyer_population(pop, "Population_Paris", conso)
    assert list(propre["CSP"]) == ["Etudiant", 3]
    assert pd.isna(propre.at[0, "ID_CSP"]) and propre.at[1, "ID_CSP"] == 3
    assert "Marquage – à valider" in set(journal["Action"])


def test_corrections_consommation():
    propre, journal = nettoyage.nettoyer_consommation(conso_evry(), "Consommation_Evry", Parametres())
    assert set(propre["Code_Postal"]) == {"91000"}
    assert list(propre["Statut_Conso"]) == ["valide", "valide", "aberrante", "manquante"]
    assert not propre["Utilisable"].iloc[2]
    assert (journal["Action"] == "Correction code postal").sum() == 3


def test_conversion_unite_paris():
    df = pd.DataFrame({"ID_Adr": ["20AG", "17B", "10B", "8B"], "N": [20, 17, 10, 8],
                       "Nom_Rue": ["ARTHUR GROUSSIER", "BELHOMME", "BELGRAND", "BELGRAND"],
                       "Code_Postal": [75010, 75018, 75020, 750200], "NB_KW_Jour": [19403.56, 14000.8, 22000.7, 14000.6]},
                      dtype=object)
    propre, _ = nettoyage.nettoyer_consommation(df, "Consommation_Paris", Parametres())
    assert round(float(propre.at[0, "NB_KW_Jour"]), 2) == 19.40
    assert propre.at[3, "Code_Postal"] == "75020"
    assert propre.at[1, "ID_Adr"] != "17B"  # code « B » appartient à BELGRAND


def test_imputation_salaire():
    csp = pd.DataFrame({"ID_CSP": [3, 6], "Desc": ["Cadres et professions intellectuelles supérieures", "Ouvriers / ouvrières"],
                        "Salair_Moyen": [39860, None], "Salaire_Min": ["27 900", "16 830"], "Salaire_Max": ["59 800", "36 060"]},
                       dtype=object)
    propre, _ = nettoyage.nettoyer_csp(csp, Parametres())
    assert propre["Salaire_Moyen_Impute"].tolist() == [False, True]
    assert 16830 <= propre.at[1, "Salaire_Moyen"] <= 36060


def test_dedoublonnage_inter_sources():
    from dq_energie.doublons import dedoublonner, personnes_retenues
    personnes = pd.DataFrame({
        "ID_Personne": ["2", "DupJul", "7", "LemMar"], "Nom": ["Dupont", "Dupont", "Petit", "Lemoine"],
        "Prénom": ["Julien", "Julien", "Lucas", "Marion"], "CSP": [5, 5, None, 5],
        "Source": ["Population_Paris", "Population_Evry", "Population_Paris", "Population_Evry"],
        "Adresse": ["a", "b", "c", None], "ID_Adr": ["17Bh", "231901", "8Bh", None],
        "Conso_Annuelle_Personne_kWh": [5110.3, 2296.0, 4745.1, None],
    })
    marques, table = dedoublonner(personnes)
    assert len(table) == 1 and table.at[0, "Survivant"] == "2"   # égalité de complétude → S1
    assert list(personnes_retenues(marques, Parametres())["ID_Personne"]) == ["2", "7", "LemMar"]
    assert len(personnes_retenues(marques, Parametres(eliminer_doublons=False))) == 4


def test_audit_cibles_plausibilite_et_representativite():
    from dq_energie.audit_cibles import auditer
    iris = pd.DataFrame({"ID_IRIS": ["A", "B"], "Conso_moyenne_annuelle": [3000.0, None],
                         "Nb_adresses": [2, 1], "Nb_valeurs_utilisées": [1, 0], "Complétude_valeurs": [0.5, 0.0]})
    csp = pd.DataFrame({"ID_CSP": [1], "Conso_moyenne_annuelle": [500000.0], "Salaire_Moyen": [24780.0],
                        "Salaire_Moyen_Impute": [False], "Nb_personnes": [3], "Nb_personnes_CSP": [3]})
    res = auditer({"Consommation_IRIS_Paris": iris, "Consommation_IRIS_Evry": iris, "Consommation_CSP": csp})["resultats"].set_index("Règle")
    assert res.at["TP02", "Statut"] == "KO"     # IRIS B sans valeur
    assert res.at["TP06", "Nb conformes"] == 0  # aucune moyenne sur ≥ 2 adresses
    assert res.at["TC06", "Statut"] == "KO"     # 500 000 kWh/an hors bornes


# ---- DAG dq_completude et dq_conformite, sur le vrai classeur INPUT/Donnees.ods

def _cibles(staging):
    from dq_energie import pipeline
    pipeline.rattacher(staging)
    pipeline.dedoublonner(staging)
    pipeline.calculer_cibles(staging)


def _chaine_completude(staging, sortie):
    from dq_energie import pipeline
    pipeline.extraire(staging)
    pipeline.evaluer_completude(staging, "brut")
    pipeline.nettoyer_sources(staging)
    pipeline.evaluer_completude(staging, "propre")
    seuil = pipeline.controler_seuil_completude(staging)
    _cibles(staging)
    pipeline.mesurer_completude_cibles(staging)
    pipeline.exporter_completude(staging, sortie)
    return seuil


def _chaine_conformite(staging, sortie):
    from dq_energie import pipeline
    pipeline.extraire(staging)
    pipeline.evaluer_conformite(staging, "brut")
    pipeline.nettoyer_sources(staging)
    pipeline.evaluer_conformite(staging, "propre")
    seuil = pipeline.controler_seuil_conformite(staging)
    _cibles(staging)
    pipeline.mesurer_conformite_cibles(staging)
    pipeline.exporter_conformite(staging, sortie)
    return seuil


def _etapes(staging, facteur):
    from dq_energie import pipeline
    return pipeline._lire(staging, f"{facteur}_brut"), pipeline._lire(staging, f"{facteur}_propre")


def test_classeurs_des_dag_limites_au_metamodele(tmp_path):
    _chaine_completude(tmp_path / "s", tmp_path / "o")
    _chaine_conformite(tmp_path / "s", tmp_path / "o")
    for classeur in ("COMPLETUDE.ods", "CONFORMITE.ods"):
        assert list(pd.read_excel(tmp_path / "o" / classeur, engine="odf", sheet_name=None)) == ["Evaluation", "Objet_evalue"]


def test_dag_completude_chiffres(tmp_path):
    from dq_energie import pipeline, suivi
    s = tmp_path / "s"
    seuil = _chaine_completude(s, tmp_path / "o")
    assert seuil == {"attributs_KO": 2}
    avant, apres = _etapes(s, "completude")
    rel = pd.concat([avant["completude_relations"], apres["completude_relations"]]).set_index(["Étape", "Table"])
    # Valeurs recomptées à la main dans Donnees.ods
    assert rel.at[("Avant", "Consommation_Evry"), "Nb valeurs renseignées"] == 55   # 5 NB_KW_Jour vides sur 60
    assert rel.at[("Avant", "Population_Evry"), "Nb valeurs renseignées"] == 56     # 4 Adresse vides sur 60
    assert rel.at[("Avant", "CSP"), "Nb valeurs renseignées"] == 29                 # Salaire_Moyen des ouvriers
    assert rel.at[("Après", "CSP"), "Nb valeurs renseignées"] == 30                 # imputé
    assert rel.at[("Après", "Population_Paris"), "Nb valeurs renseignées"] == 60    # Etudiant, Retraitée conservés
    assert rel.loc["Avant", "Nb tuples"].sum() == 68 and rel.loc["Avant", "Nb valeurs attendues"].sum() == 314
    m = suivi.valeurs_manquantes(avant, apres, pipeline._lire_tables(s, "brut"))
    assert len(m) == 10 and (m["Résultat"] == "Estimée, tracée").sum() == 1
    assert m.loc[m["Personne"] == "Martin Claire", "Recherche"].iloc[0].startswith("Présente dans Population_Paris")
    p = suivi.suivi_completude(avant, apres).set_index("Problème")
    assert p.at["Complétude A", "Avant"] == "7/12 (58,33 %)" and p.at["Complétude A", "Statut"] == "Signalé, non récupérable"
    assert p.at["Complétude B", "Avant"] == "8/12 (66,67 %)"
    assert p.at["Complétude C", "Après"] == "6/6 (100,00 %)" and p.at["Complétude C", "Statut"] == "Estimé et tracé"
    assert rel.at[("Avant", "IRIS"), "Complétude relation"] == 1
    assert len(avant["completude_enregistrements"]) == 13 + 12 + 12 + 12 + 6 + 13


def test_dag_conformite_chiffres(tmp_path):
    from dq_energie import pipeline, suivi
    from dq_energie.rapport import _feuilles_conformite, _table_regles
    s = tmp_path / "s"
    seuil = _chaine_conformite(s, tmp_path / "o")
    assert seuil == {"regles_KO": 1, "controles_complementaires_KO": 13}   # PP10 reste à valider
    avant, apres = _etapes(s, "conformite")
    f = _feuilles_conformite(avant, apres)
    assert (len(_table_regles()), len(f["Conf_Regles"]), len(f["Controles_Complementaires"])) == (74, 44, 30)
    assert (len(f["Anomalies"]), len(f["Anomalies_Residuelles"])) == (29, 2)
    assert set(f["Anomalies_Residuelles"]["Identifiant"].astype(str)) == {"7", "11"}   # Etudiant et Retraitée
    r = f["Conf_Regles"].set_index("Règle")
    assert r.at["CP08", "Nb non conformes (avant)"] == 1    # 750050
    assert r.at["CE08", "Nb non conformes (avant)"] == 3    # 9100000, 91000a, 910000
    assert r.at["IR01", "Nb non conformes (avant)"] == 4    # aguado, George Washington, gutenberg, jacques prevert
    assert r.at["CS06", "Nb non conformes (avant)"] == 0    # salaires en texte : convertibles
    assert r.at["SY05", "Nb non conformes (avant)"] == 1    # Salair_Moyen
    assert r.at["SY05", "Nb non conformes (après)"] == 0    # renommé au nettoyage
    assert r.at["PP10", "Nb non conformes (après)"] == 2    # Etudiant et Retraitée, conservés
    assert sum(r.at[i, "Nb non conformes (avant)"] for i in ("PP06", "PE06", "PE04", "CS03")) == 9   # espaces superflus
    assert sum(r.at[i, "Nb non conformes (après)"] for i in ("PP06", "PE06", "PE04", "CS03")) == 0
    c = f["Controles_Complementaires"].set_index("Règle")
    assert c.at["CE12", "Nb non conformes (après)"] == 1    # 548,49 kWh/j
    assert c.at["PP09", "Nb non conformes (avant)"] == 12   # CSP en texte : mesuré, mais pas une erreur
    assert c.at["SY10", "Nb contrôlées (avant)"] == 8       # 4 lignes : rue absente d'IRIS
    d = f["Conf_Dimensions"].set_index(["Étape", "Table", "Dimension"])["Taux conformité"]
    assert d[("Avant", "Toutes les tables", "Conformité")] == round(239 / 248, 4)
    assert d[("Après", "Toutes les tables", "Conformité")] == 1
    p = suivi.suivi_conformite(avant, apres).set_index("Problème")
    assert p.at["Conformité A (CP08)", "Avant"] == "12/13 (92,31 %)" and p.at["Conformité A (CP08)", "Statut"] == "Corrigé"
    assert p.at["Conformité A (CE08)", "Avant"] == "9/12 (75,00 %)"
    assert p.at["Conformité D (PP10)", "Statut"] == "À valider par le groupe"
    assert p.at["Conformité D (PP09)", "Statut"] == "Non comptée comme erreur"
    cp = suivi.codes_postaux(pipeline._journal(s))
    assert len(cp) == 4 and cp["Valeur retenue"].astype(str).isin(["75005", "91000"]).all()
    assert cp["Confirmation"].str.startswith("Confirmé").all()


def _metadonnees(sortie, classeur):
    f = pd.read_excel(sortie / classeur, engine="odf", sheet_name=["Evaluation", "Objet_evalue"])
    return f["Evaluation"], f["Objet_evalue"]


def _lignes(ev, ob, source, attribut, metrique):
    m = ob.merge(ev, left_on="ID_Evaluation", right_on="ID", suffixes=("_objet", ""))
    return m[(m["Source"] == source) & (m["Attribut"] == attribut) & (m["metrique"] == metrique)].sort_values("ID")


def test_metadonnees_au_format_de_l_image(tmp_path):
    _chaine_completude(tmp_path / "s", tmp_path / "o")
    _chaine_conformite(tmp_path / "s", tmp_path / "o")
    for classeur, facteur, taux in (("COMPLETUDE.ods", "Complétude", "Taux_completude"), ("CONFORMITE.ods", "Conformité", "Taux_validite")):
        ev, ob = _metadonnees(tmp_path / "o", classeur)
        assert list(ev.columns) == ["ID", "facteur", "datetime", "metrique", "resultat", "total_conformes", "total_lignes"]
        assert list(ob.columns) == ["ID", "Source", "Attribut", "ID_Evaluation", "Réf"]
        assert set(ev["facteur"]) == {facteur}
        assert ev["metrique"].str.startswith(taux).all()
        assert not ev["metrique"].str.contains("nettoyage").any()
        assert ev["ID"].is_unique and ob["ID"].is_unique
        assert set(ob["ID_Evaluation"]) == set(ev["ID"])     # chaque évaluation a au moins un objet
        calcul = (ev["total_conformes"] / ev["total_lignes"] * 100).round(2)
        assert ((calcul - ev["resultat"]).abs() < 1e-9)[ev["total_lignes"] > 0].all()


def test_metadonnees_avant_apres_sur_deux_lignes(tmp_path):
    _chaine_completude(tmp_path / "s", tmp_path / "o")
    _chaine_conformite(tmp_path / "s", tmp_path / "o")
    ev, ob = _metadonnees(tmp_path / "o", "COMPLETUDE.ods")
    r = _lignes(ev, ob, "CSP", "Salaire_Moyen", "Taux_completude (attribut)")
    assert list(r["resultat"]) == [83.33, 100]            # Salaire_Moyen des ouvriers imputé
    quand = pd.to_datetime(r["datetime"], format="%d/%m/%Y %H:%M:%S.%f")   # format européen
    assert quand.iloc[0] < quand.iloc[1]
    assert list(_lignes(ev, ob, "Population_Paris", "CSP", "Taux_completude (attribut)")["resultat"]) == [100, 100]
    ev, ob = _metadonnees(tmp_path / "o", "CONFORMITE.ods")
    r = _lignes(ev, ob, "Consommation_Evry", "Code_Postal", "Taux_validite (règle CE08 : Code postal sur exactement 5 chiffres)")
    assert list(r["total_conformes"]) == [9, 12] and list(r["resultat"]) == [75, 100]
    r = _lignes(ev, ob, "Population_Evry", "Adresse", "Taux_validite (règle PE06 : Adresse sans espace superflu)")
    assert list(r["total_lignes"]) == [8, 8]              # dénominateur : les valeurs non nulles contrôlées


def test_metadonnees_perimetre_et_references(tmp_path):
    _chaine_completude(tmp_path / "s", tmp_path / "o")
    _chaine_conformite(tmp_path / "s", tmp_path / "o")
    ev, ob = _metadonnees(tmp_path / "o", "COMPLETUDE.ods")
    attr = ob[ob["ID_Evaluation"].isin(ev.loc[ev["metrique"] == "Taux_completude (attribut)", "ID"])]
    assert set(attr["Attribut"]) == {"Adresse", "CSP", "Nom_Rue", "Code_Postal", "NB_KW_Jour", "ID_CSP", "Salaire_Moyen"}
    # Cas de l'image : Population.CSP > CSP.ID_CSP, deux objets pour une évaluation
    nom = "Taux_completude (inter-sources : Personnes dont la CSP est rattachée au référentiel S3)"
    r = _lignes(ev, ob, "Population_Paris", "CSP", nom).iloc[0]
    assert (r["total_conformes"], r["total_lignes"], r["Réf"]) == (10, 12, False)
    paire = ob[ob["ID_Evaluation"] == r["ID"]].set_index("Source")
    assert paire.at["CSP", "Attribut"] == "ID_CSP" and paire.at["CSP", "Réf"] == True  # noqa: E712
    assert list(_lignes(ev, ob, "Consommation_IRIS_Evry", "Conso_moyenne_annuelle", "Taux_completude (table cible)")["total_conformes"]) == [4]
    ev, ob = _metadonnees(tmp_path / "o", "CONFORMITE.ods")
    # Une évaluation par objet et par règle : pas de taux mélangés, pas de différence de représentation
    assert ev["metrique"].str.contains(r"\(règle ").all()
    assert not ev["metrique"].str.contains("CE12|PP09|SY07|SY10|IR04").any()
    pp10 = ob[ob["ID_Evaluation"].isin(ev.loc[ev["metrique"].str.contains("PP10"), "ID"])]
    assert set(pp10["Source"]) == {"Population_Paris", "CSP"} and pp10["Réf"].sum() == 2
    r = ob.merge(ev[ev["metrique"].str.contains("TP08")], left_on="ID_Evaluation", right_on="ID", suffixes=("_objet", "")).iloc[0]
    assert (r["Source"], r["Attribut"], r["total_conformes"], r["total_lignes"]) == ("Consommation_IRIS_Paris", "ID_IRIS", 0, 6)


def test_metadonnees_gardent_l_historique(tmp_path):
    _chaine_completude(tmp_path / "s", tmp_path / "o")
    ev1, ob1 = _metadonnees(tmp_path / "o", "COMPLETUDE.ods")
    _chaine_completude(tmp_path / "s", tmp_path / "o")
    ev2, ob2 = _metadonnees(tmp_path / "o", "COMPLETUDE.ods")
    assert (len(ev2), len(ob2)) == (2 * len(ev1), 2 * len(ob1))
    assert ev2["ID"].is_unique and ob2["ID"].is_unique
    pd.testing.assert_frame_equal(ev2.head(len(ev1)), ev1)
    pd.testing.assert_frame_equal(ob2.head(len(ob1)), ob1)
    assert set(ob2["ID_Evaluation"]) == set(ev2["ID"])


def test_dag_separes_identiques_a_l_evaluation_complete(tmp_path):
    from dq_energie import pipeline
    from pandas.testing import assert_frame_equal
    s = tmp_path / "s"
    _chaine_completude(s, tmp_path / "o")
    _chaine_conformite(s, tmp_path / "o")
    for etape in ("brut", "propre"):
        pipeline.evaluer(s, etape)
        tout = pipeline._lire(s, f"evaluation_{etape}")
        for morceau in (pipeline._lire(s, f"completude_{etape}"), pipeline._lire(s, f"conformite_{etape}")):
            for nom, df in morceau.items():
                assert_frame_equal(df, tout[nom])
