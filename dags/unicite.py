import glob
import os
import unicodedata
import uuid
from datetime import datetime

import duckdb
import openpyxl

from airflow.sdk import dag, get_current_context, task
from lib.audit import write_eval_log
from lib.log import get_logger, step
from lib.make_loader import STAGING_DIR, make_loader


# =========================================================
# 1. CONFIGURATION DES CHEMINS ET DU SCHÉMA DE SORTIE
# =========================================================

SOURCES = [
    "consommation_paris",
    "consommation_evry",
    "population_paris",
    "population_evry",
    "csp",
    "iris",
]

PATH_OUTPUT_DIR = "/opt/airflow/data/output"
PATH_EXCEL = os.path.join(
    PATH_OUTPUT_DIR,
    "historique_qualite_donnees.xlsx"
)

PATH_AUDIT_DIR = "/opt/airflow/data/audit"

DAG_ID = "dag_evaluation_unicite"

HEADERS = [
    "ID_Execution",
    "Table_Source",
    "Parametre_Controle",
    "Type_Controle",
    "Total_Lignes",
    "Nombre_Non_Conformes",
    "Score_%",
    "Statut",
    "Details",
]


# =========================================================
# 2. FONCTIONS DE NORMALISATION (CONSERVÉES À L'IDENTIQUE)
# =========================================================

def normaliser_sql(colonne):
    """Normalisation générale : Majuscules, sans accents, espaces multiples réduits."""
    return f"""
        REGEXP_REPLACE(
            TRIM(
                STRIP_ACCENTS(
                    UPPER(CAST({colonne} AS VARCHAR))
                )
            ),
            '\\s+',
            ' ',
            'g'
        )
    """


def normaliser_rue_sql(colonne):
    """Normalisation des rues : Supprime en plus les mots génériques comme RUE, PLACE, AVENUE."""
    return f"""
        REGEXP_REPLACE(
            REGEXP_REPLACE(
                TRIM(
                    STRIP_ACCENTS(
                        UPPER(CAST({colonne} AS VARCHAR))
                    )
                ),
                '\\b(RUE|PLACE|AVENUE|BOULEVARD|BD|IMP|ALLEE|ALL[EÉ]E|AV)\\b',
                '',
                'g'
            ),
            '\\s+',
            ' ',
            'g'
        )
    """


# =========================================================
# 3. GÉNÉRATION DYNAMIQUE DES RÈGLES D'UNICITÉ APPROXIMATIVE
#    (Levenshtein + Jaro-Winkler + N-grammes Jaccard)
# =========================================================

def _expr_similarite_sql(col_a, col_b, methode="hybride"):
    """
    Construit l'expression SQL DuckDB calculant la similarité entre deux chaînes :
    - 'levenshtein'  : 1 - (distance de Levenshtein / longueur max)
    - 'jaro_winkler' : similarité de Jaro-Winkler
    - 'ngram'        : similarité de Jaccard sur bigrammes (2-grammes)
    - 'hybride'      : combinaison pondérée des 3 métriques (45% JW, 30% N-grammes, 25% Levenshtein)
    """
    sim_jw = f"COALESCE(jaro_winkler_similarity({col_a}, {col_b}), 0.0)"
    sim_ngram = f"COALESCE(jaccard({col_a}, {col_b}), CASE WHEN {col_a} = {col_b} THEN 1.0 ELSE 0.0 END)"
    sim_lev = (
        f"(1.0 - (CAST(levenshtein({col_a}, {col_b}) AS DOUBLE) / "
        f"GREATEST(LENGTH({col_a}), LENGTH({col_b}), 1)))"
    )

    if methode == "levenshtein":
        return sim_lev
    if methode == "jaro_winkler":
        return sim_jw
    if methode == "ngram":
        return sim_ngram
    return f"(0.45 * {sim_jw} + 0.30 * {sim_ngram} + 0.25 * {sim_lev})"


def construire_regle(
    metrique,
    source,
    attributs,
    type_controle="Unicité d'entité (approximative)",
    methode="hybride",
    seuil_similarite=0.85,
    seuil_similarite_partiel=0.92,
    seuil_score=100.0,
    colonne_info=None,
):
    """
    Génère dynamiquement une règle de détection des doublons stricts et approximatifs
    sur une liste d'attributs métier (sans identifiant technique).
    """
    select_cols = ["ROW_NUMBER() OVER () AS row_idx"]
    non_empty_checks = []

    for i, attribut in enumerate(attributs):
        col_sql = f'"{attribut}"' if not attribut.startswith('"') else attribut
        if attribut in ["Nom_Rue", "Adresse", "ID_Rue"]:
            expr = normaliser_rue_sql(col_sql)
        else:
            expr = normaliser_sql(col_sql)

        select_cols.append(f"COALESCE(TRIM({expr}), '') AS cle_{i}")
        non_empty_checks.append(f"COALESCE(TRIM({expr}), '') != ''")

    if colonne_info:
        info_sql = f'"{colonne_info}"' if not colonne_info.startswith('"') else colonne_info
        select_cols.append(f"COALESCE(CAST({info_sql} AS VARCHAR), 'N/A') AS info_val")

    # Au moins un attribut principal doit être renseigné
    where_base = " OR ".join(non_empty_checks)

    # Calcul de similarité par attribut et gestion des champs optionnels (ex: Adresse vide)
    sim_par_attr = []
    both_present_flags = []
    lev_total_expr = []

    for i in range(len(attributs)):
        sim_i = _expr_similarite_sql(f"a.cle_{i}", f"b.cle_{i}", methode=methode)
        sim_par_attr.append(sim_i)
        both_present_flags.append(f"(a.cle_{i} != '' AND b.cle_{i} != '')")
        lev_total_expr.append(f"levenshtein(a.cle_{i}, b.cle_{i})")

    # Moyenne de similarité sur les attributs renseignés dans les deux lignes
    numerateur = " + ".join(
        f"CASE WHEN {both_present_flags[i]} THEN {sim_par_attr[i]} ELSE 0.0 END"
        for i in range(len(attributs))
    )
    denominateur = " + ".join(
        f"CASE WHEN {both_present_flags[i]} THEN 1.0 ELSE 0.0 END"
        for i in range(len(attributs))
    )
    all_present = " AND ".join(both_present_flags)
    score_sim_expr = f"(({numerateur}) / GREATEST(({denominateur}), 1.0))"
    dist_lev_sum = " + ".join(lev_total_expr)

    # Affichage lisible des paires détectées
    label_a = " || ' | ' || ".join(
        f"COALESCE(NULLIF(a.cle_{i}, ''), 'VIDE')" for i in range(len(attributs))
    )
    label_b = " || ' | ' || ".join(
        f"COALESCE(NULLIF(b.cle_{i}, ''), 'VIDE')" for i in range(len(attributs))
    )

    if colonne_info:
        entite_a = f"({label_a}) || ' [{colonne_info}: ' || a.info_val || ']'"
        entite_b = f"({label_b}) || ' [{colonne_info}: ' || b.info_val || ']'"
    else:
        entite_a = label_a
        entite_b = label_b

    # Condition de blocage léger sur le premier attribut pour éviter les comparaisons absurdes
    blocking_cond = (
        f"((a.cle_0 != '' AND b.cle_0 != '' AND "
        f"(LEFT(a.cle_0, 1) = LEFT(b.cle_0, 1) OR levenshtein(a.cle_0, b.cle_0) <= 2)))"
    )

    cte_base = f"""
        WITH base AS (
            SELECT
                {', '.join(select_cols)}
            FROM {source}
            WHERE {where_base}
        ),
        paires AS (
            SELECT
                a.row_idx AS idx1,
                b.row_idx AS idx2,
                {entite_a} AS entite_1,
                {entite_b} AS entite_2,
                {score_sim_expr} AS score_sim,
                ({dist_lev_sum}) AS dist_lev,
                CASE WHEN ({all_present}) THEN 1 ELSE 0 END AS est_complet
            FROM base a
            JOIN base b ON a.row_idx < b.row_idx
            WHERE {blocking_cond}
              AND ({denominateur}) >= {max(1, len(attributs) - 1)}
        ),
        doublons_detectes AS (
            SELECT *
            FROM paires
            WHERE (est_complet = 1 AND score_sim >= {seuil_similarite})
               OR (est_complet = 0 AND score_sim >= {seuil_similarite_partiel})
        ),
        lignes_en_doublon AS (
            SELECT idx1 AS idx FROM doublons_detectes
            UNION
            SELECT idx2 AS idx FROM doublons_detectes
        )
    """

    sql_resultat = f"""
        {cte_base}
        SELECT
            (SELECT COUNT(*) FROM base) AS total,
            (SELECT COUNT(*) FROM base) - (SELECT COUNT(*) FROM lignes_en_doublon) AS conformes
    """

    sql_details = f"""
        {cte_base}
        SELECT
            entite_1 || ' <-> ' || entite_2 ||
            ' (Sim: ' || CAST(ROUND(score_sim * 100, 1) AS VARCHAR) || '%, Lev: ' || CAST(dist_lev AS VARCHAR) || ')' AS valeur,
            2 AS occurrences
        FROM doublons_detectes
        ORDER BY score_sim DESC, dist_lev ASC
        LIMIT 10
    """

    return {
        "metrique": metrique,
        "source": source,
        "attribut": " + ".join(attributs),
        "ref_source": None,
        "ref_attribut": None,
        "type_controle": type_controle,
        "sql": sql_resultat,
        "sql_details": sql_details,
        "seuil": seuil_score,
    }


# =========================================================
# 4. RÈGLE SPÉCIFIQUE CSP : SOUS-DESCRIPTIONS PARTAGÉES
#    (Découpage par ',' et 'et' + Similarité + Score & Seuil)
# =========================================================

def construire_regle_csp_sous_descriptions(
    methode="hybride",
    seuil_similarite=0.85,
    seuil_score=100.0,
):
    """
    Découpe chaque description CSP par ',' et 'et', normalise les sous-descriptions,
    et vérifie par similarité (Jaro-Winkler / N-grammes / Levenshtein) si une sous-description
    apparaît dans plusieurs lignes CSP distinctes. Calcule un score (%) avec seuil.
    """
    sim_expr = _expr_similarite_sql("a.seg_norm", "b.seg_norm", methode=methode)

    cte_base = f"""
        WITH csp_lignes AS (
            SELECT
                ROW_NUMBER() OVER () AS row_idx,
                CAST("Desc" AS VARCHAR) AS raw_desc
            FROM csp
            WHERE "Desc" IS NOT NULL AND TRIM(CAST("Desc" AS VARCHAR)) != ''
        ),
        segments AS (
            SELECT DISTINCT
                row_idx,
                raw_desc,
                UNNEST(
                    STRING_SPLIT(
                        REGEXP_REPLACE(
                            REGEXP_REPLACE(
                                LOWER(raw_desc),
                                ',|\\bet\\b',
                                '|',
                                'g'
                            ),
                            '\\s+',
                            ' ',
                            'g'
                        ),
                        '|'
                    )
                ) AS segment
            FROM csp_lignes
        ),
        segments_normalises AS (
            SELECT DISTINCT
                row_idx,
                raw_desc,
                TRIM({normaliser_sql('segment')}) AS seg_norm
            FROM segments
            WHERE TRIM(segment) != ''
        ),
        paires_segments AS (
            SELECT
                a.row_idx AS idx1,
                b.row_idx AS idx2,
                a.seg_norm AS seg_1,
                b.seg_norm AS seg_2,
                a.raw_desc AS desc_1,
                b.raw_desc AS desc_2,
                {sim_expr} AS score_sim,
                levenshtein(a.seg_norm, b.seg_norm) AS dist_lev
            FROM segments_normalises a
            JOIN segments_normalises b
                ON a.row_idx < b.row_idx
            WHERE LENGTH(a.seg_norm) > 2
              AND LENGTH(b.seg_norm) > 2
              AND ({sim_expr}) >= {seuil_similarite}
        ),
        lignes_csp_en_doublon AS (
            SELECT idx1 AS idx FROM paires_segments
            UNION
            SELECT idx2 AS idx FROM paires_segments
        )
    """

    sql_resultat = f"""
        {cte_base}
        SELECT
            (SELECT COUNT(*) FROM csp_lignes) AS total,
            (SELECT COUNT(*) FROM csp_lignes) - (SELECT COUNT(*) FROM lignes_csp_en_doublon) AS conformes
    """

    sql_details = f"""
        {cte_base}
        SELECT
            '[' || seg_1 || '] <-> [' || seg_2 || '] (Sim: ' ||
            CAST(ROUND(score_sim * 100, 1) AS VARCHAR) || '%, Lev: ' || CAST(dist_lev AS VARCHAR) ||
            ') => (' || desc_1 || ' ; ' || desc_2 || ')' AS valeur,
            2 AS occurrences
        FROM paires_segments
        ORDER BY score_sim DESC, dist_lev ASC
        LIMIT 10
    """

    return {
        "metrique": "Unicite_Sous_Descriptions_CSP",
        "source": "csp",
        "attribut": "Desc (sous-descriptions)",
        "ref_source": None,
        "ref_attribut": None,
        "type_controle": "Unicité sous-descriptions (approximative)",
        "sql": sql_resultat,
        "sql_details": sql_details,
        "seuil": seuil_score,
    }


# =========================================================
# 5. DÉFINITION DES RÈGLES PAR TABLE
#    (Population Paris & Evry, IRIS, CSP ; rien sur Consommation)
# =========================================================

RULES_UNICITE = [
    # POPULATION PARIS : Nom + Prénom + Adresse (hors ID_Personne)
    construire_regle(
        metrique="Unicite_Identite_Population_Paris",
        source="population_paris",
        attributs=["Nom", "Prénom", "Adresse"],
        type_controle="Unicité identité (approximative)",
        methode="hybride",
        seuil_similarite=0.85,
        seuil_score=100.0,
    ),

    # POPULATION EVRY : Nom + Prénom + Adresse (hors ID_Personne)
    construire_regle(
        metrique="Unicite_Identite_Population_Evry",
        source="population_evry",
        attributs=["Nom", "Prénom", "Adresse"],
        type_controle="Unicité identité (approximative)",
        methode="hybride",
        seuil_similarite=0.85,
        seuil_score=100.0,
    ),

    # IRIS : Combinaison ID_Rue + ID_Ville -> unicité du rattachement ID_IRIS
    construire_regle(
        metrique="Unicite_Mappage_Rue_Ville_IRIS",
        source="iris",
        attributs=["ID_Rue", "ID_Ville"],
        type_controle="Unicité mappage IRIS (approximative)",
        methode="hybride",
        seuil_similarite=0.85,
        seuil_score=100.0,
        colonne_info="ID_IRIS",
    ),

    # CSP : Unicité des sous-descriptions entre différentes lignes CSP
    construire_regle_csp_sous_descriptions(
        methode="hybride",
        seuil_similarite=0.85,
        seuil_score=100.0,
    ),
]


# =========================================================
# 6. EXÉCUTION D'UNE MÉTRIQUE DANS AIRFLOW
# =========================================================

def _task_id(metrique):
    return f"eval_{unicodedata.normalize('NFKD', metrique).encode('ascii', 'ignore').decode()}"


def make_eval_task(rule):
    tid = _task_id(rule["metrique"])

    @task(task_id=tid)
    def _evaluate():
        log = get_logger()
        context = get_current_context()
        run_id = context["run_id"]

        record = {
            "eval_id": str(uuid.uuid4()),
            "metrique": rule["metrique"],
            "source": rule["source"],
            "attribut": rule["attribut"],
            "ref_source": rule.get("ref_source"),
            "ref_attribut": rule.get("ref_attribut"),
            "total_lignes": None,
            "total_conformes": None,
            "resultat": None,
            "datetime": datetime.now(),
        }

        statut, message, details_str = "OK", "", ""

        try:
            conn = duckdb.connect(":memory:")
            try:
                with step(log, "Connexion aux sources staging"):
                    for table in SOURCES:
                        conn.execute(f"ATTACH '{STAGING_DIR}/{table}.duckdb' AS db_{table} (READ_ONLY)")
                        conn.execute(f"CREATE VIEW {table} AS SELECT * FROM db_{table}.{table}")

                with step(log, "Calcul de la métrique d'unicité approximative"):
                    total, conformes = conn.execute(rule["sql"]).fetchone()
                    record["total_lignes"] = int(total or 0)
                    record["total_conformes"] = int(conformes or 0)

                with step(log, "Extraction des doublons approximatifs"):
                    if rule.get("sql_details"):
                        rows = conn.execute(rule["sql_details"]).fetchall()
                        details_str = " ; ".join(str(val) for val, _ in rows)

            finally:
                conn.close()

            if record["total_lignes"] == 0:
                raise ValueError("Aucune ligne valide à contrôler.")

            record["resultat"] = (record["total_conformes"] / record["total_lignes"]) * 100.0

            if record["resultat"] < rule["seuil"]:
                statut = "ANOMALIE"
                message = details_str if details_str else "Doublons approximatifs détectés."
            else:
                statut = "OK"
                message = "Aucun doublon strict ou approximatif détecté."

        except Exception as erreur:
            statut, message = "ERREUR", str(erreur)
            log.exception("Erreur lors de l'évaluation : %s", rule["metrique"])

        write_eval_log(run_id, tid, record, statut, message)

    return _evaluate()


# =========================================================
# 7. EXPORT EXCEL CONSOLIDÉ (9 COLONNES)
# =========================================================

@dag(
    start_date=datetime(2026, 11, 2),
    schedule=None,
    catchup=False,
    tags=["M2_DataScale", "Qualité", "Unicité", "Excel"],
)
def dag_evaluation_unicite():

    @task(trigger_rule="all_done")
    def export_excel_and_check():
        log = get_logger()
        run_id = get_current_context()["run_id"]
        os.makedirs(PATH_OUTPUT_DIR, exist_ok=True)
        lignes_excel = []

        rule_types = {r["metrique"]: r["type_controle"] for r in RULES_UNICITE}

        for fpath in glob.glob(os.path.join(PATH_AUDIT_DIR, "eval_*.duckdb")):
            try:
                conn = duckdb.connect(fpath, read_only=True)
                try:
                    evaluations = conn.execute(
                        """
                        SELECT e.metrique, e.total_lignes, e.total_conformes, e.resultat, e.statut, e.message, o.Source, o.Attribut
                        FROM Evaluation e
                        LEFT JOIN Objet_evalue o ON e.ID = o.ID_Evaluation
                        WHERE e.run_id = ?
                        """,
                        [run_id],
                    ).fetchall()

                    for metrique, total, conformes, resultat, statut, message, source, attribut in evaluations:
                        lignes_excel.append({
                            "ID_Execution": run_id,
                            "Table_Source": source if source else "N/A",
                            "Parametre_Controle": attribut if attribut else metrique,
                            "Type_Controle": rule_types.get(metrique, "Contrôle d'unicité"),
                            "Total_Lignes": total,
                            "Nombre_Non_Conformes": (int(total) - int(conformes)) if total is not None and conformes is not None else None,
                            "Score_%": round(float(resultat), 2) if resultat is not None else None,
                            "Statut": statut,
                            "Details": message,
                        })
                finally:
                    conn.close()
            except Exception as e:
                log.warning("Erreur lecture audit %s : %s", fpath, e)

        if os.path.exists(PATH_EXCEL):
            wb = openpyxl.load_workbook(PATH_EXCEL)
            ws = wb["Historique_Unicite"] if "Historique_Unicite" in wb.sheetnames else wb.create_sheet("Historique_Unicite")
        else:
            wb = openpyxl.Workbook()
            ws = wb.active
            ws.title = "Historique_Unicite"

        if ws.max_row == 1 and ws.cell(1, 1).value is None:
            for idx, header in enumerate(HEADERS, start=1):
                ws.cell(1, idx).value = header
        else:
            if [ws.cell(1, i).value for i in range(1, len(HEADERS) + 1)] != HEADERS:
                raise ValueError("Colonnes incompatibles. Supprimez l'ancien fichier xlsx.")

        for r in range(ws.max_row, 1, -1):
            if ws.cell(r, 1).value == run_id:
                ws.delete_rows(r)

        for l in sorted(lignes_excel, key=lambda x: str(x["Parametre_Controle"])):
            ws.append([l[h] if h != "Score_%" else (f"{l[h]:.2f}%" if l[h] is not None else "N/A") for h in HEADERS])

        ws.freeze_panes = "A2"
        ws.auto_filter.ref = ws.dimensions
        for col in ws.columns:
            ws.column_dimensions[col[0].column_letter].width = min(max(max(len(str(c.value or "")) for c in col) + 2, 14), 55)

        wb.save(PATH_EXCEL)

    load_tasks = [make_loader(s) for s in SOURCES]
    eval_tasks = [make_eval_task(r) for r in RULES_UNICITE]
    check = export_excel_and_check()

    for t in eval_tasks:
        load_tasks >> t >> check


unicite_dag = dag_evaluation_unicite()