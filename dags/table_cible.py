
from datetime import datetime
from pathlib import Path

import duckdb
import pandas as pd

from airflow import DAG
from airflow.decorators import task


# -------------------------------------------------
# CHEMINS DES DOSSIERS
# -------------------------------------------------

DATA_DIR = Path("/opt/airflow/data")
STAGING_DIR = DATA_DIR / "staging"
TARGET_DIR = DATA_DIR / "target"
OUTPUT_DIR = DATA_DIR / "output"

EXCEL_FILE = OUTPUT_DIR / "table_cible.xlsx"


# -------------------------------------------------
# BASES SOURCES
# -------------------------------------------------

SOURCES = {
    "paris": STAGING_DIR / "consommation_paris.duckdb",
    "evry": STAGING_DIR / "consommation_evry.duckdb",
    "population_paris": STAGING_DIR / "population_paris.duckdb",
    "population_evry": STAGING_DIR / "population_evry.duckdb",
    "csp": STAGING_DIR / "csp.duckdb",
    "iris": STAGING_DIR / "iris.duckdb",
}


# -------------------------------------------------
# BASES CIBLES
# -------------------------------------------------

TARGETS = {
    "paris": TARGET_DIR / "Consommation_IRIS_Paris.duckdb",
    "evry": TARGET_DIR / "Consommation_IRIS_Evry.duckdb",
    "csp": TARGET_DIR / "Consommation_CSP.duckdb",
}


with DAG(
    dag_id="creation_tables_cibles",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["energie", "tables-cibles", "duckdb", "excel"],
) as dag:

    # -------------------------------------------------
    # 1. VERIFICATION DES FICHIERS SOURCES
    # -------------------------------------------------

    @task
    def verifier_fichiers():
        """Vérifier la présence des sources DuckDB."""

        for nom, chemin in SOURCES.items():
            if not chemin.exists():
                raise FileNotFoundError(
                    f"Source introuvable : {chemin}"
                )

            print(f"Source OK : {nom}")

        TARGET_DIR.mkdir(parents=True, exist_ok=True)
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

        print("Dossiers target et output vérifiés.")

    # -------------------------------------------------
    # 2. CREATION DES TABLES CIBLES
    # -------------------------------------------------

    @task
    def creer_tables_cibles():
        """Construire les trois tables cibles dans DuckDB."""

        conn = duckdb.connect(":memory:")

        try:
            # Connexion aux six bases sources en lecture seule
            for nom, chemin in SOURCES.items():
                conn.execute(
                    f"ATTACH '{chemin}' AS {nom} (READ_ONLY)"
                )

            # Connexion aux trois bases cibles
            for nom, chemin in TARGETS.items():
                conn.execute(
                    f"ATTACH '{chemin}' AS cible_{nom}"
                )

            # -----------------------------------------
            # NORMALISATION DES NOMS DE RUES
            # -----------------------------------------

            conn.execute("""
                CREATE MACRO normaliser_rue(rue) AS (
                    TRIM(
                        REGEXP_REPLACE(
                            UPPER(TRIM(rue)),
                            '^(RUE|BOULEVARD|BD|BVD|AVENUE|AV|ALLEE|ALLÉE|SQUARE|PLACE|IMPASSE|CHEMIN|ROUTE|QUAI|PASSAGE|SENTIER|VOIE|ESPLANADE|COURS|PROMENADE|CITE|CITÉ|RESIDENCE|RÉSIDENCE|PARVIS|ROND[- ]POINT|MAIL|VILLA|FAUBOURG|HAMEAU|LOTISSEMENT)[[:space:]]+',
                            ''
                        )
                    )
                )
            """)

            print("Fonction de normalisation des rues créée.")

            # -----------------------------------------
            # 1. CONSOMMATION PARIS PAR IRIS
            # -----------------------------------------

            conn.execute("""
                CREATE OR REPLACE TABLE
                cible_paris.Consommation_IRIS_Paris AS

                SELECT
                    i.ID_IRIS,
                    AVG(c.NB_KW_Jour)
                        AS Conso_moyenne_annuelle

                FROM paris.consommation_paris c

                JOIN iris.iris i
                    ON normaliser_rue(c.Nom_Rue)
                     = normaliser_rue(i.ID_Rue)

                   AND UPPER(TRIM(i.ID_Ville)) = 'PARIS'

                GROUP BY i.ID_IRIS
            """)

            print("Table Paris construite.")

            # -----------------------------------------
            # 2. CONSOMMATION EVRY PAR IRIS
            # -----------------------------------------

            conn.execute("""
                CREATE OR REPLACE TABLE
                cible_evry.Consommation_IRIS_Evry AS

                SELECT
                    i.ID_IRIS,
                    AVG(c.NB_KW_Jour)
                        AS Conso_moyenne_annuelle

                FROM evry.consommation_evry c

                LEFT JOIN iris.iris i
                    ON POSITION(
                        normaliser_rue(i.ID_Rue)
                        IN normaliser_rue(c.Nom_Rue)
                    ) > 0

                   AND UPPER(TRIM(i.ID_Ville))
                       = 'EVRY-COURCOURONNES'

                GROUP BY i.ID_IRIS
            """)

            print("Table Evry construite.")

            # -----------------------------------------
            # 3. CONSOMMATION PAR CSP
            # -----------------------------------------

            conn.execute("""
                CREATE OR REPLACE TABLE
                cible_csp.Consommation_CSP AS

                WITH

                -- Population Paris : extraction des adresses
                extraction_paris AS (
                    SELECT
                        ID_Personne,
                        Adresse,
                        TRIM(CSP) AS CSP,
                        TRIM(SPLIT_PART(Adresse, ',', 2))
                            AS Adresse_extraite

                    FROM population_paris.population_paris
                ),

                population_paris AS (
                    SELECT
                        *,

                        TRY_CAST(
                            SPLIT_PART(
                                Adresse_extraite,
                                ' ',
                                1
                            ) AS INTEGER
                        ) AS Numero,

                        TRIM(
                            SUBSTRING(
                                Adresse_extraite,
                                POSITION(
                                    ' ' IN Adresse_extraite
                                ) + 1
                            )
                        ) AS Rue_brute

                    FROM extraction_paris
                ),

                cles_paris AS (
                    SELECT
                        *,
                        normaliser_rue(Rue_brute) AS Rue

                    FROM population_paris
                ),

                jointure_paris AS (
                    SELECT
                        CASE
                            WHEN POSITION(
                                'agriculteur' IN LOWER(p.CSP)
                            ) > 0 THEN 1

                            WHEN POSITION(
                                'ommer' IN LOWER(p.CSP)
                            ) > 0
                            OR POSITION(
                                'artisan' IN LOWER(p.CSP)
                            ) > 0 THEN 2

                            WHEN POSITION(
                                'cadre' IN LOWER(p.CSP)
                            ) > 0 THEN 3

                            WHEN POSITION(
                                'rofessions interm' IN LOWER(p.CSP)
                            ) > 0 THEN 4

                            WHEN POSITION(
                                'employ' IN LOWER(p.CSP)
                            ) > 0 THEN 5

                            WHEN POSITION(
                                'ouvrier' IN LOWER(p.CSP)
                            ) > 0 THEN 6

                            ELSE NULL
                        END AS ID_CSP,

                        c.NB_KW_Jour

                    FROM cles_paris p

                    JOIN paris.consommation_paris c
                        ON p.Numero = TRY_CAST(c.N AS INTEGER)
                       AND p.Rue = normaliser_rue(c.Nom_Rue)
                ),

                -- Population Evry : extraction des adresses
                population_evry AS (
                    SELECT
                        ID_Personne,
                        Adresse,
                        CSP,

                        TRIM(SPLIT_PART(Adresse, ',', 3))
                            AS Adresse_extraite

                    FROM population_evry.population_evry
                ),

                extraction_evry AS (
                    SELECT
                        ID_Personne,
                        Adresse,
                        CSP,

                        TRY_CAST(
                            REGEXP_EXTRACT(
                                TRIM(Adresse_extraite),
                                '^([0-9]+)',
                                1
                            ) AS INTEGER
                        ) AS Numero,

                        normaliser_rue(
                            REGEXP_EXTRACT(
                                UPPER(TRIM(Adresse_extraite)),
                                '^[0-9]+[[:space:]]*(BIS|TER|QUATER)?[[:space:]]*(.*)$',
                                2
                            )
                        ) AS Cle_rue

                    FROM population_evry
                ),

                consommation_evry AS (
                    SELECT
                        *,
                        normaliser_rue(Nom_Rue) AS Cle_rue

                    FROM evry.consommation_evry
                ),

                jointure_evry AS (
                    SELECT
                        TRY_CAST(p.CSP AS INTEGER) AS ID_CSP,
                        c.NB_KW_Jour

                    FROM extraction_evry p

                    LEFT JOIN consommation_evry c
                        ON p.Numero = TRY_CAST(c.N AS INTEGER)
                       AND p.Cle_rue = c.Cle_rue
                ),

                toutes_les_donnees AS (
                    SELECT
                        ID_CSP,
                        NB_KW_Jour

                    FROM jointure_paris

                    WHERE ID_CSP IS NOT NULL

                    UNION ALL

                    SELECT
                        ID_CSP,
                        NB_KW_Jour

                    FROM jointure_evry

                    WHERE ID_CSP IS NOT NULL
                )

                SELECT
                    s.ID_CSP,

                    AVG(t.NB_KW_Jour)
                        AS Conso_moyenne_annuelle,

                    s.Salair_Moyen AS Salaire_Moyen

                FROM toutes_les_donnees t

                JOIN csp.csp s
                    ON t.ID_CSP = s.ID_CSP

                GROUP BY
                    s.ID_CSP,
                    s.Salair_Moyen
            """)

            print("Table CSP construite.")

        finally:
            conn.close()

    # -------------------------------------------------
    # 3. VERIFICATION DES TABLES CIBLES
    # -------------------------------------------------

    @task
    def verifier_tables():
        """Vérifier les trois bases cibles."""

        noms_tables = {
            "paris": "Consommation_IRIS_Paris",
            "evry": "Consommation_IRIS_Evry",
            "csp": "Consommation_CSP",
        }

        for nom, chemin in TARGETS.items():

            conn = duckdb.connect(
                str(chemin),
                read_only=True
            )

            try:
                table = noms_tables[nom]

                nombre = conn.execute(
                    f'SELECT COUNT(*) FROM "{table}"'
                ).fetchone()[0]

                print(f"{table} : {nombre} lignes")

                print(
                    conn.execute(
                        f'SELECT * FROM "{table}"'
                    ).df().to_string(index=False)
                )

            finally:
                conn.close()

        print("Vérification terminée.")

    # -------------------------------------------------
    # 4. EXPORT DES TABLES VERS EXCEL
    # -------------------------------------------------

    @task
    def exporter_vers_excel():
        """Exporter les trois tables cibles vers Excel."""

        noms_tables = {
            "paris": "Consommation_IRIS_Paris",
            "evry": "Consommation_IRIS_Evry",
            "csp": "Consommation_CSP",
        }

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

        # Le fichier Excel est recréé à chaque exécution
        with pd.ExcelWriter(
            str(EXCEL_FILE),
            engine="openpyxl",
            mode="w"
        ) as writer:

            for nom, chemin in TARGETS.items():

                table = noms_tables[nom]

                conn = duckdb.connect(
                    str(chemin),
                    read_only=True
                )

                try:
                    df = conn.execute(
                        f'SELECT * FROM "{table}"'
                    ).df()

                    df.to_excel(
                        writer,
                        sheet_name=table,
                        index=False
                    )

                    print(
                        f"Export OK : {table} - {len(df)} lignes"
                    )

                finally:
                    conn.close()

        print(f"Export Excel terminé : {EXCEL_FILE}")

    # -------------------------------------------------
    # ORDRE D'EXECUTION DU DAG
    # -------------------------------------------------

    fichiers = verifier_fichiers()
    creation = creer_tables_cibles()
    verification = verifier_tables()
    export = exporter_vers_excel()

    fichiers >> creation >> verification >> export
