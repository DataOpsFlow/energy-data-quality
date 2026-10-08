from airflow import DAG
from airflow.decorators import task
from datetime import datetime
import pandas as pd

# Use absolute paths mapped inside the container
SOURCE_FILE = "/opt/airflow/data/consommation.csv"
EXTRACTED_FILE = "/opt/airflow/data/extracted.csv"
OUTPUT_FILE = "/opt/airflow/data/consommation_clean.csv"

with DAG(
    dag_id="qualite_donnees_energie",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["qualite-donnees", "energie"],
) as dag:

    @task
    def extract():
        df = pd.read_csv(SOURCE_FILE)
        print("Données extraites :")
        print(df)
        df.to_csv(EXTRACTED_FILE, index=False)

    @task
    def transform():
        df = pd.read_csv(EXTRACTED_FILE)
        # Standardisation du nom des rues
        df["Nom_Rue"] = df["Nom_Rue"].str.strip().str.title()
        # Suppression des doublons
        df = df.drop_duplicates()
        print("Données transformées :")
        print(df)
        df.to_csv(OUTPUT_FILE, index=False)

    @task
    def load():
        df = pd.read_csv(OUTPUT_FILE)
        print("Données finales :")
        print(df)
        print("ETL terminé avec succès.")

    extract_task = extract()
    transform_task = transform()
    load_task = load()

    extract_task >> transform_task >> load_task