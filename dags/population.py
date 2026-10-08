from airflow.decorators import dag, task
from datetime import datetime

@dag(
    dag_id="evry_table",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["schema", "sql-extraction", "S2"]
)
def sql_pipeline_schema_s2():

    @task
    def extract_s2_consommation():
        print("Lecture de la table S2_Consommation")
        pass

    @task
    def extract_s4_iris():
        print("Lecture de la table S4_IRIS")
        pass

    @task
    def join_datasets():
        print("Jointure des tables sur la rue et le code postal")
        pass

    @task
    def calculate_annual_avg():
        print("Calcul de la moyenne annuelle par IRIS (GROUP BY)")
        pass

    @task
    def load_results():
        print("Sauvegarde du résultat final")
        pass

    # Déclaration des dépendances
    task_conso = extract_s2_consommation()
    task_iris = extract_s4_iris()
    task_join = join_datasets()
    task_agg = calculate_annual_avg()
    task_load = load_results()

    # Le graphe d'exécution
    [task_conso, task_iris] >> task_join >> task_agg >> task_load

# Instanciation du DAG
dag_instance = sql_pipeline_schema_s2()