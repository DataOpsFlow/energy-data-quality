from airflow.decorators import dag, task
from datetime import datetime

@dag(
    dag_id="csp_table",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["schema", "sql-cte", "analyse-csp"]
)
def sql_cte_pipeline_schema():

    @task
    def union_populations():
        print("Extraction et UNION ALL de population_evry et population_paris")
        pass

    @task
    def union_consommations():
        print("Extraction et UNION ALL de consommation_evry et consommation_paris")
        pass

    @task
    def extract_csp():
        print("Extraction de la table de référence CSP")
        pass

    @task
    def calc_effectif_adresse():
        print("Calcul du nombre d'habitants par adresse (Window function)")
        pass

    @task
    def calc_conso_individuelle():
        print("Calcul de la consommation annuelle par personne")
        pass

    @task
    def aggregate_conso_csp():
        print("Jointure finale et moyenne par CSP (GROUP BY)")
        pass

    @task
    def load_final_view():
        print("Sauvegarde de la vue finale (vue_csp_conso_salaire_globale)")
        pass

    # Déclaration des tâches
    t_pop = union_populations()
    t_conso = union_consommations()
    t_csp = extract_csp()
    
    t_effectif = calc_effectif_adresse()
    t_conso_indiv = calc_conso_individuelle()
    t_agg = aggregate_conso_csp()
    t_load = load_final_view()

    # Définition de l'ordre d'exécution (le graphe)
    t_pop >> t_effectif
    [t_effectif, t_conso] >> t_conso_indiv
    [t_conso_indiv, t_csp] >> t_agg >> t_load

# Instanciation du DAG
dag_instance = sql_cte_pipeline_schema()