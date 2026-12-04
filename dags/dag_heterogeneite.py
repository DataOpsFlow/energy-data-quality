import os
import re
import numpy as np
import pandas as pd
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

DATA_DIR_RAW = '/opt/airflow/data/raw'
DATA_DIR_OUTPUT = '/opt/airflow/data/output'
DATA_DIR_TMP = '/opt/airflow/data/tmp'

SOURCES = ['Consommation_Paris', 'Consommation_Evry']
F_ECHELLE = "Hétérogénéité d'échelle (inter-sources)"
PK = ['ID_Adr']
SCALE_FIX = {'Consommation_Paris': 0.001}


# ------------------------------------------------------------------ utilitaires
def to_float(v):
    if pd.isna(v):
        return np.nan
    s = re.sub(r'[^\d.,-]', '', str(v)).replace(',', '.')
    if s.count('.') > 1:
        return np.nan
    try:
        return float(s)
    except ValueError:
        return np.nan


# ------------------------------------------------------------------ tâches (carrés du DAG)

def step_1_load_sources(**kwargs):
    """Carré 1 : Chargement des sources brutes."""
    os.makedirs(DATA_DIR_TMP, exist_ok=True)
    os.makedirs(DATA_DIR_OUTPUT, exist_ok=True)
    for nom in SOURCES:
        df = pd.read_csv(
            os.path.join(DATA_DIR_RAW, f'{nom}.csv'),
            dtype=str,
            keep_default_na=False,
            na_values=['']
        )
        df.to_pickle(os.path.join(DATA_DIR_TMP, f'{nom}_raw.pkl'))


def step_2_compute_medians(**kwargs):
    """Carré 2 : Conversion numérique et calcul des médianes Paris / Évry."""
    medians = {}
    for nom in SOURCES:
        df = pd.read_pickle(os.path.join(DATA_DIR_TMP, f'{nom}_raw.pkl'))
        vals = df['NB_KW_Jour'].dropna().map(to_float).dropna()
        medians[nom] = float(max(vals.median(), 1e-12)) if len(vals) else 0.0
    pd.to_pickle(medians, os.path.join(DATA_DIR_TMP, 'medians.pkl'))


def step_3_evaluate_scale(**kwargs):
    """Carré 3 : Contrôle de la plage [m_autre/100, 100*m_autre] et export Evaluation."""
    medians = pd.read_pickle(os.path.join(DATA_DIR_TMP, 'medians.pkl'))
    dt = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    metrique = "« NB_KW_Jour » est à la même échelle que dans l'autre ville (écart inférieur à ×100)."

    ev, ob = [], []
    paires = [
        ('Consommation_Paris', 'Consommation_Evry'),
        ('Consommation_Evry', 'Consommation_Paris')
    ]

    for idx, (src, autre) in enumerate(paires, start=1):
        df = pd.read_pickle(os.path.join(DATA_DIR_TMP, f'{src}_raw.pkl'))
        vals = df['NB_KW_Jour'].dropna().map(to_float).dropna()
        m_autre = medians[autre]

        ok = int(((vals >= m_autre / 100) & (vals <= 100 * m_autre)).sum())
        total = len(vals)
        taux = round(ok / total * 100, 2) if total > 0 else np.nan

        ev.append({
            'ID': idx,
            'Facteur': F_ECHELLE,
            'datetime': dt,
            'métrique': metrique,
            'resultat': taux,
            'total_conformes': ok,
            'total_lignes': total,
            'code_mesure': 'ECHELLE_KW'
        })
        ob.append({
            'ID': idx,
            'Source': src,
            'Attribut': 'NB_KW_Jour',
            'ID_Evaluation': idx,
            'Réf': False
        })

    pd.DataFrame(ev).to_csv(os.path.join(DATA_DIR_OUTPUT, 'Evaluation.csv'), index=False)
    pd.DataFrame(ob).to_csv(os.path.join(DATA_DIR_OUTPUT, 'Objet_evalue.csv'), index=False)


def step_4_harmonize_scale(**kwargs):
    """Carré 4 : Division par 1000 sur Paris et journalisation des corrections."""
    log = []

    for nom in SOURCES:
        df = pd.read_pickle(os.path.join(DATA_DIR_TMP, f'{nom}_raw.pkl'))
        ids = df[PK].astype(str).agg(' | '.join, axis=1)

        if nom in SCALE_FIX:
            facteur = SCALE_FIX[nom]
            old = df['NB_KW_Jour']

            def harmonize(v, f=facteur):
                num = to_float(v)
                if pd.isna(num):
                    return v
                res = round(num * f, 6)
                return str(int(res)) if res.is_integer() else str(res)

            new = old.map(harmonize)
            diff = ~((old == new) | (old.isna() & new.isna()))

            for i in df.index[diff]:
                log.append({
                    'Source': nom,
                    'Attribut': 'NB_KW_Jour',
                    'ID_tuple': ids[i],
                    'valeur_avant': old[i],
                    'valeur_apres': new[i],
                    'regle': 'ECHELLE_KW',
                    'remarque': (
                        "Harmonisation d'échelle (÷ 1000) : écart d'environ 3 ordres de grandeur "
                        "détecté entre Paris et Évry (règle projet, signification métrologique à confirmer)."
                    )
                })
            df['NB_KW_Jour'] = new

        df.to_pickle(os.path.join(DATA_DIR_TMP, f'{nom}_cleaned.pkl'))

    pd.DataFrame(
        log,
        columns=['Source', 'Attribut', 'ID_tuple', 'valeur_avant', 'valeur_apres', 'regle', 'remarque']
    ).to_csv(os.path.join(DATA_DIR_OUTPUT, 'Anomalies_corrections.csv'), index=False)


def step_5_export_cleaned(**kwargs):
    """Carré 5 : Export des fichiers CSV nettoyés finaux."""
    for nom in SOURCES:
        df = pd.read_pickle(os.path.join(DATA_DIR_TMP, f'{nom}_cleaned.pkl'))
        df.to_csv(os.path.join(DATA_DIR_OUTPUT, f'{nom}_Cleaned.csv'), index=False)


# ------------------------------------------------------------------ Définition du DAG
with DAG(
    'data_quality_heterogeneite',
    default_args={'owner': 'airflow'},
    schedule=None,
    catchup=False
) as dag:

    t1_load = PythonOperator(
        task_id='load_source_files',
        python_callable=step_1_load_sources
    )

    t2_medians = PythonOperator(
        task_id='compute_medians',
        python_callable=step_2_compute_medians
    )

    t3_evaluate = PythonOperator(
        task_id='evaluate_scale_heterogeneity',
        python_callable=step_3_evaluate_scale
    )

    t4_harmonize = PythonOperator(
        task_id='harmonize_scale_and_log',
        python_callable=step_4_harmonize_scale
    )

    t5_export = PythonOperator(
        task_id='export_cleaned_files',
        python_callable=step_5_export_cleaned
    )

    t1_load >> t2_medians >> t3_evaluate >> t4_harmonize >> t5_export
