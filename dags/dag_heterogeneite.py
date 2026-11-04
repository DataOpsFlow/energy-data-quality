import os
import re
import numpy as np
import pandas as pd
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

# Définition des nouveaux chemins
DATA_DIR_RAW = '/opt/airflow/data/raw'
DATA_DIR_OUTPUT = '/opt/airflow/data/output'

def evaluate_heterogeneite(**kwargs):
    # Création du dossier output s'il n'existe pas
    os.makedirs(DATA_DIR_OUTPUT, exist_ok=True)

    # Chargement depuis le dossier raw
    datasets = {
        'Population_Paris': pd.read_csv(os.path.join(DATA_DIR_RAW, 'Population_Paris.csv')),
        'Population_Evry': pd.read_csv(os.path.join(DATA_DIR_RAW, 'Population_Evry.csv')),
        'Consommation_Paris': pd.read_csv(os.path.join(DATA_DIR_RAW, 'Consommation_Paris.csv')),
        'Consommation_Evry': pd.read_csv(os.path.join(DATA_DIR_RAW, 'Consommation_Evry.csv')),
        'IRIS': pd.read_csv(os.path.join(DATA_DIR_RAW, 'IRIS.csv')),
        'CSP': pd.read_csv(os.path.join(DATA_DIR_RAW, 'CSP.csv'))
    }
    
    evaluations = []
    objets_evalues = []
    eval_id = 1
    obj_id = 1
    dt_now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    def add_eval_record(facteur, metrique, taux, conf, total, source, attribut):
        nonlocal eval_id, obj_id
        evaluations.append({
            'ID': eval_id, 'Facteur': facteur, 'datetime': dt_now, 
            'métrique': metrique, 'resultat': f"{taux:.2f}%", 
            'total_conformes': conf, 'total_lignes': total
        })
        
        # L'attribut 'Réf' est désormais toujours 'False' comme demandé
        objets_evalues.append({
            'ID': obj_id, 'Source': source, 'Attribut': attribut, 
            'ID_Evaluation': eval_id, 'Réf': False
        })
        
        eval_id += 1; obj_id += 1

    # 1. Hétérogénéité des types intra-colonne
    desc_type_intra = "Homogénéité intra-colonne : Vérifie que toutes les cellules d'une colonne partagent strictement le même type de donnée. Les valeurs nulles sont exclues de l'évaluation."
    for nom_source, df in datasets.items():
        for col in df.columns:
            serie_non_nulle = df[col].dropna()
            total_evaluable = len(serie_non_nulle)
            if total_evaluable > 0:
                types_cellules = serie_non_nulle.apply(lambda x: type(x).__name__)
                type_dominant = types_cellules.mode()[0]
                conformes = int((types_cellules == type_dominant).sum())
                taux = (conformes / total_evaluable) * 100
            else:
                conformes = 0; taux = 0.0
            add_eval_record('Hétérogénéité des types (Intra-colonne)', desc_type_intra, taux, conformes, total_evaluable, nom_source, col)

    # 2. Hétérogénéité Sémantique (CSP)
    desc_sem = "Vérifie que la colonne utilise les codes numériques officiels à la place du texte libre."
    df_pop_p, df_pop_e = datasets['Population_Paris'], datasets['Population_Evry']
    if 'CSP' in df_pop_p.columns and 'CSP' in df_pop_e.columns:
        tot_p = df_pop_p['CSP'].notna().sum()
        tot_e = df_pop_e['CSP'].notna().sum()
        conf_csp_p = int(df_pop_p['CSP'].dropna().astype(str).str.isnumeric().sum())
        conf_csp_e = int(df_pop_e['CSP'].dropna().astype(str).str.isnumeric().sum())
        add_eval_record('Hétérogénéité sémantique', desc_sem, (conf_csp_p/tot_p*100) if tot_p else 0, conf_csp_p, tot_p, 'Population_Paris', 'CSP')
        add_eval_record('Hétérogénéité sémantique', desc_sem, (conf_csp_e/tot_e*100) if tot_e else 0, conf_csp_e, tot_e, 'Population_Evry', 'CSP')

    # 3. Hétérogénéité de conventions numériques (Consommation & Salaires CSP)
    desc_num = "Format Float Standard : Vérifie l'absence de chaînes de caractères polluantes (espaces, unités) dans une métrique mathématique."
    def is_clean_float(val):
        if pd.isna(val): return False
        try: float(val); return True
        except ValueError: return False
        
    df_cons_p, df_cons_e = datasets['Consommation_Paris'], datasets['Consommation_Evry']
    df_csp = datasets['CSP']
    if 'NB_KW_Jour' in df_cons_p.columns and 'NB_KW_Jour' in df_cons_e.columns:
        tot_p = df_cons_p['NB_KW_Jour'].notna().sum()
        tot_e = df_cons_e['NB_KW_Jour'].notna().sum()
        conf_kw_p = int(df_cons_p['NB_KW_Jour'].apply(is_clean_float).sum())
        conf_kw_e = int(df_cons_e['NB_KW_Jour'].apply(is_clean_float).sum())
        add_eval_record('Hétérogénéité numérique', desc_num, (conf_kw_p/tot_p*100) if tot_p else 0, conf_kw_p, tot_p, 'Consommation_Paris', 'NB_KW_Jour')
        add_eval_record('Hétérogénéité numérique', desc_num, (conf_kw_e/tot_e*100) if tot_e else 0, conf_kw_e, tot_e, 'Consommation_Evry', 'NB_KW_Jour')

    for col in ['Salaire_Min', 'Salaire_Max']:
        if col in df_csp.columns:
            tot_csp = df_csp[col].notna().sum()
            conf_csp = int(df_csp[col].apply(is_clean_float).sum())
            add_eval_record('Hétérogénéité numérique', desc_num, (conf_csp/tot_csp*100) if tot_csp else 0, conf_csp, tot_csp, 'CSP', col)

    # 4. Hétérogénéité de format (Code Postal)
    desc_cp = "Format Code Postal : Vérifie que le code postal est composé strictement de 5 chiffres (sans lettres ni caractères spéciaux)."
    def is_valid_cp(val):
        if pd.isna(val): return False
        return bool(re.match(r'^\d{5}$', str(val).strip().replace('.0', '')))

    for nom_source, df in [('Consommation_Paris', df_cons_p), ('Consommation_Evry', df_cons_e)]:
        if 'Code_Postal' in df.columns:
            tot_cp = df['Code_Postal'].notna().sum()
            conf_cp = int(df['Code_Postal'].apply(is_valid_cp).sum())
            add_eval_record('Hétérogénéité de format', desc_cp, (conf_cp/tot_cp*100) if tot_cp else 0, conf_cp, tot_cp, nom_source, 'Code_Postal')

    # Sauvegarde des évaluations dans le dossier output
    pd.DataFrame(evaluations).to_csv(os.path.join(DATA_DIR_OUTPUT, 'Evaluation.csv'), index=False)
    pd.DataFrame(objets_evalues).to_csv(os.path.join(DATA_DIR_OUTPUT, 'Objet_evalue.csv'), index=False)


def fix_heterogeneite(**kwargs):
    os.makedirs(DATA_DIR_OUTPUT, exist_ok=True)
    
    # Chargement depuis le dossier raw
    datasets = {
        'Population_Paris': pd.read_csv(os.path.join(DATA_DIR_RAW, 'Population_Paris.csv')),
        'Population_Evry': pd.read_csv(os.path.join(DATA_DIR_RAW, 'Population_Evry.csv')),
        'Consommation_Paris': pd.read_csv(os.path.join(DATA_DIR_RAW, 'Consommation_Paris.csv')),
        'Consommation_Evry': pd.read_csv(os.path.join(DATA_DIR_RAW, 'Consommation_Evry.csv')),
        'IRIS': pd.read_csv(os.path.join(DATA_DIR_RAW, 'IRIS.csv')),
        'CSP': pd.read_csv(os.path.join(DATA_DIR_RAW, 'CSP.csv'))
    }
    
    # 1. Correction : Homogénéité des types intra-colonne
    for nom_source, df in datasets.items():
        for col in df.columns:
            serie_non_nulle = df[col].dropna()
            if not serie_non_nulle.empty:
                types_uniques = serie_non_nulle.apply(lambda x: type(x).__name__).nunique()
                if types_uniques > 1:
                    df[col] = df[col].apply(lambda x: str(x) if pd.notna(x) else np.nan)

    # 2. Correction : Conventions Numériques
    def clean_float(val):
        if pd.isna(val): return val
        val_str = re.sub(r'[^\d.]', '', str(val).replace(',', '.'))
        try: return float(val_str)
        except ValueError: return np.nan
            
    for nom_source, df in datasets.items():
        for col in ['NB_KW_Jour', 'Salaire_Min', 'Salaire_Max', 'Salair_Moyen']:
            if col in df.columns:
                df[col] = df[col].apply(clean_float)

    # 3. Correction : Sémantique (Mapping CSP)
    df_pop_p = datasets['Population_Paris']
    if 'CSP' in df_pop_p.columns:
        df_csp = datasets['CSP']
        def map_csp_text_to_id(val):
            if pd.isna(val) or str(val).isnumeric(): return val
            val_clean = str(val).lower().strip()
            for _, row in df_csp.iterrows():
                if val_clean == str(row['Desc']).lower().strip(): return row['ID_CSP']
            for _, row in df_csp.iterrows():
                desc_ref = str(row['Desc']).lower().strip()
                if len(val_clean) > 4 and val_clean in desc_ref:
                    if "profession" in val_clean and val_clean not in desc_ref: continue 
                    return row['ID_CSP']
            return val
        df_pop_p['CSP'] = df_pop_p['CSP'].apply(map_csp_text_to_id)

    # 4. Correction du Code Postal
    def clean_cp(val):
        if pd.isna(val): return val
        digits = re.sub(r'\D', '', str(val).replace('.0', ''))
        if digits:
            return digits[:5].zfill(5) 
        return np.nan

    for df in [datasets['Consommation_Paris'], datasets['Consommation_Evry']]:
        if 'Code_Postal' in df.columns:
            df['Code_Postal'] = df['Code_Postal'].apply(clean_cp)

    # 5. Sauvegarde des données corrigées dans le dossier output
    for nom_source, df in datasets.items():
        df.to_csv(os.path.join(DATA_DIR_OUTPUT, f"{nom_source}_Cleaned.csv"), index=False)

with DAG(
    'data_quality_heterogeneite',
    default_args={'owner': 'airflow'},
    schedule=None,
    catchup=False
) as dag:

    t1_evaluation = PythonOperator(
        task_id='evaluate_heterogeneity_types',
        python_callable=evaluate_heterogeneite
    )

    t2_correction = PythonOperator(
        task_id='fix_heterogeneity_types',
        python_callable=fix_heterogeneite
    )

    t1_evaluation >> t2_correction