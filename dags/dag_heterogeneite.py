import os
import re
import unicodedata
import numpy as np
import pandas as pd
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

DATA_DIR_RAW = '/opt/airflow/data/raw'
DATA_DIR_OUTPUT = '/opt/airflow/data/output'

SOURCES = ['Population_Paris', 'Population_Evry', 'Consommation_Paris',
           'Consommation_Evry', 'IRIS', 'CSP']

# Variantes de noms de colonnes dans les CSV bruts (utilisé seulement pour retrouver la colonne, aucun renommage)
CANON = {'Salair_Moyen': 'Salaire_Moyen', 'ID_IRIS': 'ID_Iris'}
VILLE_PREFIX = {'Paris': '75', 'Evry': '91'}

# Facteurs d'hétérogénéité
F_TYPE = 'Hétérogénéité des types (intra-colonne)'
F_TYPE_INTER = 'Hétérogénéité des types (inter-sources)'
F_SEM = 'Hétérogénéité sémantique'
F_NUM = 'Hétérogénéité numérique'
F_FORMAT = 'Hétérogénéité de format'
F_CASSE = 'Hétérogénéité de casse'
F_ESPACE = "Hétérogénéité de formatage (espaces)"
F_ECHELLE = "Hétérogénéité d'échelle (inter-sources)"
F_CLE = 'Hétérogénéité de représentation des clés'
F_COH = 'Hétérogénéité de valeurs (cohérence)'

# Clé primaire de chaque source (pour identifier le tuple corrigé dans Anomalies_corrections.csv)
PK = {'Population': ['ID_Personne'], 'Consommation': ['ID_Adr'], 'CSP': ['ID_CSP'],
      'IRIS': ['ID_Rue', 'ID_Ville']}
IDS = {}   # source -> Series (index = ligne) de l'ID du tuple, calculé avant toute correction

# Facteur d'échelle optionnel par source pour NB_KW_Jour (unité inconnue : laissé vide par défaut).
# Exemple si Paris est en Wh et Evry en kWh : SCALE_FIX = {'Consommation_Paris': 0.001}
SCALE_FIX = {}

TYPES_VOIE = r"(RUE|BOULEVARD|BD|AVENUE|AV|ALLEE|PLACE|IMPASSE|QUAI|PASSAGE|SQUARE|VILLA|COURS|ROUTE|CHEMIN)"

RE_INT = re.compile(r'^[+-]?\d+$')
RE_DEC = re.compile(r'^[+-]?\d+[.,]\d+$')
RE_FMT = re.compile(r'^[+-]?\d{1,3}([ \u202f\u00a0]\d{3})+([.,]\d+)?$')
RE_DATE = re.compile(r'^(\d{4}-\d{2}-\d{2}|\d{2}/\d{2}/\d{4})$')
RE_NUM_STRICT = r'\d+(\.\d+)?'
RE_ADRESSE = r"[^,\d]+, \d{5}, \d+(?:bis|ter)? .+"


# ------------------------------------------------------------------ utilitaires
def load(suffix=''):
    d = DATA_DIR_RAW if suffix == '' else DATA_DIR_OUTPUT
    # dtype=str : indispensable, sinon pandas homogénéise les colonnes à la lecture
    return {n: pd.read_csv(os.path.join(d, f'{n}{suffix}.csv'), dtype=str,
                           keep_default_na=False, na_values=[''])
            for n in SOURCES}


def getcol(df, canon):
    for c in df.columns:
        if CANON.get(c, c) == canon:
            return c
    return None


def cle_rue(v):
    """Clé de jointure normalisée : MAJUSCULES, sans accents, sans type de voie."""
    if pd.isna(v):
        return np.nan
    s = ''.join(c for c in unicodedata.normalize('NFD', str(v).upper()) if unicodedata.category(c) != 'Mn')
    s = re.sub(r"[^A-Z0-9 ]", " ", s).strip()
    s = re.sub(rf"^{TYPES_VOIE}\s+(DE LA |DE L |DU |DES |DE |D )?", "", s)
    return re.sub(r"\s+", " ", s).strip() or np.nan


def sem_type(v):
    s = str(v).strip()
    if RE_INT.match(s): return 'entier'
    if RE_DEC.match(s): return 'décimal'
    if RE_FMT.match(s): return 'nombre_formaté'
    if RE_DATE.match(s): return 'date'
    has_digit = re.search(r'\d', s) is not None
    has_alpha = re.search(r'[^\W\d_]', s) is not None
    if has_alpha: return 'chaîne'          # texte ou alphanumérique (ex. « 20AG », « Saint-Louis 3 »)
    if has_digit: return 'numérique_atypique'
    return 'chaîne'


def casse(v):
    s = str(v).strip()
    if s.isupper(): return 'MAJUSCULES'
    if s.islower(): return 'minuscules'
    if s[:1].isupper(): return 'Capitalisé'
    return 'mixte'


def to_float(v):
    s = re.sub(r'[^\d.,-]', '', str(v)).replace(',', '.')
    try:
        return float(s)
    except ValueError:
        return np.nan


def strip_accents(s):
    return ''.join(c for c in unicodedata.normalize('NFD', s) if unicodedata.category(c) != 'Mn')


class Recorder:
    """Enregistre TOUJOURS le score (même 100 %) : preuve que la mesure a été faite."""
    def __init__(self):
        self.next_id = 1
        self.dt = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        self.ev, self.ob = [], []

    def add(self, code, facteur, metrique, conf, total, source, attribut):
        taux = round(conf / total * 100, 2) if total > 0 else np.nan
        self.ev.append({'ID': self.next_id, 'Facteur': facteur, 'datetime': self.dt,
                        'métrique': metrique, 'resultat': taux,
                        'total_conformes': int(conf), 'total_lignes': int(total),
                        'code_mesure': code})
        self.ob.append({'ID': self.next_id, 'Source': source,
                        'Attribut': attribut,
                        'ID_Evaluation': self.next_id, 'Réf': False})
        self.next_id += 1


# ------------------------------------------------------------------ évaluation
def evaluate_all(ds):
    r = Recorder()

    # 1. Types intra-colonne (TOUTES les colonnes de TOUTES les sources)
    types = {}
    for nom, df in ds.items():
        for col in df.columns:
            t = df[col].dropna().map(sem_type)
            types[(nom, col)] = t
            dom = t.mode()[0] if len(t) else 'n/a'
            r.add('TYPE_INTRA', F_TYPE,
                  f"Toutes les valeurs de « {col} » ont le même type (type dominant : {dom}).",
                  int((t == dom).sum()) if len(t) else 0, len(t), nom, col)

    # 2. Types inter-sources (Paris vs Evry, colonnes de même nom)
    for fam in ['Population', 'Consommation']:
        a, b = f'{fam}_Paris', f'{fam}_Evry'
        for col in ds[a].columns:
            if col not in ds[b].columns:
                continue
            ta, tb = types[(a, col)], types[(b, col)]
            da = ta.mode()[0] if len(ta) else None
            db = tb.mode()[0] if len(tb) else None
            r.add('TYPE_INTER', F_TYPE_INTER,
                  f"Les valeurs de « {col} » ont le même type que dans l'autre ville.",
                  int((ta == db).sum()) if db else 0, len(ta), a, col)
            r.add('TYPE_INTER', F_TYPE_INTER,
                  f"Les valeurs de « {col} » ont le même type que dans l'autre ville.",
                  int((tb == da).sum()) if da else 0, len(tb), b, col)

    # 3. Sémantique CSP : codes numériques + présence dans le référentiel
    ref_ids = set(ds['CSP']['ID_CSP'].dropna().str.strip())
    for nom in ['Population_Paris', 'Population_Evry']:
        if 'CSP' not in ds[nom].columns:
            continue
        s = ds[nom]['CSP'].dropna().str.strip()
        r.add('SEM_CSP_CODE', F_SEM, "« CSP » contient un code numérique et non du texte libre.",
              int(s.str.fullmatch(r'\d+').sum()), len(s), nom, 'CSP')
        r.add('SEM_CSP_REF', F_SEM, "Le code de « CSP » existe dans le référentiel CSP (ID_CSP).",
              int(s.isin(ref_ids).sum()), len(s), nom, 'CSP')

    # 4. Conventions numériques strictes (point décimal, sans espace ni unité)
    num_targets = [('Consommation_Paris', 'NB_KW_Jour'), ('Consommation_Evry', 'NB_KW_Jour'),
                   ('Consommation_Paris', 'N'), ('Consommation_Evry', 'N'),
                   ('CSP', 'Salaire_Moyen'), ('CSP', 'Salaire_Min'), ('CSP', 'Salaire_Max')]
    for nom, canon in num_targets:
        col = getcol(ds[nom], canon)
        if col is None:
            continue
        s = ds[nom][col].dropna()
        r.add('NUM_CONVENTION', F_NUM,
              f"« {col} » est un nombre propre : point décimal, sans espace ni unité.",
              int(s.str.fullmatch(RE_NUM_STRICT).sum()), len(s), nom, col)

    # 5. Code postal : format + cohérence avec la ville
    for nom in ['Consommation_Paris', 'Consommation_Evry']:
        if 'Code_Postal' not in ds[nom].columns:
            continue
        s = ds[nom]['Code_Postal'].dropna().str.strip()
        r.add('CP_FORMAT', F_FORMAT, "« Code_Postal » contient exactement 5 chiffres.",
              int(s.str.fullmatch(r'\d{5}').sum()), len(s), nom, 'Code_Postal')
        pref = VILLE_PREFIX[nom.split('_')[1]]
        r.add('CP_COHERENCE', F_COH, f"« Code_Postal » commence par {pref}, le préfixe de la ville.",
              int(s.str.startswith(pref).sum()), len(s), nom, 'Code_Postal')

    # 6. Format de l'adresse (Population) : « Ville, CP, N voie »
    for nom in ['Population_Paris', 'Population_Evry']:
        s = ds[nom]['Adresse'].dropna().str.strip()
        r.add('ADRESSE_FORMAT', F_FORMAT,
              "« Adresse » suit le format « Ville, CP, N voie ».",
              int(s.str.fullmatch(RE_ADRESSE).sum()), len(s), nom, 'Adresse')

    # 7. Espaces parasites (TOUTES les colonnes)
    for nom, df in ds.items():
        for col in df.columns:
            s = df[col].dropna()
            propre = s == s.str.replace(r'\s+', ' ', regex=True).str.strip()
            r.add('ESPACES', F_ESPACE, f"« {col} » n'a pas d'espace en début, en fin ou en double.",
                  int(propre.sum()), len(s), nom, col)

    # 8. Casse (colonnes textuelles)
    casse_cols = {'Nom', 'Prénom', 'Nom_Rue', 'Desc', 'ID_Rue', 'ID_Ville', 'ID_Iris'}
    for nom, df in ds.items():
        for col in df.columns:
            canon = CANON.get(col, col)
            texte_dom = len(types[(nom, col)]) and types[(nom, col)].mode()[0] == 'chaîne'
            if canon in casse_cols or (canon == 'CSP' and texte_dom):
                c = df[col].dropna().map(casse)
                dom = c.mode()[0] if len(c) else 'n/a'
                r.add('CASSE', F_CASSE, f"Les valeurs de « {col} » ont la même casse (casse dominante : {dom}).",
                      int((c == dom).sum()) if len(c) else 0, len(c), nom, col)

    # 9. Échelle de NB_KW_Jour entre Paris et Evry (ordre de grandeur)
    a, b = 'Consommation_Paris', 'Consommation_Evry'
    if 'NB_KW_Jour' in ds[a].columns and 'NB_KW_Jour' in ds[b].columns:
        va = ds[a]['NB_KW_Jour'].dropna().map(to_float).dropna()
        vb = ds[b]['NB_KW_Jour'].dropna().map(to_float).dropna()
        d = "« NB_KW_Jour » est à la même échelle que dans l'autre ville (écart inférieur à ×100)."
        if len(va) and len(vb):
            ma, mb = max(va.median(), 1e-12), max(vb.median(), 1e-12)
            ok_a = (np.abs(np.log10(va.clip(lower=1e-12) / mb)) <= 2).sum()
            ok_b = (np.abs(np.log10(vb.clip(lower=1e-12) / ma)) <= 2).sum()
            r.add('ECHELLE_KW', F_ECHELLE, d, ok_a, len(va), a, 'NB_KW_Jour')
            r.add('ECHELLE_KW', F_ECHELLE, d, ok_b, len(vb), b, 'NB_KW_Jour')

    # 10. Représentation des clés : Nom_Rue (Consommation) retrouvé tel quel dans IRIS.ID_Rue
    cr = getcol(ds['IRIS'], 'ID_Rue')
    if cr:
        cles = set(ds['IRIS'][cr].dropna())
        for nom in ['Consommation_Paris', 'Consommation_Evry']:
            s = ds[nom]['Nom_Rue'].dropna()
            r.add('CLE_RUE_IRIS', F_CLE,
                  "« Nom_Rue » se retrouve à l'identique dans IRIS (ID_Rue), condition de jointure.",
                  int(s.isin(cles).sum()), len(s), nom, 'Nom_Rue')
            cles_n = set(ds['IRIS'][cr].map(cle_rue).dropna())
            r.add('CLE_RUE_IRIS_NORM', F_CLE,
                  "« Nom_Rue » se retrouve dans IRIS (ID_Rue) après normalisation (casse, accents, type de voie).",
                  int(s.map(cle_rue).isin(cles_n).sum()), len(s), nom, 'Nom_Rue')

    return pd.DataFrame(r.ev), pd.DataFrame(r.ob)


# ------------------------------------------------------------------ correction
def apply_fix(nom, df, col, fn, regle, log):
    """Applique fn à la colonne et journalise chaque cellule modifiée."""
    old = df[col]
    new = old.map(fn)
    diff = ~((old == new) | (old.isna() & new.isna()))
    for i in df.index[diff]:
        log.append({'Source': nom, 'Attribut': col, 'ID_tuple': IDS[nom][i],
                    'valeur_avant': old[i], 'valeur_apres': new[i], 'regle': regle})
    df[col] = new


def fix_all(ds):
    log = []

    # ID du tuple = valeur(s) de la clé primaire, relevée AVANT les corrections
    for nom, df in ds.items():
        IDS[nom] = df[PK[nom.split('_')[0]]].astype(str).agg(' | '.join, axis=1)

    # 1. Espaces : trim + espaces multiples (valeur vide -> NaN)
    def trim(x):
        if not isinstance(x, str):
            return x
        return re.sub(r'\s+', ' ', x).strip() or np.nan
    for nom, df in ds.items():
        for col in df.columns:
            apply_fix(nom, df, col, trim, 'ESPACES', log)

    # 2. Nombres décimaux : virgule -> point, suppression espaces/unités.
    #    Valeur ambiguë (ex. « 1,5.3 ») -> NaN, jamais devinée.
    def clean_float(v):
        if pd.isna(v):
            return v
        if re.fullmatch(RE_NUM_STRICT, str(v)):
            return v                      # déjà conforme : on ne touche pas
        s = re.sub(r'[^\d.,-]', '', str(v)).replace(',', '.')
        if s.count('.') > 1:
            return np.nan
        try:
            f = float(s)
        except ValueError:
            return np.nan
        return str(int(f)) if f.is_integer() else str(f)
    for nom, df in ds.items():
        for canon in ['NB_KW_Jour', 'Salaire_Moyen', 'Salaire_Min', 'Salaire_Max']:
            col = getcol(df, canon)
            if col:
                apply_fix(nom, df, col, clean_float, 'NUM_CONVENTION', log)

    # 3. Sémantique CSP : texte libre -> ID_CSP. Une seule correspondance, sinon NaN (journalisé).
    ref = {r['ID_CSP']: strip_accents(str(r['Desc']).lower().strip()) for _, r in ds['CSP'].iterrows()}

    def map_csp(v):
        if pd.isna(v) or str(v).strip().isdigit():
            return v
        val = strip_accents(str(v).lower().strip())
        exact = [k for k, d in ref.items() if d == val]
        if len(exact) == 1:
            return exact[0]
        tokens = [t for t in re.split(r'[^a-z]+', val) if len(t) >= 4]
        cand = [k for k, d in ref.items() if tokens and all(t in d for t in tokens)]
        return cand[0] if len(cand) == 1 else np.nan
    for nom in ['Population_Paris', 'Population_Evry']:
        apply_fix(nom, ds[nom], 'CSP', map_csp, 'SEM_CSP', log)

    # 4. Code postal : 5 chiffres, troncature acceptée uniquement si cohérente avec la ville
    for nom in ['Consommation_Paris', 'Consommation_Evry']:
        pref = VILLE_PREFIX[nom.split('_')[1]]

        def clean_cp(v, pref=pref):
            if pd.isna(v):
                return v
            digits = re.sub(r'\D', '', str(v))
            if len(digits) >= 5 and digits[:5].startswith(pref):
                return digits[:5]
            return np.nan
        apply_fix(nom, ds[nom], 'Code_Postal', clean_cp, 'CP_FORMAT', log)

    # 5. Casse : ID_Rue en MAJUSCULES (comme Nom_Rue), ID_Iris en « Capitalisé »
    apply_fix('IRIS', ds['IRIS'], 'ID_Rue', lambda v: v.upper() if isinstance(v, str) else v, 'CASSE', log)
    apply_fix('IRIS', ds['IRIS'], getcol(ds['IRIS'], 'ID_Iris'),
              lambda v: v.title() if isinstance(v, str) and v.isupper() else v, 'CASSE', log)

    # 6. Clé de jointure normalisée Cle_Rue (Consommation et IRIS) : MAJUSCULES, sans accents, sans type de voie
    for nom in ['Consommation_Paris', 'Consommation_Evry']:
        ds[nom]['Cle_Rue'] = ds[nom]['Nom_Rue'].map(cle_rue)
    ds['IRIS']['Cle_Rue'] = ds['IRIS']['ID_Rue'].map(cle_rue)

    # 7. Adresse : séparateur virgule + espace, puis CP manquant retrouvé via la rue dans Consommation
    #    (uniquement si la rue a UN SEUL code postal connu, sinon on ne devine rien)
    for nom in ['Population_Paris', 'Population_Evry']:
        ville = nom.split('_')[1]
        conso = ds[f'Consommation_{ville}'].dropna(subset=['Cle_Rue', 'Code_Postal'])
        cp_par_rue = conso.groupby('Cle_Rue')['Code_Postal'].agg(lambda x: set(x))

        def fix_adresse(v, cp_par_rue=cp_par_rue):
            if not isinstance(v, str):
                return v
            v = re.sub(r',\s*', ', ', v)
            m = re.fullmatch(r"([^,\d]+), (\d+(?:bis|ter)?) (.+)", v)     # adresse sans CP
            if m:
                cps = cp_par_rue.get(cle_rue(m.group(3)), set())
                if len(cps) == 1:
                    return f"{m.group(1)}, {next(iter(cps))}, {m.group(2)} {m.group(3)}"
            return v
        apply_fix(nom, ds[nom], 'Adresse', fix_adresse, 'ADRESSE_FORMAT', log)

    # 8. Clés d'identification : format commun « VIL-valeur » (évite types différents et collisions entre sources)
    for nom in ['Population_Paris', 'Population_Evry']:
        pre = nom.split('_')[1][:3].upper()
        ds[nom]['ID_Personne_Global'] = ds[nom]['ID_Personne'].map(lambda v: f"{pre}-{v}" if pd.notna(v) else v)
    for nom in ['Consommation_Paris', 'Consommation_Evry']:
        pre = nom.split('_')[1][:3].upper()
        ds[nom]['ID_Adr_Global'] = ds[nom]['ID_Adr'].map(lambda v: f"{pre}-{v}" if pd.notna(v) else v)

    # 9. Échelle de NB_KW_Jour (seulement si un facteur est configuré dans SCALE_FIX)
    for nom, facteur in SCALE_FIX.items():
        apply_fix(nom, ds[nom], 'NB_KW_Jour',
                  lambda v, f=facteur: v if pd.isna(v) else str(round(float(v) * f, 6)), 'ECHELLE_KW', log)

    return ds, pd.DataFrame(log, columns=['Source', 'Attribut', 'ID_tuple', 'valeur_avant',
                                          'valeur_apres', 'regle'])


# ------------------------------------------------------------------ tâches Airflow
def evaluate_heterogeneite(**kwargs):
    os.makedirs(DATA_DIR_OUTPUT, exist_ok=True)
    ev, ob = evaluate_all(load())
    ev.to_csv(os.path.join(DATA_DIR_OUTPUT, 'Evaluation.csv'), index=False)
    ob.to_csv(os.path.join(DATA_DIR_OUTPUT, 'Objet_evalue.csv'), index=False)


def fix_heterogeneite(**kwargs):
    os.makedirs(DATA_DIR_OUTPUT, exist_ok=True)
    ds, log = fix_all(load())
    for nom, df in ds.items():
        df.to_csv(os.path.join(DATA_DIR_OUTPUT, f'{nom}_Cleaned.csv'), index=False)
    log.to_csv(os.path.join(DATA_DIR_OUTPUT, 'Anomalies_corrections.csv'), index=False)


with DAG(
    'data_quality_heterogeneite',
    default_args={'owner': 'airflow'},
    schedule=None,
    catchup=False
) as dag:

    t1_evaluation = PythonOperator(task_id='evaluate_heterogeneity_types', python_callable=evaluate_heterogeneite)
    t2_correction = PythonOperator(task_id='fix_heterogeneity_types', python_callable=fix_heterogeneite)

    t1_evaluation >> t2_correction