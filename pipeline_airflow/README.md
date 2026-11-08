# Pipeline Airflow – qualité des données de consommation énergétique

Deux DAG indépendants, un par facteur qualité, lisent les sources S1-S4 (`../INPUT/Donnees.ods`) et écrivent dans `../OUPUT/` :

| DAG | Rôle | Livrable |
|---|---|---|
| `dq_completude` | Audit de la complétude, avant et après nettoyage, et des cibles | `COMPLETUDE.ods` |
| `dq_conformite` | Audit de la conformité, avant et après nettoyage, et des cibles | `CONFORMITE.ods` |

Chaque DAG lit les 6 feuilles, refait sa propre extraction et a son propre staging : ils se lancent seuls, dans n'importe quel ordre.

Chaque DAG calcule les tables cibles pour les mesurer. Les autres livrables (`ANALYSE.ods`, `CIBLES.ods`, CSV, `metriques.json`, `RAPPORT.md`) sont produits hors Airflow par `python run_local.py`.

## Structure

```
pipeline_airflow/
├── dags/
│   ├── dq_completude.py             # DAG complétude (TaskFlow API)
│   └── dq_conformite.py             # DAG conformité (TaskFlow API)
├── include/dq_energie/
│   ├── config.py          # chemins, seuils (valeurs attendues), référentiels, hypothèses (Parametres)
│   ├── normalisation.py   # nettoyage texte, analyse d'adresses
│   ├── regles.py          # catalogue des 74 règles et leur qualification (prd.md)
│   ├── evaluation.py      # complétude (schéma, attribut, enregistrement, relation) et conformité par dimension
│   ├── metadonnees.py     # métamodèle : feuilles Evaluation et Objet_evalue, avec historique
│   ├── suivi.py           # suivi des problèmes de prd.md, valeurs manquantes, codes postaux
│   ├── nettoyage.py       # corrections tracées dans un journal
│   ├── integration.py     # rattachements inter-sources, complétude référentielle, calcul des cibles
│   ├── doublons.py        # détection et élimination des doublons intra / inter-sources
│   ├── coherence.py       # 6 contrôles de cohérence inter-sources
│   ├── audit_cibles.py    # 33 contrôles sur les cibles (schéma, DDL, complétude, unité, plausibilité, représentativité)
│   ├── pipeline.py        # une fonction par tâche du DAG (échanges via fichiers de staging)
│   ├── rapport.py         # export ANALYSE.ods, CIBLES.ods, COMPLETUDE.ods et CONFORMITE.ods
│   └── rapport_md.py      # régénération des blocs <!-- AUTO:… --> de RAPPORT.md
├── tests/test_qualite.py
├── run_local.py           # chaîne complète sans Airflow (cibles, ANALYSE.ods, RAPPORT.md…)
└── docker-compose.yaml    # Airflow 2.10 standalone
```

## Graphe de `dq_completude` (10 tâches)

```
extraire ─► mesurer_completude_brut ─► nettoyer_sources ─┬─► mesurer_completude_propre ─► controler_seuil_completude ──────────────┬─► exporter_completude
                                                        └─► rattacher_sources ─► dedoublonner ─► calculer_cibles ─► mesurer_completude_cibles ─┘
```

## Graphe de `dq_conformite` (10 tâches)

```
extraire ─► mesurer_conformite_brut ─► nettoyer_sources ─┬─► mesurer_conformite_propre ─► controler_seuil_conformite ──────────────┬─► exporter_conformite
                                                        └─► rattacher_sources ─► dedoublonner ─► calculer_cibles ─► mesurer_conformite_cibles ─┘
```

## Lancer avec Airflow (Docker)

```bash
cd pipeline_airflow
docker compose up -d
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt   # mot de passe de "admin"
# http://localhost:8080 → choisir un DAG → Trigger
```

Exécution ponctuelle sans l'interface :

```bash
docker compose run --rm airflow bash -c "airflow db migrate && airflow dags test dq_completude"
```

## Lancer sans Airflow

```bash
pip install -r requirements.txt
python run_local.py
python -m pytest tests
```

## Livrables produits (`../OUPUT/`)

| Fichier | Contenu |
|---|---|
| `ANALYSE.ods` | 33 feuilles : suivi du PRD, définitions, synthèse avant/après, règles, complétude, conformité, anomalies ligne à ligne, journal des corrections, doublons, cohérence, audit des cibles, cibles détaillées, sensibilité, données nettoyées |
| `COMPLETUDE.ods` | DAG `dq_completude` : historique des mesures, feuilles `Evaluation` et `Objet_evalue` uniquement |
| `CONFORMITE.ods` | DAG `dq_conformite` : historique des mesures, feuilles `Evaluation` et `Objet_evalue` uniquement |
| `CIBLES.ods` | les 3 objets cibles au schéma exact du sujet (en kWh/an), leur détail, le dictionnaire des données et le contrôle qualité |
| `Consommation_IRIS_Paris.csv`, `Consommation_IRIS_Evry.csv`, `Consommation_CSP.csv` | objets cibles (schéma exact) |
| `metriques.json` | indicateurs des sources, de cohérence et des cibles (suivi dans le temps) |
| `RAPPORT.md` | blocs `<!-- AUTO:… -->` mis à jour par `run_local.py` ; le texte reste rédigé à la main |

Les hypothèses de traitement (`Parametres` dans `config.py`) sont modifiables. L'analyse de sensibilité recalcule
les cibles avec chacune d'elles (scénarios S0 à S5).
