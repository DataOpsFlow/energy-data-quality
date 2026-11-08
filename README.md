# Projet Data – Qualité des données de consommation énergétique

Le projet audite et améliore la qualité des sources S1 à S4 (`INPUT/Donnees.ods`), puis calcule les objets cibles avec **Apache Airflow**. L'audit porte sur la complétude, la conformité, les doublons et la cohérence.

| Dossier | Contenu |
|---|---|
| [`INPUT/`](INPUT/) | données sources (`Donnees.ods`), sujet (`Sujet.pdf`), analyse personnelle (`ANALYSE_PERSO/`) |
| [`COURS/`](COURS/) | support de cours |
| [`pipeline_airflow/`](pipeline_airflow/) | projet Airflow : DAG, code Python, tests, `docker-compose.yaml` ([README technique](pipeline_airflow/README.md)) |
| [`OUPUT/`](OUPUT/) | livrables générés : `RAPPORT.md`, `ANALYSE.ods`, `CIBLES.ods`, CSV, `metriques.json` |

---

## 1. Prérequis

- **Docker Desktop**, démarré : l'icône de la baleine doit être stable dans la barre des tâches.
- Environ 2 Go d'espace disque pour l'image `apache/airflow:2.10.5-python3.12`, téléchargée automatiquement au premier lancement.
- Le port **8080** doit être libre.

Pour vérifier :

```powershell
docker info --format '{{.ServerVersion}}'
```

---

## 2. Démarrer Airflow

Depuis le dossier `pipeline_airflow` :

```powershell
cd pipeline_airflow
docker compose up -d
```

Au premier lancement, Docker télécharge l'image, ce qui prend quelques minutes. Ensuite, Airflow est prêt en **30 à 60 secondes**. Pour suivre le démarrage :

```powershell
docker compose logs -f airflow     # Ctrl+C pour quitter le suivi
```

Airflow est prêt lorsque `http://localhost:8080/health` répond avec `"status": "healthy"`.

> Airflow tourne en mode **standalone** : un seul conteneur regroupe le scheduler, le serveur web et la base SQLite. Ce mode suffit pour la démonstration, mais il n'est pas prévu pour la production.

---

## 3. Se connecter à l'interface

1. Ouvrir **http://localhost:8080**.
2. Utilisateur : **`admin`**.
3. Mot de passe : il est généré au premier démarrage. Pour l'afficher :

```powershell
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

> Sous **Git Bash**, préfixer la commande avec `MSYS_NO_PATHCONV=1`. Sinon, le chemin `/opt/...` est réécrit en chemin Windows.

---

## 4. Lancer le pipeline

Il y a deux DAG indépendants, un par facteur qualité : **`dq_completude`** et **`dq_conformite`**. Ils lisent chacun les 6 feuilles de `Donnees.ods` et se lancent dans n'importe quel ordre.

### Depuis l'interface

1. Dans la liste **DAGs**, ouvrir **`dq_completude`** ou **`dq_conformite`**. Ils sont actifs par défaut.
2. Cliquer sur **▶ Trigger DAG** en haut à droite.
3. Suivre l'exécution dans la vue **Grid** : chaque carré est une tâche (vert = succès, rouge = échec).

### En ligne de commande

```powershell
docker compose exec airflow airflow dags trigger dq_completude
docker compose exec airflow airflow dags trigger dq_conformite
docker compose exec airflow airflow dags list-runs -d dq_completude   # état des exécutions
```

### Exécution de test, sans scheduler

Cette commande lance un DAG une fois et affiche les logs dans le terminal. Elle fonctionne même si Airflow n'est pas démarré.

```powershell
docker compose run --rm airflow bash -c "airflow db migrate && airflow dags test dq_completude"
```

### Chaîne complète, sans Airflow

Les DAG calculent les tables cibles pour les mesurer, mais `ANALYSE.ods`, `CIBLES.ods`, les CSV, `metriques.json` et `RAPPORT.md` ne sont pas produits par un DAG. Pour les régénérer :

```powershell
cd pipeline_airflow
pip install -r requirements.txt
python run_local.py
```

---

## 5. Les DAG

### `dq_completude` (10 tâches)

```
extraire ─► mesurer_completude_brut ─► nettoyer_sources ─┬─► mesurer_completude_propre ─► controler_seuil_completude ──────────────┬─► exporter_completude
                                                        └─► rattacher_sources ─► dedoublonner ─► calculer_cibles ─► mesurer_completude_cibles ─┘
```

### `dq_conformite` (10 tâches)

```
extraire ─► mesurer_conformite_brut ─► nettoyer_sources ─┬─► mesurer_conformite_propre ─► controler_seuil_conformite ──────────────┬─► exporter_conformite
                                                        └─► rattacher_sources ─► dedoublonner ─► calculer_cibles ─► mesurer_conformite_cibles ─┘
```

| Tâche | Rôle |
|---|---|
| `extraire` | lit les 6 feuilles de `Donnees.ods` et contrôle le schéma |
| `mesurer_*_brut` / `mesurer_*_propre` | mesurent le facteur qualité avant et après nettoyage |
| `nettoyer_sources` | corrige les 6 tables, avec un journal de chaque modification |
| `controler_seuil_*` | signale dans les logs tout indicateur sous la valeur attendue (complétude ≥ 95 %, conformité ≥ 98 %), sans faire échouer le DAG |
| `rattacher_sources` | relie consommations ↔ IRIS et personnes ↔ adresses, pour la complétude inter-sources |
| `dedoublonner`, `calculer_cibles` | retire les doublons inter-sources et calcule les 3 tables cibles |
| `mesurer_*_cibles` | mesure le facteur qualité sur les tables cibles, dont leur compatibilité avec le DDL |
| `exporter_*` | ajoute les mesures à l'historique de `COMPLETUDE.ods` ou `CONFORMITE.ods` |

### Définitions appliquées

Les DAG suivent [`Définitions Complétude et Conformité.rtf`](D%C3%A9finitions%20Compl%C3%A9tude%20et%20Conformit%C3%A9.rtf). Chaque classeur les reprend dans sa feuille `Definitions`.

| Notion | Mesure |
|---|---|
| Complétude d'un attribut | nombre de valeurs non nulles |
| Complétude d'un enregistrement | nombre d'attributs possédant une valeur non nulle |
| Complétude d'une relation | valeurs non nulles / total des valeurs ; un attribut absent compte comme entièrement nul |
| Monde réel | approché seulement par les taux inter-sources, en monde fermé |
| Anomalie confirmée | 27 règles de format, type, domaine, codification et schéma : seules comptées dans le taux de conformité |
| À valider | 3 règles, comme la correspondance avec le référentiel CSP : décision du groupe attendue |
| Convention du groupe | 14 règles : espaces, casse, séparateurs et libellés |
| Différence de représentation | 15 règles, comme la CSP en texte ou les identifiants propres à une source : mesurées, mais pas des erreurs |
| Hors définition | 15 règles d'unicité, de plausibilité et de cohérence intra-ligne |

Les règles de qualification viennent de `prd.md`. La feuille `Suivi_Problemes` de `ANALYSE.ods` reprend chaque problème du PRD, avec son traitement et son résultat.

---

## 6. Consulter les résultats

### Livrables

Chaque DAG ajoute ses mesures à son classeur dans **`OUPUT/`**. `python run_local.py` réécrit les autres fichiers :

| Fichier | Contenu |
|---|---|
| `COMPLETUDE.ods` | DAG `dq_completude` : historique des mesures de complétude, dans les feuilles `Evaluation` et `Objet_evalue` uniquement |
| `CONFORMITE.ods` | DAG `dq_conformite` : historique des mesures de conformité, dans les feuilles `Evaluation` et `Objet_evalue` uniquement |
| `RAPPORT.md` | rapport d'audit. Les tableaux chiffrés sont régénérés, le texte d'analyse est conservé. |
| `ANALYSE.ods` | 33 feuilles : suivi du PRD, définitions, synthèse, règles, anomalies ligne à ligne, journal des corrections, doublons, cohérence, audit des cibles… |
| `CIBLES.ods` | les 3 tables cibles au schéma du sujet (kWh/an), avec dictionnaire et contrôle qualité |
| `*.csv`, `metriques.json` | cibles en CSV (séparateur `;`) et indicateurs pour le suivi dans le temps |

> Fermer les classeurs `.ods` dans LibreOffice avant de lancer un DAG. Sinon, l'écriture peut échouer.

### Métadonnées d'évaluation

`COMPLETUDE.ods` et `CONFORMITE.ods` contiennent uniquement les résultats des évaluations, dans deux feuilles au format de `structure métadonnées.jpeg`, reliées par `ID_Evaluation` :

| Feuille | Colonnes |
|---|---|
| `Evaluation` | `ID`, `facteur`, `datetime`, `metrique`, `resultat`, `total_conformes`, `total_lignes` |
| `Objet_evalue` | `ID`, `Source`, `Attribut`, `ID_Evaluation`, `Réf` |

Les métriques sont celles de `Définitions Complétude et Conformité.rtf` :

| Métrique | Formule, soit `resultat` | `total_lignes` |
|---|---|---|
| `Taux_completude` | valeurs renseignées / valeurs attendues x 100 | valeurs attendues |
| `Taux_validite` | valeurs conformes / valeurs non nulles contrôlées x 100 | valeurs non nulles contrôlées |

- **`total_lignes` :** c'est le dénominateur de la métrique, recalculé pour chaque évaluation.
- **`datetime` :** moment où la mesure a été prise, au format `jj/mm/aaaa hh:mm:ss.mmm`.
- **Avant et après nettoyage :** ce sont deux lignes de même métrique, distinguées par `datetime`. La première mesure est prise sur les sources brutes, la seconde sur les sources nettoyées.
- **Historique :** les deux classeurs ne contiennent que ces deux feuilles. Chaque exécution d'un DAG y ajoute ses mesures, sans effacer les précédentes. Supprimer le classeur efface cet historique.
- **Niveau de la mesure :** il figure entre parenthèses dans `metrique`, par exemple `Taux_completude (attribut)`.
- **Conformité :** une évaluation par objet et par règle, sans taux agrégé, pour ne pas mélanger les codes postaux et les catégories CSP. Seules les anomalies confirmées, les règles à valider et les conventions du groupe y figurent.
- **Tables cibles :** elles ont une seule mesure par exécution, car elles n'existent qu'après nettoyage.
- **Attributs mesurés :** au niveau attribut, `Taux_completude` porte sur Adresse, CSP, Nom_Rue, Code_Postal, NB_KW_Jour, ID_CSP et Salaire_Moyen. Les autres attributs restent dans `Compl_Attributs`.
- **`Réf = True` :** désigne la table de référence de l'évaluation. Une évaluation sans référence n'a qu'un objet, avec `Réf = False`.
- **`Attribut = *` :** l'évaluation porte sur toute la table.
- **Inter-sources :** ces mesures n'existent qu'après nettoyage, car le rattachement utilise les sources nettoyées.

### Logs d'une tâche

Dans l'interface, vue **Grid**, cliquer sur une tâche puis sur l'onglet **Logs**. On y trouve notamment :
- les mesures qualité (`mesurer_*_brut`, `mesurer_*_propre`) ;
- les alertes de seuil (`controler_seuil_completude`, `controler_seuil_conformite`).

### Fichiers intermédiaires

Les fichiers intermédiaires de chaque exécution sont dans `pipeline_airflow/data/staging/<dag_id>/<run_id>/`. Ils peuvent être supprimés sans risque.

---

## 7. Modifier les hypothèses

Les hypothèses de traitement sont regroupées dans la classe `Parametres` de [`pipeline_airflow/include/dq_energie/config.py`](pipeline_airflow/include/dq_energie/config.py) :

| Paramètre | Défaut | Effet |
|---|---|---|
| `facteur_unite_paris` | `0.001` | NB_KW_Jour de Paris en Wh/jour, converti en kWh/jour |
| `exclure_aberrants` | `True` | exclut des moyennes les valeurs hors de 1 à 60 kWh/jour |
| `apparier_bis` | `False` | rattache « 2bis » au n°2 lorsque l'adresse bis n'existe pas |
| `imputer_salaire` | `True` | estime le Salaire_Moyen manquant des ouvriers |
| `eliminer_doublons` | `True` | ne compte qu'une fois les personnes présentes à Paris et à Evry |

Les seuils (`SEUIL_COMPLETUDE`, `SEUIL_CONFORMITE`) et les plages de plausibilité sont définis dans le même fichier. Le dossier `include/` est monté dans le conteneur : il suffit d'enregistrer le fichier puis de relancer le DAG, sans redémarrer Airflow.

---

## 8. Arrêter Airflow

```powershell
docker compose stop      # arrête le conteneur et conserve l'historique des exécutions
docker compose down      # supprime le conteneur (historique et mot de passe régénérés au prochain démarrage)
```

---

## 9. Sans Airflow (développement)

Le même pipeline peut s'exécuter localement, dans l'ordre du DAG. Il faut Python 3.10 ou plus récent.

```powershell
cd pipeline_airflow
pip install -r requirements.txt
python run_local.py        # produit les mêmes livrables dans OUPUT/
python -m pytest tests     # tests unitaires
```

---

## 10. Dépannage

| Symptôme | Solution |
|---|---|
| `failed to connect to the docker API` | Docker Desktop n'est pas démarré : le lancer et attendre que la baleine soit stable |
| `port is already allocated` (8080) | libérer le port, ou changer `"8080:8080"` en `"8081:8080"` dans `docker-compose.yaml` |
| Le DAG n'apparaît pas | attendre 30 secondes, puis exécuter `docker compose exec airflow airflow dags list-import-errors` |
| Tâche en échec (rouge) | ouvrir l'onglet **Logs** de la tâche. Le plus souvent, un fichier `.ods` est ouvert dans LibreOffice. |
| Mot de passe introuvable | il n'existe qu'après le premier démarrage complet : vérifier avec `docker compose logs airflow` |
| Démarrage lent à chaque `up` | normal : `odfpy` est installé au lancement du conteneur (variable `_PIP_ADDITIONAL_REQUIREMENTS`) |
