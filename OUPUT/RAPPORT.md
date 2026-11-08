# Rapport d'audit et d'amélioration de la qualité des données – Consommation énergétique

**Projet M2 DataScale – Évaluation et amélioration de la qualité des données**
**Focus : complétude et conformité**, complétées par les doublons, la cohérence et l'audit des cibles · ETL : Apache Airflow 2.10 · Date : 01/11/2026

> Les chiffres de ce rapport sont produits par le code de [`../pipeline_airflow/`](../pipeline_airflow/) : les DAG `dq_completude` et `dq_conformite`, et `run_local.py` pour la chaîne complète.
> Les définitions appliquées sont celles de [`Définitions Complétude et Conformité.rtf`](../D%C3%A9finitions%20Compl%C3%A9tude%20et%20Conformit%C3%A9.rtf).
> Le détail, jusqu'à la ligne source, se trouve dans [`ANALYSE.ods`](ANALYSE.ods). Chaque section renvoie à la feuille correspondante.
> Les unités et les consommations usuelles des logements proviennent de l'analyse personnelle [`../INPUT/ANALYSE_PERSO/analyse.md`](../INPUT/ANALYSE_PERSO/analyse.md).
> Les objets cibles livrables (schéma exact du sujet, dictionnaire, contrôle qualité) sont dans [`CIBLES.ods`](CIBLES.ods).
> Les blocs chiffrés encadrés par `<!-- AUTO:… -->` sont régénérés par `python run_local.py`. Le texte d'analyse est rédigé à la main.

<!-- AUTO:execution -->
*Blocs chiffrés régénérés automatiquement le 08/11/2026 à 14:43 (exécution `local`).*
<!-- /AUTO:execution -->

---

## 1. Synthèse

<!-- AUTO:synthese -->
| Table | Tuples | Complétude relation (avant → après) | Conformité des valeurs (avant → après) | Correction syntaxique (avant → après) | Cohérence syntaxique (avant → après) | Violations (avant → après) |
|---|---|---|---|---|---|---|
| Consommation_Paris | 13 | 100,0 % → 100,0 % | 98,1 % → 100,0 % | 97,4 % → 100,0 % | 100,0 % → 100,0 % | 2 → 0 |
| Consommation_Evry | 12 | 91,7 % → 91,7 % | 93,0 % → 100,0 % | 90,3 % → 100,0 % | 100,0 % → 100,0 % | 6 → 0 |
| Population_Paris | 12 | 100,0 % → 100,0 % | 100,0 % → 100,0 % | 100,0 % → 100,0 % | 100,0 % → 100,0 % | 0 → 0 |
| Population_Evry | 12 | 93,3 % → 93,3 % | 100,0 % → 100,0 % | 100,0 % → 100,0 % | 100,0 % → 100,0 % | 0 → 0 |
| CSP | 6 | 96,7 % → 100,0 % | 100,0 % → 100,0 % | 100,0 % → 100,0 % | 80,0 % → 100,0 % | 1 → 0 |
| IRIS | 13 | 100,0 % → 100,0 % | 100,0 % → 100,0 % | 100,0 % → 100,0 % | 100,0 % → 100,0 % | 0 → 0 |

*Total : 9 violations de conformité avant amélioration, 0 après. Contrôles complémentaires, hors conformité : 180 avant, 113 après.*
<!-- /AUTO:synthese -->

*Valeurs attendues (GQM) : complétude ≥ 95 %, conformité ≥ 98 %. La conformité des valeurs est la part des valeurs renseignées qui respectent toutes les règles d'anomalies confirmées portant sur leur attribut. Les conventions du groupe, les points à valider, les différences de représentation et les contrôles hors définition en sont exclus. Feuilles `Synthese`, `Conf_Dimensions` et `Conf_Attributs`.*

**Constats principaux**

1. **Les anomalies confirmées sont peu nombreuses et bien identifiées.** On compte **10 valeurs manquantes sur 314 cellules** et **4 codes postaux mal formés**, plus le nom de colonne `Salair_Moyen`. Les 27 règles d'anomalies confirmées relèvent 9 violations, car chaque code postal fautif échoue à la fois sur le format et sur le domaine. Le taux de conformité passe de 96,4 % à 100 %.
2. **Une valeur présente n'est pas forcément exploitable.** Population_Paris est complète à 100 %, mais 2 CSP sur 12 (« Etudiant », « Retraitée ») n'existent pas dans le référentiel S3. Elles sont conservées telles quelles et exclues de `Consommation_CSP`, en attendant la décision du groupe.
3. **La complétude inter-sources pèse plus que la complétude intra-table.** Seules **14 personnes sur 24 (58 %)** ont à la fois une adresse appariée, une consommation exploitable et une CSP connue. Après dédoublonnage, il en reste **11**. Seules **6 adresses d'Evry sur 12 (50 %)** portent une consommation exploitable.
4. **Une hétérogénéité d'échelle masque une non-conformité de domaine.** L'attribut `NB_KW_Jour` est mal nommé : « kW » est une puissance, alors que la valeur est une énergie journalière, en **kWh/jour**. Les consommations de Paris (5 000 à 22 000) sont environ 1 000 fois plus élevées que celles d'Evry et que les consommations usuelles d'un logement (6 à 40 kWh/jour). Ce sont donc des **Wh/jour** (§ 5.1 et § 6). Sans correction, les moyennes parisiennes seraient fausses d'un facteur 1 000.
5. Après amélioration, **toutes les anomalies confirmées sont corrigées**. Il reste 9 valeurs manquantes non récupérables (5 consommations et 4 adresses), signalées et jamais remplacées par zéro, et 2 CSP à valider. Les différences de représentation entre sources (§ 4.7) ne sont pas comptées comme des erreurs. Hors de la définition de la conformité, il reste aussi une valeur aberrante, marquée et exclue des calculs, et 3 consommations faibles (4 à 5,2 kWh/jour), sous les profils usuels mais plausibles, donc signalées et conservées.
6. **6 personnes sont en double entre S1 et S2** (mêmes nom, prénom et CSP). Les conserver revient à les compter deux fois dans `Consommation_CSP`, ce qui modifie la moyenne de 3 CSP sur 6 (§ 7).
7. **Les cibles sont cohérentes et plausibles, mais peu représentatives.** Une fois intégrées, les valeurs des sources concordent à 100 % sur les 6 contrôles de cohérence (§ 8). Ces contrôles portent sur le contenu, et non sur la représentation mesurée par la cohérence syntaxique. Toutes les moyennes calculées sont en kWh/an et dans les bornes de plausibilité. Les moyennes par IRIS restent aussi dans la plage usuelle d'un logement, de 2 200 à 15 000 kWh/an. En revanche, 2 IRIS n'ont aucune valeur, et la moitié des moyennes repose sur une seule observation (§ 9).

---

## 2. Démarche

### 2.1 Contexte et schéma

| Source | Relation | Rôle |
|---|---|---|
| S1 Paris | Population(ID_Personne, Nom, Prénom, Adresse, CSP), Consommation(ID_Adr, N, Nom_Rue, Code_Postal, NB_KW_Jour) | faits |
| S2 Evry | idem | faits |
| S3 | CSP(ID_CSP, Desc, Salaire_Moyen, Salaire_Min, Salaire_Max) | référentiel |
| S4 | IRIS(ID_Rue, ID_Ville, ID_IRIS) | référentiel |

Cibles : `Consommation_IRIS_Paris(ID_IRIS, Conso_moyenne_annuelle)`, `Consommation_IRIS_Evry(…)`, `Consommation_CSP(ID_CSP, Conso_moyenne_annuelle, Salaire_Moyen)`.

### 2.2 Modèle GQM

| But | Question | Facteur | Métrique | Valeur attendue |
|---|---|---|---|---|
| Disposer de cibles fiables | Les sources renseignent-elles les attributs nécessaires ? | Complétude | complétude d'attribut, d'enregistrement et de relation (cours, p. 14-15) | ≥ 95 % |
| | Chaque objet du réel est-il représenté dans les sources liées ? | Complétude référentielle (monde fermé) | taux de rattachement inter-sources | ≥ 95 % |
| | Les valeurs correspondent-elles à leur domaine de définition ? | Conformité : correction syntaxique | part des valeurs conformes, par règle et par attribut (cours, p. 16) | ≥ 98 % |
| | Les noms d'attributs respectent-ils le schéma attendu ? | Conformité : cohérence syntaxique | part des attributs conformes, par règle (cours, p. 13) | ≥ 98 % |

### 2.3 Granularités mesurées

- **Schéma** : présence et nom des attributs du sujet (feuille `Schema`).
- **Attribut** : nombre de valeurs non nulles sur nombre de lignes. Sont comptés comme nuls `NaN`, `""` et `NULL`/`N/A`/`-` (`Compl_Attributs`).
- **Enregistrement (densité)** : nombre d'attributs renseignés sur nombre d'attributs. Exemple du cours : (Dubois, nul, nul) donne 1/3 (`Compl_Enregistrements`).
- **Relation** : nombre de valeurs renseignées sur nombre de valeurs attendues, et part des tuples complets. Un attribut absent compte comme entièrement nul (`Compl_Relations`).
- **Inter-sources** : hypothèse du monde fermé. Toute adresse ou personne d'une source doit trouver sa correspondance dans la source liée (`Compl_Inter_Sources`). Cette mesure approche seulement la part du monde réel représentée : aucune source externe ne donne le réel.
- **Conformité** : 74 règles évaluées uniquement sur les valeurs renseignées. Une valeur absente relève de la complétude et n'est pas comptée deux fois. Chaque règle est qualifiée pour distinguer les erreurs réelles des différences de représentation (`Regles`, `Conf_Dimensions`) :
  - **Anomalie confirmée** (27 règles) : format, type, domaine, codification et schéma. Seule cette qualification compte dans le taux de conformité (`Conf_Regles`).
  - **À valider** (3 règles) et **convention du groupe** (14 règles : espaces, casse, séparateurs, libellés) : mesurées règle par règle, hors du taux (`Conf_Regles`).
  - **Différence de représentation** (15 règles) et **hors définition** (15 règles d'unicité, de plausibilité et de cohérence intra-ligne) : mesurées à part, sans être comptées comme des erreurs (`Controles_Complementaires`).

---

## 3. Audit de complétude (sources brutes)

### 3.1 Schéma

| Table | Écart |
|---|---|
| CSP | attribut **`Salair_Moyen`** au lieu de `Salaire_Moyen` : le schéma n'est pas conforme et toute jointure sur le nom de l'attribut échoue |
| Autres | conformes au sujet |

### 3.2 Attributs et enregistrements

| Table.Attribut | Manquants | Taux | Lignes concernées (`Compl_Enregistrements`) |
|---|---:|---:|---|
| Consommation_Evry.NB_KW_Jour | 5/12 | **58,3 %** | 232945 (5 pl. G. Washington), 231229 (312 allée P. Neruda), 236472 (4 sq. Gutenberg), 236002 (2 rue Voltaire), 236005 (8 rue Voltaire) |
| Population_Evry.Adresse | 4/12 | **66,7 %** | MouSéb, LemMar, MarCla, NoëChl |
| CSP.Salaire_Moyen | 1/6 | **83,3 %** | ID_CSP 6 – Ouvriers |
| Tous les autres attributs | 0 | 100 % | – |

- **Densité des enregistrements** : les 10 enregistrements incomplets ont une densité de 0,8 (1 attribut manquant sur 5). Aucun tuple n'est vide, et les identifiants sont toujours renseignés.
- **Complétude des relations** : Consommation_Evry 91,7 % (58,3 % de tuples complets), Population_Evry 93,3 % (66,7 %), CSP 96,7 % (83,3 %). Les trois autres tables sont complètes à 100 %.
- **Nature des manques** : les manques d'Evry portent sur les **attributs de mesure et de jointure**, c'est-à-dire précisément ceux dont dépendent les cibles. L'impact réel est donc bien supérieur à ce que suggèrent les taux par relation (> 90 %).

### 3.3 Complétude inter-sources (monde fermé)

| Contrôle | Paris | Evry |
|---|---|---|
| Adresses de consommation rattachées à un IRIS | 13/13 (100 %) | **8/12 (66,7 %)** : rues *Voltaire* et *Pierre et Marie Curie* absentes de S4 |
| Rues de consommation présentes dans S4 | 5/5 | 7/9 |
| IRIS disposant d'au moins une consommation exploitable | 5/6 : **Croulebarbe 7** sans adresse | 4/5 : **Parc aux Lièvres**, dont la seule adresse n'a pas de consommation |
| Adresses avec une consommation exploitable | 13/13 | **6/12 (50 %)** : 5 manquantes, 1 aberrante |
| Adresses de consommation ayant un habitant connu | 10/13 (8B, 84Bl, 82Bl sans habitant) | 6/12 |
| Personnes appariées à une adresse de consommation | 12/12 | **7/12** : 4 adresses nulles, et « 2bis rue Voltaire » absent de S2 (seul le n°2 existe) |
| Personnes dont la CSP figure dans S3 | **10/12** (Etudiant, Retraitée) | 12/12 |
| Personnes exploitables pour Consommation_CSP | 10/12 | **4/12 (33 %)** |

Deux autres constats concernent les référentiels :

- **Le référentiel S3 est incomplet** : il couvre 6 des 8 groupes de la nomenclature PCS 2020. Les groupes 7 (retraités) et 8 (autres sans activité) manquent, d'où les deux personnes parisiennes non classables.
- **6 personnes figurent à la fois dans S1 et S2** sous les mêmes nom, prénom et CSP : Bernard Sophie, Dubois Karim, Dupont Julien, Lefèvre Amélie, Martin Claire, Moreau Thomas. Ce sont des doublons inter-sources, traités au § 7.

---

## 4. Audit de conformité (sources brutes)

Détail ligne à ligne : feuille `Anomalies` (29 lignes) pour les règles suivies, et `Anomalies_Complementaires` pour les autres. Les tableaux ci-dessous donnent les règles en échec, source par source (`Conf_Regles`).

Toutes les règles décrites ici ne sont pas des erreurs. CP12, CP14, CE12, CE14 et IR05 sont hors définition. CP07, PP07, PP09 et IR04 sont des différences de représentation. PP06, PP11, PE04, PE06, CS03, CS04, IR01 et IR03 dépendent des conventions du groupe. PP10 et CP03 sont à valider.

### 4.1 Consommation_Paris (S1)

| Règle | Constat | Non conformes |
|---|---|---:|
| CP03 Codification | Le code de rue « B » désigne à la fois BELGRAND (10B, 8B) et BELHOMME (**17B**), alors que BELHOMME a son propre code « Bh » (8Bh). La codification de `ID_Adr` n'est pas univoque. | 1/13 |
| CP08-09 Format/Domaine | Code postal **750050** (79 Broca) : 6 chiffres, hors domaine Paris | 1/13 |
| CP12 Plausibilité | **Toutes** les valeurs sont entre 5 000 et 22 000 « kW/jour ». C'est impossible pour un logement : même un logement tout électrique en hiver dépasse à peine 50 kWh/j (bornes retenues : 1 à 60 kWh/j). C'est aussi environ 1 000 fois plus que pour Evry. | 13/13 |
| CP14 Plausibilité (mineure) | Hors de la plage usuelle 6-40 kWh/j du référentiel `ANALYSE_PERSO` | 13/13 (12 brutes, 1 après conversion : 18AG = 5,0 kWh/j) |
| CP07 Format (mineure) | `Nom_Rue` sans type de voie (« BROCA »), alors qu'Evry et les adresses de Population l'indiquent (« RUE VOLTAIRE ») : hétérogénéité de représentation | 13/13 |

Autres remarques :

- `ID_Adr` suit une codification ad hoc (N + abréviation), différente de l'identifiant numérique d'Evry.
- `Code_Postal` est stocké en nombre, ce qui fait perdre les zéros de tête pour d'autres départements. Il est converti en texte à l'issue du traitement.

### 4.2 Consommation_Evry (S2)

| Règle | Constat | Non conformes |
|---|---|---:|
| CE08-09 Format/Domaine CP | **9100000**, **91000a**, **910000** : chiffres en trop et caractère parasite | 3/12 |
| CE12 Plausibilité | **548,49 kWh/j** (215 rue Pierre et Marie Curie), soit 200 200 kWh/an : 28 fois la valeur suivante la plus forte, et 10 fois le pic hivernal d'un logement tout électrique | 1/7 |
| CE14 Plausibilité (mineure) | Hors plage usuelle 6-40 kWh/j : 548,49, **4,03** (8 rue Pablo Picasso) et **5,17** (4 rue Voltaire). Les deux valeurs faibles restent plausibles (petit logement, occupation partielle). | 3/7 |

### 4.3 Population_Paris (S1)

| Règle | Constat | Non conformes |
|---|---|---:|
| PP06 Syntaxe | 4 adresses avec un espace final (lignes 7, 9, 10, 11) | 4/12 |
| PP11 Syntaxe | `"Paris,20 rue…"` : pas d'espace après la virgule, contre `"Paris, 17…"` ailleurs | 1/12 |
| PP07 Format | Adresse sans code postal, donc composante manquante par rapport au format d'Evry « Ville, CP, N voie » | 12/12 |
| PP09 Codification | CSP saisie en texte libre (« Cadre », « Commerçant / Artisan ») alors qu'Evry utilise le code. **Différence de représentation, pas une erreur** : la valeur reste rattachable à S3, sauf les 2 cas de PP10. | 12/12 |
| PP10 Référentiel | « Etudiant » et « Retraitée » : aucun équivalent dans S3 | 2/12 |

On note aussi une incohérence de casse (« Cadre » / « cadres… ») et un mélange de libellés génériques et précis pour la même catégorie (3).

### 4.4 Population_Evry (S2)

| Règle | Constat | Non conformes |
|---|---|---:|
| PE04 Format | Nom `"Lemoine "` (espace final) | 1/12 |
| PE06 Syntaxe | 3 adresses avec un espace final | 3/8 |

Autres remarques :

- `ID_Personne` respecte bien sa règle de construction (3 lettres du nom + 3 du prénom, 12/12). Cette codification est fragile pour les homonymes, et elle est différente de l'entier séquentiel utilisé à Paris.
- Le type de voie a une casse hétérogène (« Boulevard », « Allée », « Square » mais « rue »).

### 4.5 CSP (S3)

| Règle | Constat | Non conformes |
|---|---|---:|
| CS03 Syntaxe | Desc n°2 suivie d'un espace final | 1/6 |
| CS04 Référentiel | « **algricultrices** » (coquille) ; libellé 2 non identique au libellé PCS | 2/6 |
| CS06-07 Type | Salaire_Min et Salaire_Max stockés en texte avec séparateur de milliers (« 16 800 »). **Ce n'est pas une anomalie** : les montants sont bien des nombres, et la règle vérifie qu'ils se convertissent à l'import. | 0/12 |

La règle CS08 (Min ≤ Moyen ≤ Max) est respectée sur les 5 lignes contrôlables. On observe que les agriculteurs et les artisans ont exactement le même salaire moyen (24 780). C'est à vérifier auprès de la source (copie possible).

### 4.6 IRIS (S4)

| Règle | Constat | Non conformes |
|---|---|---:|
| IR01 Format | `ID_Rue` en casse hétérogène : « aguado », « gutenberg », « jacques prevert », « George Washington » | 4/13 |
| IR03 Format | « **AGUADO** » (PABLO PICASSO) contre « Aguado » : **la même IRIS a deux graphies**, ce qui donnerait 2 groupes distincts dans la cible | 1/13 |
| IR05 Unicité | **BROCA** est rattachée à 2 IRIS (Croulebarbe 7 et Val de Grâce 1) : la clé (rue, ville) est ambiguë | 2/13 |
| IR04 Codification (mineure) | `ID_IRIS` est un libellé (« Pere Lachaise 1 ») et non le code INSEE à 9 chiffres. Les libellés d'Evry n'ont pas de suffixe numérique, et les accents ont disparu (Lievres, Hopital, Grace). | 13/13 |

### 4.7 Schéma et différences de représentation entre sources

Ces règles comparent les sources entre elles. Seul l'écart de schéma (SY01-06) est une anomalie confirmée. Les autres sont des **différences de représentation** : elles sont mesurées pour documenter les jointures, mais ne sont pas comptées comme des erreurs et n'entrent pas dans le métamodèle. Une rue absente d'IRIS n'est pas contrôlée par SY09 et SY10 : ce manque relève de la complétude inter-sources (§ 3.3).

| Règle | Constat | Non conformes avant | Non conformes après |
|---|---|---:|---:|
| SY01-06 Schéma | `Salair_Moyen` au lieu de `Salaire_Moyen` dans S3 ; les 5 autres tables respectent le schéma du sujet | 1/28 | 0/28 |
| SY07 ID_Adr | Alphanumérique à Paris (`20AG`), numérique à Evry (`231901`) | 13/13 | 13/13 |
| SY08 ID_Personne | Entier à Paris, 6 lettres à Evry | 12/12 | 12/12 |
| SY09 Nom_Rue ↔ ID_Rue, Paris | Libellés identiques | 0/13 | 0/13 |
| SY10 Nom_Rue ↔ ID_Rue, Evry | `Nom_Rue` porte le type de voie (« BOULEVARD AGUADO »), pas `ID_Rue` (« aguado ») | 8/8 | 8/8 |
| SY11-12 Code_Postal ↔ ID_Ville | L'hypothèse de jointure rapproche un code numérique et un nom de ville | 25/25 | 25/25 |
| SY13-14 Adresse ↔ ID_Adr | `Adresse` est un texte composé qui n'est ni `ID_Adr`, ni la forme `N Nom_Rue Code_Postal` | 20/20 | 20/20 |

Deux points d'interprétation :

- **Ces écarts sont structurels.** Le nettoyage ne réécrit pas les identifiants ni les attributs de jointure des sources. Le pipeline passe par `Rue_Cle`, la ville et l'`ID_Adr` apparié, ce que le § 3.3 mesure. Les jointures directes de `exemples-calculs.md` ne fonctionneraient donc pas sur les données telles quelles.
- **`Nom_Rue` n'a pas de convention commune.** Paris s'aligne sur IRIS, sans type de voie (SY09 conforme, CP07 non conforme). Evry fait l'inverse (CE07 conforme, SY10 non conforme). Aucune des deux sources ne peut satisfaire les deux règles sans une convention commune.

---

## 5. Amélioration de la qualité (workflow Airflow)

### 5.1 Corrections appliquées

Ces corrections représentent 87 actions tracées dans la feuille `Journal_Corrections`. Aucune ligne n'est supprimée : les valeurs non corrigeables sont **marquées** et exclues des agrégats.

| Problème | Traitement | Justification |
|---|---|---|
| Espaces superflus (9 cellules) | trim et réduction des espaces | syntaxe |
| `Salair_Moyen` | renommé `Salaire_Moyen` | conformité au schéma |
| Salaires en texte (12) | conversion en nombre | type |
| Coquille « algricultrices » | remplacée par le libellé PCS 2020 (similarité ≥ 0,9) | référentiel |
| `Salaire_Moyen` Ouvriers manquant | **imputé à 24 040 €** = Salaire_Max × ratio médian Moyen/Max des autres CSP (0,6667), avec un indicateur `Salaire_Moyen_Impute` | complétude ; le ratio est très stable (0,64 à 0,69) |
| CP hors format (4) | Corrigé **seulement si le bon code est confirmé** : 750050 → 75005, 9100000 et 910000 → 91000 (mêmes 5 premiers chiffres que les autres lignes de la rue), 91000a → 91000 (5 premiers chiffres dans le domaine de la commune, aucune autre ligne pour cette rue). Sinon, la valeur serait conservée et signalée. Feuille `Codes_Postaux`. | format et domaine |
| ID_Adr 17B | recodé **17Bh** (code propre à BELHOMME) | codification univoque |
| **Échelle Paris** | NB_KW_Jour × 0,001 (**Wh/j → kWh/j**) | voir l'encadré ci-dessous |
| 548,49 kWh/j | marquée « aberrante » et exclue des moyennes (paramétrable) | plausibilité ; erreur ×100 probable (2 002 kWh/an serait plausible) |
| 5 NB_KW_Jour et 4 adresses manquants | **non imputés**, marqués | une imputation fabriquerait la donnée même que l'on cherche à agréger |
| CSP texte libre (Paris) | transcodée vers ID_CSP par dictionnaire (10/12). Etudiant et Retraitée **ne sont pas remplacés** : ils restent dans `CSP`, sans `ID_CSP`, et sont exclus de `Consommation_CSP` en attendant la décision du groupe (PCS 8 et 7, absents de S3). | référentiel |
| Adresses | format unique « Ville, CP, N[bis] type voie Nom ». Le CP de Paris est déduit de S1-Consommation, et les composantes (Num, Ext, Rue_Cle) sont extraites. | format, et clé de jointure |
| ID_Rue IRIS | majuscules sans accents, alignées sur Nom_Rue | format, et clé de jointure |
| « AGUADO » | unifié en « Aguado » | une IRIS, une graphie |
| BROCA ambiguë | ajout du code postal de l'IRIS (Val de Grâce = 75005, Croulebarbe = 75013, d'après l'INSEE). Rattachement sur (rue, ville, CP). | univocité du mapping |

> **Hypothèse H3 – unités** (avec l'analyse personnelle `INPUT/ANALYSE_PERSO/analyse.md`).
> 1. `NB_KW_Jour` mesure une **énergie par jour**, donc des kWh/jour et non des kW (puissance). Le nom de l'attribut est trompeur. Les valeurs d'Evry sont bien en kWh/jour.
> 2. Le référentiel des consommations usuelles donne 6-9 kWh/j sans chauffage électrique, 9-12 avec eau chaude électrique et 20-40 en tout électrique, soit 2 200 à 15 000 kWh/an. En hiver, un logement tout électrique dépasse 50 kWh/j.
> 3. Evry (4 à 20 kWh/j, soit 1 470 à 7 178 kWh/an) est conforme à ce référentiel. Paris (5 000 à 22 000) ne l'est qu'en **divisant par 1 000** : on obtient 5 à 22 kWh/j, soit 1 825 à 8 030 kWh/an, le même ordre de grandeur qu'Evry. La colonne parisienne est donc en **Wh/jour** (« NB_W_Jour »).
> On note aussi que 12 valeurs parisiennes sur 13 sont de la forme *k × 1 000 + ε* (ε < 1), ce qui est statistiquement improbable. Ce point d'**exactitude**, hors du périmètre complétude/conformité, est à remonter au fournisseur.

### 5.2 Résultats après amélioration

| Qualification | Table | Règles KO restantes | Cause | Action possible |
|---|---|---|---|---|
| À valider | Population_Paris | PP10 (2 valeurs) | Etudiant et Retraitée absents de S3 | décision du groupe : autoriser ces catégories ou en ajouter une |
| Différence de représentation | IRIS | IR04 | pas de code INSEE dans S4 | jointure avec le référentiel IRIS de l'INSEE |
| Différence de représentation | Consommation_Paris | CP07 | type de voie absent de S1 | le déduire de Population ou demander le référentiel des voies |
| Différence de représentation | Consommation_Paris, Population_Paris | SY07, SY08 | identifiants différents de ceux d'Evry | adopter un identifiant commun aux sources |
| Différence de représentation | Consommation_Evry | SY10 | type de voie présent, absent de `ID_Rue` | fixer une convention commune pour les rues |
| Différence de représentation | Consommation_Paris, Consommation_Evry | SY11, SY12 | code postal mis en regard d'un nom de ville | ajouter le code postal à S4 |
| Différence de représentation | Population_Paris, Population_Evry | PP09, SY13, SY14 | CSP et adresses dans une autre forme que la référence | porter `ID_Adr` et `ID_CSP` dans Population |
| Hors définition | Consommation_Paris | CP14 (mineure, 1 valeur) | 18AG = 5,0 kWh/j, sous la plage usuelle | signalée et conservée (plausible) |
| Hors définition | Consommation_Evry | CE12 (1 valeur) | 548,49 kWh/j conservée mais exclue | à confirmer auprès du fournisseur |
| Hors définition | Consommation_Evry | CE14 (mineure, 3 valeurs) | 548,49 (déjà exclue), 4,03 et 5,17 kWh/j | les valeurs faibles sont conservées |

| Attribut sous le seuil de complétude après traitement | Taux | Cause |
|---|---:|---|
| Consommation_Evry.NB_KW_Jour | 58,3 % | absence à la source, non imputable |
| Population_Evry.Adresse | 66,7 % | absence à la source, non imputable |

**Profils de logement** (colonne `Profil_Logement`, feuille `Donnees_Conso`). On classe chaque adresse selon le référentiel `ANALYSE_PERSO` :

| Profil | Paris | Evry |
|---|---:|---:|
| Sous les profils usuels (< 6 kWh/j) | 1 | 2 |
| Sans chauffage électrique (6-9) | 2 | 2 |
| Entre profils (12-20) | 9 | 2 |
| Tout électrique (20-40) | 1 | 0 |
| Hors plage plausible (≥ 60) | 0 | 1 |
| Consommation manquante | 0 | 5 |

Aucune adresse ne tombe dans le profil « eau chaude électrique » (9-12 kWh/j). La plupart des logements parisiens se situent entre les profils « eau chaude électrique » et « tout électrique ».

Les non-conformités corrigeables sont toutes corrigées. Ce qui reste relève de la **complétude à la source** ou d'un **référentiel externe manquant**, et seul le fournisseur peut y remédier.

### 5.3 Suivi des problèmes du PRD

Chaque problème listé dans `prd.md` est repris ici avec son traitement (`Suivi_Problemes`). Le détail est dans `Valeurs_Manquantes` et `Codes_Postaux`.

<!-- AUTO:problemes -->
| Problème | Priorité | Table | Attribut | Avant | Après | Traitement | Statut |
|---|---|---|---|---|---|---|---|
| Complétude A | Haute | Consommation_Evry | NB_KW_Jour | 7/12 (58,33 %) | 7/12 (58,33 %) | Aucune autre source ne contient ces valeurs. Elles ne sont ni imputées ni remplacées par zéro : marquées « manquante » et exclues des moyennes. | Signalé, non récupérable |
| Complétude B | Haute | Population_Evry | Adresse | 8/12 (66,67 %) | 8/12 (66,67 %) | Aucune source ne donne ces adresses à Evry. Les personnes sont signalées dans Valeurs_Manquantes et exclues de Consommation_CSP. | Signalé, non récupérable |
| Complétude C | Haute | CSP | Salaire_Moyen | 5/6 (83,33 %) | 6/6 (100,00 %) | Estimé par Salaire_Max × ratio médian Moyen/Max des autres CSP. Valeur marquée par Salaire_Moyen_Impute et tracée dans Journal_Corrections. | Estimé et tracé |
| Conformité A (CP08) | Haute | Consommation_Paris | Code_Postal | 12/13 (92,31 %) | 13/13 (100,00 %) | Détecté puis corrigé, car le bon code est confirmé (voir Codes_Postaux). | Corrigé |
| Conformité A (CE08) | Haute | Consommation_Evry | Code_Postal | 9/12 (75,00 %) | 12/12 (100,00 %) | Détectés puis corrigés, car le bon code est confirmé (voir Codes_Postaux). | Corrigé |
| Conformité B (SY05) | Moyenne | CSP | (schéma) | 4/5 (80,00 %) | 5/5 (100,00 %) | Colonne Salair_Moyen renommée Salaire_Moyen au nettoyage. | Corrigé |
| Conformité C (PP06) | Complémentaire | Population_Paris | Adresse | 8/12 (66,67 %) | 12/12 (100,00 %) | TRIM des espaces superflus. | Corrigé |
| Conformité C (PE06) | Complémentaire | Population_Evry | Adresse | 5/8 (62,50 %) | 8/8 (100,00 %) | TRIM des espaces superflus. | Corrigé |
| Conformité C (PE04) | Complémentaire | Population_Evry | Nom | 11/12 (91,67 %) | 12/12 (100,00 %) | TRIM des espaces superflus. | Corrigé |
| Conformité C (CS03) | Complémentaire | CSP | Desc | 5/6 (83,33 %) | 6/6 (100,00 %) | TRIM des espaces superflus. | Corrigé |
| Conformité D (PP10) | À valider | Population_Paris | CSP | 10/12 (83,33 %) | 10/12 (83,33 %) | Etudiant et Retraitée sont conservés tels quels et exclus de Consommation_CSP, en attendant la décision du groupe. | À valider par le groupe |
| Conformité D (PP09) | Non comptée | Population_Paris | CSP | 0/12 (0,00 %) | 10/12 (83,33 %) | CSP en texte à Paris, code à Evry : différence de représentation, pas une erreur. Libellés transcodés vers ID_CSP pour les calculs. | Non comptée comme erreur |
| Conformité E (IR01) | Complémentaire | IRIS | ID_Rue | 9/13 (69,23 %) | 13/13 (100,00 %) | Convention retenue : majuscules sans accent, comme Nom_Rue. | Corrigé |
| Conformité E (IR03) | Complémentaire | IRIS | ID_IRIS | 12/13 (92,31 %) | 13/13 (100,00 %) | Convention retenue : une seule graphie par IRIS, en casse mixte. | Corrigé |
| Conformité E (PP11) | Complémentaire | Population_Paris | Adresse | 11/12 (91,67 %) | 12/12 (100,00 %) | Convention retenue : séparateur « , » suivi d'un espace. | Corrigé |
| Conformité E (CS04) | Complémentaire | CSP | Desc | 4/6 (66,67 %) | 6/6 (100,00 %) | Libellé remplacé par le libellé officiel PCS 2020, dont « algricultrices ». | Corrigé |
| Salaires (CS06) | Non comptée | CSP | Salaire_Min | 6/6 (100,00 %) | 6/6 (100,00 %) | Montants en texte acceptés : seule la conversion en nombre est contrôlée. | Non comptée comme erreur |
| Salaires (CS07) | Non comptée | CSP | Salaire_Max | 6/6 (100,00 %) | 6/6 (100,00 %) | Montants en texte acceptés : seule la conversion en nombre est contrôlée. | Non comptée comme erreur |
<!-- /AUTO:problemes -->

---

## 6. Règle de conversion

### 6.1 kW et kWh : puissance ou énergie

Seul le **kW** est une unité de puissance. Le **kWh** est une unité d'énergie.

| | kW (kilowatt) | kWh (kilowattheure) |
|---|---|---|
| Grandeur | Puissance | Énergie (consommation) |
| Ce qu'il mesure | La vitesse à laquelle on consomme | La quantité totale consommée |
| Question à laquelle il répond | « Combien l'appareil tire-t-il en ce moment ? » | « Combien ai-je consommé sur une période ? » |
| Où on le trouve | Étiquette des appareils, puissance du compteur (kVA) | Facture d'électricité, relevé du compteur |
| Analogie | Débit d'un robinet (litres/minute) | Volume d'eau dans la baignoire (litres) |

Une consommation journalière est donc une énergie. Elle s'exprime en **kWh/jour**, et non en « kW/jour ». Le nom de l'attribut `NB_KW_Jour` est un abus de langage, ce qui en fait une non-conformité de **libellé d'unité**.

### 6.2 Passer d'une puissance à une énergie

Une puissance ne devient une énergie qu'en la multipliant par une **durée** :

> **E (kWh) = P (kW) × t (h)**
>
> Réciproquement, la puissance moyenne vaut P (kW) = E (kWh) / t (h).

- Un radiateur de 2 kW allumé pendant 3 h consomme 2 × 3 = **6 kWh**.
- Un logement qui consomme 12 kWh sur une journée a une puissance moyenne de 12 / 24 = **0,5 kW**.

| Conversion | Règle |
|---|---|
| Wh → kWh | ÷ 1 000 |
| kWh → MWh | ÷ 1 000 |
| kW moyen sur une journée → kWh/jour | × 24 |
| kWh/jour → kWh/an | × 365 |
| kWh → MJ | × 3,6 |

### 6.3 Application aux sources

On a testé trois lectures possibles de `NB_KW_Jour`, en confrontant chaque résultat aux consommations usuelles d'un logement (6 à 40 kWh/jour, voir `INPUT/ANALYSE_PERSO`) :

| Lecture | Calcul | Exemple | Résultat | Verdict |
|---|---|---|---|---|
| Evry en kWh/jour | valeur telle quelle | 231901 : 12,58 | 12,58 kWh/j | ✅ plausible |
| Evry en kW moyens | × 24 h | 12,58 × 24 | 301,9 kWh/j | ❌ 7 fois le maximum usuel |
| Paris en kWh/jour | valeur telle quelle | 20AG : 19 403,56 | 19 403 kWh/j | ❌ impossible |
| Paris en W moyens | ÷ 1 000 puis × 24 h | 19 403,56 W → 19,40 kW × 24 | 465,7 kWh/j | ❌ impossible |
| **Paris en Wh/jour** | **÷ 1 000** | 19 403,56 Wh | **19,40 kWh/j** | ✅ plausible |

La seule lecture cohérente pour les deux villes est donc celle de l'**énergie journalière** : des kWh/jour à Evry et des **Wh/jour** à Paris. L'hypothèse d'une puissance en watts à Paris (« NB_W_Jour ») donnerait des consommations encore 24 fois trop fortes.

**Règle appliquée par le pipeline** (paramètre `facteur_unite_paris` dans `config.py`) :

> **Conso_Annuelle_kWh = NB_KW_Jour × facteur_unité × 365**
> avec facteur_unité = 0,001 pour Paris (Wh → kWh) et 1 pour Evry.

Exemple : 20AG donne 19 403,56 × 0,001 × 365 = **7 082,3 kWh/an**.

---

## 7. Doublons

### 7.1 Méthode

| Niveau | Clé de rapprochement | Résultat attendu |
|---|---|---|
| Intra-source | identifiant, ligne entière, clé naturelle (rue + numéro, nom + prénom, libellé CSP, rue + ville + CP pour IRIS) | aucune répétition |
| Inter-sources | nom + prénom normalisés (casse, accents, espaces) entre Population_Paris et Population_Evry | une personne n'est comptée qu'une fois |

Règles de résolution (paramètre `eliminer_doublons`) :

- **Même CSP dans les deux sources** : le doublon est confirmé et fusionné. L'enregistrement survivant est le plus complet (adresse appariée, consommation exploitable, CSP). En cas d'égalité, la source S1 l'emporte.
- **CSP divergentes** : il s'agit d'un homonyme probable. Le groupe est signalé mais n'est pas fusionné.
- **Le doublon n'est pas supprimé de son logement.** Il continue de compter comme occupant pour le partage de la consommation. Seule sa seconde contribution à la moyenne par CSP est retirée.

### 7.2 Résultats (feuilles `Doublons_Synthese` et `Doublons_Detail`)

<!-- AUTO:doublons -->
Doublons intra-source : 0 identifiant répété, 0 ligne identique, 0 clé naturelle répétée (feuille `Doublons_Synthese`).

Doublons inter-sources : **6 personnes** présentes dans S1 et S2, **6 enregistrements éliminés** des moyennes par CSP.

| Personne | Type | Enregistrements | CSP par source | Exploitable (conso) | Survivant | Éliminés | Décision |
|---|---|---|---|---|---|---|---|
| Bernard Sophie | inter-sources | Paris:5; Evry:BerSop | Paris:3; Evry:3 | Paris:oui; Evry:non | 5 | BerSop | fusion : survivant = enregistrement le plus complet |
| Dubois Karim | inter-sources | Paris:6; Evry:DubKar | Paris:2; Evry:2 | Paris:oui; Evry:non | 6 | DubKar | fusion : survivant = enregistrement le plus complet |
| Dupont Julien | inter-sources | Paris:2; Evry:DupJul | Paris:5; Evry:5 | Paris:oui; Evry:oui | 2 | DupJul | fusion : survivant = enregistrement le plus complet (égalité → S1) |
| Lefèvre Amélie | inter-sources | Paris:3; Evry:LefAmé | Paris:4; Evry:4 | Paris:oui; Evry:oui | 3 | LefAmé | fusion : survivant = enregistrement le plus complet (égalité → S1) |
| Martin Claire | inter-sources | Paris:1; Evry:MarCla | Paris:3; Evry:3 | Paris:oui; Evry:non | 1 | MarCla | fusion : survivant = enregistrement le plus complet |
| Moreau Thomas | inter-sources | Paris:4; Evry:MorTho | Paris:6; Evry:6 | Paris:oui; Evry:oui | 4 | MorTho | fusion : survivant = enregistrement le plus complet (égalité → S1) |
<!-- /AUTO:doublons -->

Aucun doublon n'existe à l'intérieur d'une même source : identifiants et clés naturelles sont uniques. Les 6 doublons sont tous inter-sources, et leur CSP est identique dans S1 et S2. Il s'agit donc d'un même individu déclaré dans les deux villes (résidence secondaire, ou jeu de données construit par copie). Trois d'entre eux ont une consommation exploitable dans les deux villes. Sans dédoublonnage, ils pèseraient deux fois dans leur CSP : le scénario S5 du § 9.3 montre l'effet sur les CSP 4, 5 et 6.

---

## 8. Cohérence inter-sources

Une même information présente dans plusieurs sources doit y avoir la même valeur. Ces contrôles portent sur les données nettoyées et intégrées (feuille `Coherence`) :

<!-- AUTO:coherence -->
| Contrôle | Description | Nb contrôlés | Nb cohérents | Taux cohérence | Incohérences |
|---|---|---|---|---|---|
| CH01 | Code postal de l'adresse (Population) = code postal de l'adresse de consommation appariée | 7 | 7 | 100,0 % |  |
| CH02 | Type de voie de l'adresse (Population) = type de voie de Nom_Rue (Consommation) | 7 | 7 | 100,0 % |  — 12 non évaluables (type de voie absent de Consommation_Paris) |
| CH03 | Code postal de l'adresse = arrondissement de l'IRIS rattaché (Paris) | 13 | 13 | 100,0 % |  |
| CH04 | Une rue d'une ville porte un seul code postal | 14 | 14 | 100,0 % |  |
| CH05 | Personne présente dans S1 et S2 : même CSP dans les deux sources | 6 | 6 | 100,0 % |  |
| CH06 | Ville de l'adresse = ville de la source | 20 | 20 | 100,0 % |  |
<!-- /AUTO:coherence -->

- Les sources sont **cohérentes entre elles une fois nettoyées**. Les incohérences de départ relevaient de la conformité (code postal 750050, rue Broca à 2 IRIS, « AGUADO »), et leur correction les a supprimées.
- CH03 confirme a posteriori la désambiguïsation de la rue Broca : chaque adresse parisienne tombe dans l'IRIS de son arrondissement.
- CH02 n'a pas pu être évalué pour Paris, faute de type de voie dans Consommation_Paris (règle CP07).

---

## 9. Qualité des données calculées (cibles)

Les cibles livrées sont dans [`CIBLES.ods`](CIBLES.ods) : schéma exact du sujet, une feuille de détail par cible, un dictionnaire des données et le contrôle qualité. Elles sont aussi exportées en CSV.

**Unité** : comme le souligne l'analyse personnelle, on manipule des kWh et non des kW. `Conso_moyenne_annuelle` est une **énergie en kWh/an**, obtenue par NB_KW_Jour × facteur d'unité × 365 (§ 6). Par IRIS, c'est la moyenne par logement ; par CSP, c'est la moyenne par personne (consommation du logement divisée par le nombre d'occupants).

### 9.1 Valeurs

<!-- AUTO:cibles -->
**Consommation_IRIS_Paris** – complétude de la cible : 5/6

| ID_IRIS | Conso_moyenne_annuelle (kWh/an) | Valeurs utilisées / adresses |
|---|---|---|
| Hopital Saint-Louis 3 | 4 453,68 | 2/2 |
| Pere Lachaise 1 | 6 570,26 | 2/2 |
| Clignancourt 1 | 4 927,71 | 2/2 |
| Saint-Georges 7 | 5 110,13 | 3/3 |
| Croulebarbe 7 | *null* | 0/0 |
| Val de Grace 1 | 5 383,91 | 4/4 |

**Consommation_IRIS_Evry** – complétude de la cible : 4/5

| ID_IRIS | Conso_moyenne_annuelle (kWh/an) | Valeurs utilisées / adresses |
|---|---|---|
| Aguado | 3 030,70 | 2/2 |
| Parc aux Lievres | *null* | 0/1 |
| Champs Elysees | 2 717,40 | 1/2 |
| Pyramides Centre | 7 178,40 | 1/2 |
| Champtier du Coq | 3 214,00 | 1/1 |

**Consommation_CSP** – complétude de la cible : 6/6

| ID_CSP | Conso_moyenne_annuelle (kWh/an) | Salaire_Moyen | Personnes utilisées / connues |
|---|---|---|---|
| 1 | 6 570,19 | 24 780 | 1/1 |
| 2 | 1 825,05 | 24 780 | 1/1 |
| 3 | 3 248,76 | 39 860 | 3/5 |
| 4 | 5 145,45 | 29 720 | 3/3 |
| 5 | 4 015,16 | 24 450 | 2/3 |
| 6 | 3 541,15 | 24 040 *(imputé)* | 1/3 |
<!-- /AUTO:cibles -->

### 9.2 Audit des cibles (feuilles `Audit_Cibles` et `Anomalies_Cibles`)

Chaque cible est contrôlée selon 7 axes : schéma exact, unicité de la clé, complétude, type et unité, plausibilité, représentativité (au moins 2 observations) et traçabilité (valeur non imputée). Pour la plausibilité, on vérifie les bornes de 365 à 21 900 kWh/an, ce qui correspond à 1 à 60 kWh/jour. Pour les IRIS, on vérifie aussi la plage usuelle d'un logement selon l'analyse personnelle, de **2 200 à 15 000 kWh/an**.

<!-- AUTO:audit_cibles -->
| Cible | Règles | KO |
|---|---|---|
| Consommation_CSP | 13 | 3 |
| Consommation_IRIS_Evry | 10 | 4 |
| Consommation_IRIS_Paris | 10 | 3 |

Règles en échec :

| Règle | Cible | Catégorie | Sévérité | Description | Taux | Clés concernées |
|---|---|---|---|---|---|---|
| TP02 | Consommation_IRIS_Paris | Complétude | majeure | Moyenne calculée pour chaque IRIS du référentiel | 83,3 % | Croulebarbe 7 |
| TP06 | Consommation_IRIS_Paris | Représentativité | mineure | Moyenne calculée sur au moins 2 adresses | 83,3 % | Croulebarbe 7 |
| TP08 | Consommation_IRIS_Paris | Format | majeure | ID_IRIS compatible avec VARCHAR(9) (DDL de la cible) | 0,0 % | Hopital Saint-Louis 3, Pere Lachaise 1, Clignancourt 1, Saint-Georges 7, Croulebarbe 7, Val de Grace 1 |
| TE02 | Consommation_IRIS_Evry | Complétude | majeure | Moyenne calculée pour chaque IRIS du référentiel | 80,0 % | Parc aux Lievres |
| TE06 | Consommation_IRIS_Evry | Représentativité | mineure | Moyenne calculée sur au moins 2 adresses | 20,0 % | Parc aux Lievres, Champs Elysees, Pyramides Centre, Champtier du Coq |
| TE07 | Consommation_IRIS_Evry | Complétude | mineure | Toutes les adresses de l'IRIS ont une consommation exploitable | 40,0 % | Parc aux Lievres, Champs Elysees, Pyramides Centre |
| TE08 | Consommation_IRIS_Evry | Format | majeure | ID_IRIS compatible avec VARCHAR(9) (DDL de la cible) | 20,0 % | Parc aux Lievres, Champs Elysees, Pyramides Centre, Champtier du Coq |
| TC07 | Consommation_CSP | Représentativité | mineure | Moyenne calculée sur au moins 2 personnes | 50,0 % | 1, 2, 6 |
| TC08 | Consommation_CSP | Complétude | mineure | Au moins 50 % des personnes de la CSP sont exploitables | 83,3 % | 6 |
| TC09 | Consommation_CSP | Traçabilité | mineure | Salaire moyen issu de la source (non imputé) | 83,3 % | 6 |
<!-- /AUTO:audit_cibles -->

- **Schéma, unicité, type et plausibilité : 100 %.** Toutes les moyennes sont positives, en kWh/an, et les moyennes par IRIS restent dans la plage usuelle d'un logement.
- **Complétude** : Croulebarbe 7 (Paris) n'a aucune adresse de consommation. Parc aux Lièvres (Evry) a une adresse, mais sans valeur. Ces deux IRIS restent nulles dans la cible.
- **Format** : `ID_IRIS` ne respecte pas le DDL `VARCHAR(9)`. S4 fournit des libellés (« Hopital Saint-Louis 3 ») et non des codes INSEE : 10 libellés sur 11 sont trop longs (TP08, TE08). Une insertion dans une table PostgreSQL au schéma du sujet échouerait. Il faut le référentiel de l'INSEE, ou un schéma élargi.
- **Représentativité** : la plupart des moyennes d'Evry et la moitié des moyennes par CSP reposent sur une seule observation. Ces moyennes sont à présenter avec cette réserve.
- **Traçabilité** : le salaire moyen des ouvriers est imputé (TC09).

### 9.3 Sensibilité aux hypothèses (feuille `Sensibilite`)

Valeurs de `Conso_moyenne_annuelle` en kWh/an :

<!-- AUTO:sensibilite -->
**S0** : Référence  
**S1** : Paris brut (sans conversion, sans exclusion)  
**S2** : Valeur aberrante conservée  
**S3** : « 2bis » apparié au n°2  
**S4** : Salaire_Moyen non imputé  
**S5** : Doublons conservés

| Cible | Clé | S0 | S1 | S2 | S3 | S4 | S5 |
|---|---|---|---|---|---|---|---|
| Consommation_CSP | 1 | 6 570 | 6 570 194 | 6 570 | 6 570 | 6 570 | 6 570 |
| Consommation_CSP | 2 | 1 825 | 1 825 053 | 1 825 | 1 825 | 1 825 | 1 825 |
| Consommation_CSP | 3 | 3 249 | 2 486 622 | 52 487 | 3 249 | 3 249 | 3 249 |
| Consommation_CSP | 4 | 5 145 | 4 380 896 | 5 145 | 5 145 | 5 145 | 4 331 |
| Consommation_CSP | 5 | 4 015 | 4 015 163 | 4 015 | 4 015 | 4 015 | 3 442 |
| Consommation_CSP | 6 | 3 541 | 3 541 150 | 3 541 | 3 541 | 3 541 | 5 360 |
| Consommation_IRIS_Evry | Aguado | 3 031 | 3 031 | 3 031 | 3 031 | 3 031 | 3 031 |
| Consommation_IRIS_Evry | Champs Elysees | 2 717 | 2 717 | 2 717 | 2 717 | 2 717 | 2 717 |
| Consommation_IRIS_Evry | Champtier du Coq | 3 214 | 3 214 | 3 214 | 3 214 | 3 214 | 3 214 |
| Consommation_IRIS_Evry | Parc aux Lievres | *null* | *null* | *null* | *null* | *null* | *null* |
| Consommation_IRIS_Evry | Pyramides Centre | 7 178 | 7 178 | 7 178 | 7 178 | 7 178 | 7 178 |
| Consommation_IRIS_Paris | Clignancourt 1 | 4 928 | 4 927 710 | 4 928 | 4 928 | 4 928 | 4 928 |
| Consommation_IRIS_Paris | Croulebarbe 7 | *null* | *null* | *null* | *null* | *null* | *null* |
| Consommation_IRIS_Paris | Hopital Saint-Louis 3 | 4 454 | 4 453 676 | 4 454 | 4 454 | 4 454 | 4 454 |
| Consommation_IRIS_Paris | Pere Lachaise 1 | 6 570 | 6 570 254 | 6 570 | 6 570 | 6 570 | 6 570 |
| Consommation_IRIS_Paris | Saint-Georges 7 | 5 110 | 5 110 132 | 5 110 | 5 110 | 5 110 | 5 110 |
| Consommation_IRIS_Paris | Val de Grace 1 | 5 384 | 5 383 911 | 5 384 | 5 384 | 5 384 | 5 384 |
<!-- /AUTO:sensibilite -->

- **S1** : sans conversion des Wh, les moyennes de Paris et des CSP sont multipliées par environ 1 000.
- **S2** : en gardant la valeur aberrante, la CSP 3 passe d'environ 3 250 à plus de 52 000 kWh/an.
- **S3** n'a aucun effet, car le n°2 rue Voltaire n'a pas de consommation.
- **S4** ne modifie pas les consommations, mais laisse le salaire moyen des ouvriers nul.
- **S5** (doublons conservés) modifie les CSP 4, 5 et 6.

La conversion d'échelle, l'exclusion de l'aberrant et le dédoublonnage sont donc **déterminants** pour la validité des cibles.

---

## 10. Workflow Airflow

Deux DAG indépendants mesurent chacun un facteur qualité : [`dq_completude`](../pipeline_airflow/dags/dq_completude.py) et [`dq_conformite`](../pipeline_airflow/dags/dq_conformite.py). Ils ont été testés avec `airflow dags test` sous Airflow 2.10.5 et se terminent en succès.

```
dq_completude
extraire ─► mesurer_completude_brut ─► nettoyer_sources ─┬─► mesurer_completude_propre ─► controler_seuil_completude ──────────────┬─► exporter_completude
                                                        └─► rattacher_sources ─► dedoublonner ─► calculer_cibles ─► mesurer_completude_cibles ─┘

dq_conformite
extraire ─► mesurer_conformite_brut ─► nettoyer_sources ─┬─► mesurer_conformite_propre ─► controler_seuil_conformite ──────────────┬─► exporter_conformite
                                                        └─► rattacher_sources ─► dedoublonner ─► calculer_cibles ─► mesurer_conformite_cibles ─┘
```

- **Évaluation** : les mêmes 74 règles sont appliquées avant et après amélioration, ce qui rend la comparaison directe. Seules les 27 règles d'anomalies confirmées donnent le taux de conformité.
- **Amélioration** : `nettoyer_sources` corrige les 6 tables. Les populations passent après leur table de consommation, d'où elles tirent le code postal.
- **Contrôle des seuils** (`controler_seuil_*`) : compare les valeurs effectives aux valeurs attendues et journalise chaque écart, sans bloquer l'exécution.
- **Tables cibles** : chaque DAG les recalcule et mesure leur complétude ou leur conformité, dont leur compatibilité avec le DDL.
- **Livrables des DAG** : `COMPLETUDE.ods` et `CONFORMITE.ods`, limités aux feuilles `Evaluation` et `Objet_evalue`.
- **Métadonnées** : ces deux feuilles, reliées par `ID_Evaluation`, gardent l'historique des évaluations avec les métriques `Taux_completude` et `Taux_validite`, une évaluation par objet et par règle. Chaque exécution ajoute ses mesures, avant puis après amélioration, distinguées par `datetime`.
- **Chaîne complète** : `python run_local.py` ajoute le dédoublonnage, 6 contrôles de cohérence et 33 contrôles sur les cibles. Il écrit `ANALYSE.ods`, `CIBLES.ods`, les CSV et `metriques.json`, et met à jour les blocs chiffrés de ce rapport.
- **Traçabilité** : chaque valeur modifiée est journalisée avec sa ligne source, sa valeur avant, sa valeur après et le motif.
- **Paramétrage** : les hypothèses H3 à H6 et H8 sont réunies dans `config.Parametres`.

---

## 11. Recommandations

1. **Tous les fournisseurs** : renommer `NB_KW_Jour` en `NB_KWH_Jour` (énergie, et non puissance) et documenter l'unité.
2. **Fournisseur S1** : livrer NB_KW_Jour en kWh/jour, et non en Wh/jour. Coder la CSP par `ID_CSP` à la saisie (liste fermée). Ajouter le code postal à l'adresse.
3. **Fournisseur S2** : rendre obligatoires NB_KW_Jour et Adresse, et contrôler le CP sur 5 chiffres à la saisie.
4. **S1 et S2** : partager un identifiant de personne commun, pour qu'un même individu ne soit plus déclaré sous deux identifiants (6 doublons).
5. **S3** : ajouter les groupes PCS 7 et 8, et typer les salaires en nombre.
6. **S4** : remplacer les libellés par les codes IRIS de l'INSEE, compléter les rues Voltaire et Pierre et Marie Curie, et rattacher les IRIS au niveau de l'adresse (rue + numéro) plutôt qu'à la rue entière.
7. **Cibles** : publier chaque moyenne avec son nombre d'observations, et ne pas diffuser une moyenne fondée sur une seule observation sans avertissement.
8. **Groupe** : décider du traitement d'Etudiant et Retraitée, et fixer la convention de représentation des rues.
9. **Pipeline** : planifier le DAG à chaque livraison et historiser `metriques.json` pour suivre l'évolution de la qualité. Bloquer la publication si un attribut de jointure passe sous le seuil.

---

## Annexe – Hypothèses

| # | Hypothèse |
|---|---|
| H1 | Consommation ↔ IRIS : (nom de rue normalisé sans type de voie, ville), désambiguïsé par le code postal |
| H2 | Population ↔ Consommation : (nom de rue normalisé, numéro) dans la même ville |
| H3 | NB_KW_Jour est une énergie en kWh/jour ; celui de Paris est exprimé en Wh/jour (analyse personnelle, `INPUT/ANALYSE_PERSO`) |
| H4 | Valeurs hors [1 ; 60] kWh/j exclues des moyennes ; valeurs hors plage usuelle [6 ; 40] kWh/j signalées mais conservées |
| H5 | « 2bis » non apparié au n°2 (appariement strict) |
| H6 | Salaire_Moyen manquant imputé et marqué comme tel |
| H7 | Consommation d'un logement répartie à parts égales entre ses occupants connus ; annualisation × 365 |
| H8 | Personnes de même nom, prénom et CSP dans S1 et S2 : une seule est retenue dans les moyennes par CSP (la plus complète, S1 en cas d'égalité) |
| — | Les arrondissements des IRIS parisiens proviennent du référentiel géographique de l'INSEE (connaissance externe) |
