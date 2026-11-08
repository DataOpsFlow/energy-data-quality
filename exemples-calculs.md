2. Expressions de calcul pour construire le schema cible

Une expression de calcul precise comment les attributs des sources sont joints, transformes et agreges afin  de produire les attributs du schema cible. Les formules et requetes suivantes constituent les mappings de  transformation retenus.

2.1 Consommation_IRIS_Paris

Formule de calcul

Conso_moyenne_annuelle = AVG(NB_KW_Jour x 365), groupee par ID_IRIS

Principe : joindre S1_Consommation a S4_IRIS avec les correspondances de rue et de ville, convertir la  consommation journaliere en consommation annuelle, puis calculer la moyenne par IRIS.

SELECT

 i.ID_Iris AS ID_IRIS,

 AVG(CAST(c.NB_KW_Jour AS DECIMAL(18,4)) * 365)

 AS Conso_moyenne_annuelle

FROM S1_Consommation c

JOIN S4_IRIS i

 ON c.Nom_Rue = i.ID_Rue

 AND c.Code_Postal = i.ID_Ville

GROUP BY i.ID_Iris;

2.2 Consommation_IRIS_Evry

Formule de calcul

Conso_moyenne_annuelle = AVG(NB_KW_Jour x 365), groupee par ID_IRIS La logique est identique a Paris, mais on utilise S2_Consommation.

SELECT

 i.ID_Iris AS ID_IRIS,

 AVG(CAST(c.NB_KW_Jour AS DECIMAL(18,4)) * 365)

 AS Conso_moyenne_annuelle

FROM S2_Consommation c

JOIN S4_IRIS i

 ON c.Nom_Rue = i.ID_Rue

 AND c.Code_Postal = i.ID_Ville

GROUP BY i.ID_Iris;









2.3 Consommation_CSP

La cible CSP combine les populations et consommations de Paris et d Evry avec la source S3. Comme la  consommation est portee par l adresse alors que la CSP est portee par la personne, le calcul tient compte du nombre d habitants a une meme adresse.

Formules de calcul

Conso_annuelle_personne = (NB_KW_Jour x 365) / nb_habitants_adresse Conso_moyenne_annuelle(CSP) = AVG(Conso_annuelle_personne)

WITH population_globale AS (

 SELECT 'Paris' AS ville, ID_Personne, CSP, Adresse

 FROM S1_Population

 UNION ALL

 SELECT 'Evry' AS ville, ID_Personne, CSP, Adresse

 FROM S2_Population

),

consommation_globale AS (

 SELECT 'Paris' AS ville, ID_Adr, N, Nom_Rue, Code_Postal,

 NB_KW_Jour,

 CONCAT(N, ' ', Nom_Rue, ' ', Code_Postal) AS Adresse_Conso

 FROM S1_Consommation

 UNION ALL

 SELECT 'Evry' AS ville, ID_Adr, N, Nom_Rue, Code_Postal,

 NB_KW_Jour,

 CONCAT(N, ' ', Nom_Rue, ' ', Code_Postal) AS Adresse_Conso

 FROM S2_Consommation

),

effectif_adresse AS (

 SELECT ville, Adresse, COUNT(*) AS nb_habitants

 FROM population_globale

 GROUP BY ville, Adresse

),

conso_personne AS (

 SELECT p.ID_Personne,

 p.CSP AS ID_CSP,

 (CAST(c.NB_KW_Jour AS DECIMAL(18,4)) * 365)

 / e.nb_habitants AS Conso_annuelle_personne

 FROM population_globale p

 JOIN effectif_adresse e

 ON p.ville = e.ville AND p.Adresse = e.Adresse

 JOIN consommation_globale c

 ON p.ville = c.ville AND p.Adresse = c.Adresse_Conso

)

SELECT

 s.ID_CSP,

 AVG(cp.Conso_annuelle_personne) AS Conso_moyenne_annuelle,

 s.Salaire_Moyen

FROM conso_personne cp

JOIN S3_CSP s

 ON cp.ID_CSP = s.ID_CSP

GROUP BY s.ID_CSP, s.Salaire_Moyen;

Remarque : la correspondance des attributs (Nom_Rue/ID_Rue, Code_Postal/ID_Ville et Adresse) est une  hypothese du scenario. Elle doit etre testee dans l ETL et mesuree par les metriques de coherence definies  ci-dessous.

