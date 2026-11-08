1. Contexte et hypotheses de travail

Le schema cible comporte trois relations : Consommation_IRIS_Paris(ID_IRIS,  

Conso_moyenne_annuelle), Consommation_IRIS_Evry(ID_IRIS, Conso_moyenne_annuelle) et  Consommation_CSP(ID_CSP, Conso_moyenne_annuelle, Salaire_Moyen).


Les calculs s’appuient sur quatre sources : S1 (Paris), S2 (Evry), S3 (CSP) et S4 (IRIS). Les expressions ci dessous reposent sur les hypotheses de correspondance retenues par le groupe.



Source

Relation

Attributs utiles

S1 - Paris

Population / Consommation

Adresse, CSP / N, Nom_Rue,  

Code_Postal, NB_KW_Jour

S2 - Evry

Population / Consommation

Adresse, CSP / N, Nom_Rue,  

Code_Postal, NB_KW_Jour

S3 - CSP

CSP

ID_CSP, Salaire_Moyen

S4 - IRIS

IRIS

ID_Rue, ID_Ville, ID_IRIS



Hypotheses de correspondance

Pour les cibles IRIS : Consommation.Nom_Rue est mis en correspondance avec IRIS.ID_Rue, et Consommation.Code_Postal avec IRIS.ID_Ville. Il s agit d une hypothese de mapping necessaire car les  sources ne possedent pas de cle commune explicite.


S1 contient deja les donnees de Paris et S2 celles d Evry : il n est donc pas necessaire de filtrer les  consommations par ville. La ville reste cependant utile dans la correspondance avec S4.  Pour la cible CSP : Population.CSP correspond a S3_CSP.ID_CSP.


Nous supposons que l’attribut Adresse de la table Population correspond à l’attribut ID_Adr de la table Consommation. La jointure entre les deux relations est donc réalisée avec Population.Adresse = Consommation.ID_Adr.


Nous faisons également l’hypothèse que la combinaison (N, Nom_Rue, Code_Postal) est unique et permet d’identifier une adresse de manière non ambiguë dans la table Consommation. Ainsi, une même combinaison (N, Nom_Rue, Code_Postal) doit toujours être associée au même ID_Adr.


Si plusieurs personnes resident a la meme adresse, la consommation du logement est repartie equitablement entre les habitants avant le calcul par CSP.