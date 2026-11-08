## Mon extra analyse
- Nom de la colonne NB_KW_Jour --> KW/jour --> KWh/jour
- NB_KW_Jour pour feuille Consommation_Paris ne serait pas NB_W_Jour (Watts)
- **On manipule des KWh et non des KW**

## Notions énergie
- Voir l'image : ![Les consommations usuelles des logements](Consommation_logements.jpeg)
### kW vs kWh
Seul le kW est une unité de puissance. Le kWh est une unité d'énergie.

| | kW (kilowatt) | kWh (kilowattheure) |
|---|---|---|
| Grandeur | Puissance | Énergie (consommation) |
| Ce qu'il mesure | La vitesse à laquelle on consomme | La quantité totale consommée |
| Question à laquelle il répond | « Combien l'appareil tire-t-il en ce moment ? » | « Combien ai-je consommé sur une période ? » |
| Où on le trouve | Étiquette des appareils, puissance du compteur (kVA) | Facture d'électricité, relevé du compteur |
| Analogie | Débit d'un robinet (litres/minute) | Volume d'eau dans la baignoire (litres) |

## Règle de conversion
- **E (kWh) = P (kW) × t (h)** : une puissance ne devient une énergie qu'en la multipliant par une durée
  - ex. radiateur de 2 kW pendant 3 h → 2 × 3 = 6 kWh
  - réciproquement, puissance moyenne P (kW) = E (kWh) / t (h) → 12 kWh sur 24 h = 0,5 kW
- Wh → kWh : ÷ 1 000
- kW moyen sur une journée → kWh/jour : × 24
- kWh/jour → kWh/an : × 365

### Application à NB_KW_Jour
| Lecture | Calcul | Exemple | Résultat | Verdict |
|---|---|---|---|---|
| Evry en kWh/jour | tel quel | 12,58 | 12,58 kWh/j | ✅ plausible |
| Evry en kW moyens | × 24 | 12,58 × 24 | 301,9 kWh/j | ❌ trop élevé |
| Paris en kWh/jour | tel quel | 19 403,56 | 19 403 kWh/j | ❌ impossible |
| Paris en W moyens | ÷ 1 000 × 24 | 19,40 kW × 24 | 465,7 kWh/j | ❌ impossible |
| **Paris en Wh/jour** | **÷ 1 000** | 19 403,56 Wh | **19,40 kWh/j** | ✅ plausible |

- Paris est donc en **Wh/jour** (énergie) et non en W (puissance) → la colonne serait « NB_Wh_Jour »
- **Conso_Annuelle_kWh = NB_KW_Jour × facteur × 365** avec facteur = 0,001 (Paris) et 1 (Evry)
  - ex. 20AG : 19 403,56 × 0,001 × 365 = 7 082,3 kWh/an
