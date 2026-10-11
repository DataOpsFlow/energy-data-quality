"""
Générateur de données synthétiques pour le projet
« Évaluation et amélioration de la qualité de données de consommation énergétique ».

Produit dans --out (par défaut data/raw) :
  s1_population.csv, s1_consommation.csv   (Paris,  séparateur ';', décimales avec virgule parfois)
  s2_population.csv, s2_consommation.csv   (Évry,   séparateur ',', décimales avec point)
  s3_csp.csv                               (référentiel CSP)
  s4_iris.csv                              (découpage IRIS ; colonne Nom_Rue ajoutée, cf. note)
  _anomalies_log.json                      (vérité terrain : nb d'anomalies injectées)

NOTE : le schéma S4 fourni (ID_Rue, ID_Ville, ID_Iris) ne contient pas de libellé de rue,
or le rapprochement flou se fait sur le nom de rue. On ajoute donc une colonne Nom_Rue à S4.

Usage : python3 generate_data.py --out data/raw --seed 42 --persons 800
"""
import argparse
import csv
import json
import os
import random
import unicodedata
from collections import Counter

# --------------------------------------------------------------------------- #
# Référentiels
# --------------------------------------------------------------------------- #
CITIES = {
    "S1": {
        "ville": "Paris", "insee": "75056", "prefix": "P", "delim": ";", "dec_comma": True,
        "streets": [
            ("rue de la Paix", "75002"), ("avenue des Champs-Élysées", "75008"),
            ("boulevard Saint-Germain", "75006"), ("rue de Rivoli", "75001"),
            ("rue Mouffetard", "75005"), ("boulevard de Belleville", "75020"),
            ("rue Oberkampf", "75011"), ("avenue de Clichy", "75017"),
            ("rue du Faubourg Saint-Antoine",
             "75012"), ("rue de Vaugirard", "75015"),
            ("boulevard Voltaire", "75011"), ("rue Lecourbe", "75015"),
            ("avenue d'Italie", "75013"), ("rue des Martyrs", "75009"),
            ("rue de Belleville", "75019"), ("boulevard de Ménilmontant", "75020"),
            ("rue Saint-Dominique", "75007"), ("avenue du Maine", "75014"),
            ("rue de Charenton", "75012"), ("rue Marcadet", "75018"),
        ],
        "n_iris": 6,
    },
    "S2": {
        "ville": "Évry", "insee": "91228", "prefix": "E", "delim": ",", "dec_comma": False,
        "streets": [
            ("boulevard de France", "91000"), ("rue Montespan", "91000"),
            ("avenue du Lac", "91000"), ("rue des Mazières", "91080"),
            ("boulevard des Champs-Élysées", "91080"), ("rue de l'Aunette", "91000"),
            ("place des Droits de l'Homme",
             "91080"), ("rue du Bois Sauvage", "91000"),
            ("avenue de l'Europe", "91080"), ("rue Jean Moulin", "91000"),
            ("rue de la Pierre Levée", "91000"), ("avenue Charles de Gaulle", "91080"),
        ],
        "n_iris": 4,
    },
}

NOMS = ["Martin", "Bernard", "Dubois", "Thomas", "Robert", "Richard", "Petit", "Durand",
        "Leroy", "Moreau", "Simon", "Laurent", "Lefebvre", "Michel", "Garcia", "David",
        "Bertrand", "Roux", "Vincent", "Fournier", "Morel", "Girard", "André", "Mercier"]
PRENOMS = ["Jean", "Marie", "Pierre", "Sophie", "Lucas", "Camille", "Thomas", "Julie",
           "Nicolas", "Emma", "Antoine", "Léa", "Hugo", "Chloé", "Karim", "Fatima",
           "Mehdi", "Inès", "Paul", "Claire", "Yanis", "Sarah", "Louis", "Anaïs"]

CSP_REF = [  # ID_CSP, Desc, Salaire_Moyen, Salaire_Min, Salaire_Max
    (1, "Agriculteurs exploitants", 1900, 1100, 3200),
    (2, "Artisans, commerçants, chefs d'entreprise", 2600, 1300, 6000),
    (3, "Cadres et professions intellectuelles supérieures", 4200, 2500, 9000),
    (4, "Professions intermédiaires", 2500, 1700, 3800),
    (5, "Employés", 1850, 1250, 2600),
    (6, "Ouvriers", 1900, 1250, 2700),
    (7, "Retraités", 1700, 900, 3500),
    (8, "Autres personnes sans activité professionnelle", 900, 0, 1500),
]

# --------------------------------------------------------------------------- #
# Fonctions de bruit
# --------------------------------------------------------------------------- #


def strip_accents(s):
    return "".join(c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn")


def typo(s, rng):
    if len(s) < 5:
        return s
    i = rng.randrange(1, len(s) - 2)
    op = rng.choice(["del", "swap", "dup", "sub"])
    if op == "del":
        return s[:i] + s[i + 1:]
    if op == "swap":
        return s[:i] + s[i + 1] + s[i] + s[i + 2:]
    if op == "dup":
        return s[:i] + s[i] + s[i:]
    return s[:i] + rng.choice("abcdefghilmnoprstu") + s[i + 1:]


def abbreviate(s):
    for full, ab in [("boulevard", "bd"), ("avenue", "av."), ("rue", "r."), ("place", "pl.")]:
        if s.lower().startswith(full + " "):
            return ab + s[len(full):]
    return s


def mutate_street(name, rng, log, key):
    r = rng.random()
    if r < 0.40:
        return name
    if r < 0.55:
        log[key + "_casse"] += 1
        return name.upper() if rng.random() < 0.5 else name.lower()
    if r < 0.65:
        log[key + "_sans_accent"] += 1
        return strip_accents(name)
    if r < 0.75:
        log[key + "_abreviation"] += 1
        return abbreviate(name)
    if r < 0.95:
        log[key + "_faute_orthographe"] += 1
        return typo(name, rng)
    log[key + "_espaces_parasites"] += 1
    return "  " + name.replace(" ", "  ") + " "


def mutate_cp(cp, rng, log):
    r = rng.random()
    if r < 0.85:
        return cp
    if r < 0.90:
        log["cp_espace"] += 1
        return cp[:2] + " " + cp[2:]
    if r < 0.93:
        log["cp_tronque"] += 1
        return cp[:4]
    if r < 0.96:
        log["cp_flottant"] += 1
        return cp + ".0"
    log["cp_manquant"] += 1
    return None


def format_address(n, street, cp, ville, rng, log):
    num = str(n)
    if rng.random() < 0.08:
        num += rng.choice(["bis", " bis", "B", "ter"])
    fmts = [
        "{n} {rue}, {cp} {ville}",
        "{n}, {rue} {cp} {ville}",
        "{n} {rue} - {cp} {ville}",
        "{rue} {n}, {cp} {ville}",
        "{n} {rue} {cp}",
        "{n} {rue}, {ville}",
    ]
    idx = rng.choices(range(len(fmts)), weights=[35, 20, 15, 10, 10, 10])[0]
    log["adresse_format_%d" % idx] += 1
    if idx == 5:
        log["adresse_sans_cp"] += 1
    v = rng.choice([ville, ville.upper(), ville.lower(), strip_accents(ville)])
    return fmts[idx].format(n=num, rue=street, cp=cp, ville=v)


def kw_value(rng, log):
    """Retourne (valeur_brute, est_valide)."""
    base = max(1.5, rng.gauss(14, 4.5))
    r = rng.random()
    if r < 0.02:
        log["conso_negative"] += 1
        return -round(base, 1)
    if r < 0.035:
        log["conso_aberrante"] += 1
        return rng.choice([round(base * 50, 1), 9999, 25000])
    if r < 0.055:
        log["conso_manquante"] += 1
        return None
    if r < 0.065:
        log["conso_texte"] += 1
        return rng.choice(["N/A", "inconnu", "-"])
    if r < 0.070:
        log["conso_zero"] += 1
        return 0
    return round(base, 1)


def fmt_num(v, dec_comma):
    if v is None:
        return ""
    if isinstance(v, str):
        return v
    s = str(v)
    return s.replace(".", ",") if dec_comma else s


# --------------------------------------------------------------------------- #
# Génération d'une source (ville)
# --------------------------------------------------------------------------- #
def build_source(src, cfg, rng, n_persons, addr_per_street, log):
    ville = cfg["ville"]
    # --- référentiel rues / IRIS (vérité terrain)
    iris_ids = [f"{cfg['insee']}{k:04d}" for k in range(
        101, 101 + cfg["n_iris"])]
    streets = []
    for i, (name, cp) in enumerate(cfg["streets"], 1):
        streets.append({
            "id_rue": f"{cfg['prefix']}R{i:03d}", "name": name, "cp": cp,
            "iris": rng.choice(iris_ids),
        })
    iris_rows = [[s["id_rue"], cfg["insee"], s["iris"], s["name"]]
                 for s in streets]

    # --- pool d'adresses
    addresses = []
    aid = 0
    for s in streets:
        for n in rng.sample(range(1, 80), addr_per_street):
            aid += 1
            addresses.append(
                {"id": f"{cfg['prefix']}A{aid:05d}", "n": n, "street": s})

    # --- Consommation
    conso = []
    for a in addresses:
        s = a["street"]
        rue = mutate_street(s["name"], rng, log, "conso_rue")
        cp = mutate_cp(s["cp"], rng, log)
        n = a["n"] if rng.random() > 0.02 else None
        if n is None:
            log["conso_numero_manquant"] += 1
        conso.append([a["id"], n, rue, cp, fmt_num(
            kw_value(rng, log), cfg["dec_comma"])])
    # doublons (ID_Adr identique)
    for row in rng.sample(conso, int(0.03 * len(conso))):
        log["conso_doublon_exact"] += 1
        conso.append(list(row))
    for row in rng.sample(conso, int(0.02 * len(conso))):
        log["conso_doublon_conflit"] += 1   # même ID_Adr, valeur différente
        dup = list(row)
        dup[4] = fmt_num(round(rng.uniform(5, 25), 1), cfg["dec_comma"])
        conso.append(dup)
    rng.shuffle(conso)

    # --- Population
    pop = []
    for i in range(1, n_persons + 1):
        a = rng.choice(addresses)
        s = a["street"]
        rue = mutate_street(s["name"], rng, log, "pop_rue")
        adresse = format_address(a["n"], rue, s["cp"], ville, rng, log)
        nom, prenom = rng.choice(NOMS), rng.choice(PRENOMS)
        csp = rng.choices([c[0] for c in CSP_REF], weights=[
                          2, 8, 15, 20, 25, 15, 12, 3])[0]
        r = rng.random()
        if r < 0.03:
            log["pop_csp_manquante"] += 1
            csp = None
        elif r < 0.04:
            log["pop_csp_invalide"] += 1
            csp = 99
        elif r < 0.05:
            log["pop_csp_espaces"] += 1
            csp = f" {csp} "
        if rng.random() < 0.02:
            log["pop_nom_manquant"] += 1
            nom = None
        if rng.random() < 0.02:
            log["pop_prenom_manquant"] += 1
            prenom = None
        if rng.random() < 0.015:
            log["pop_adresse_manquante"] += 1
            adresse = None
        if nom and rng.random() < 0.15:
            nom = rng.choice([nom.upper(), nom.lower()])
            log["pop_nom_casse"] += 1
        pop.append([f"{cfg['prefix']}{i:05d}", nom, prenom, adresse, csp])
    # doublons exacts et quasi-doublons (autre ID, casse/accents différents)
    nxt = n_persons + 1
    for row in rng.sample(pop, int(0.03 * len(pop))):
        log["pop_doublon_exact"] += 1
        pop.append(list(row))
    for row in rng.sample(pop, int(0.03 * len(pop))):
        log["pop_quasi_doublon"] += 1
        d = list(row)
        d[0] = f"{cfg['prefix']}{nxt:05d}"
        nxt += 1
        if d[1]:
            d[1] = strip_accents(d[1]).upper()
        if d[2]:
            d[2] = strip_accents(d[2]).lower()
        pop.append(d)
    rng.shuffle(pop)
    return pop, conso, iris_rows


# --------------------------------------------------------------------------- #
def write_csv(path, header, rows, delim):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter=delim, quoting=csv.QUOTE_MINIMAL)
        w.writerow(header)
        for r in rows:
            w.writerow(["" if v is None else v for v in r])


def build_csp(rng, log):
    rows = [list(r) for r in CSP_REF]
    # anomalies : Salaire_Min > Salaire_Max, valeur manquante, doublon, casse
    rows[4][3], rows[4][4] = rows[4][4], rows[4][3]
    log["csp_min_sup_max"] += 1
    rows[6][2] = None
    log["csp_salaire_moyen_manquant"] += 1
    rows[1][1] = rows[1][1].upper()
    log["csp_desc_casse"] += 1
    rows.append(list(rows[2]))
    log["csp_doublon_exact"] += 1
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--persons", type=int, default=800,
                    help="personnes par ville")
    ap.add_argument("--addr-per-street", type=int, default=10)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    os.makedirs(args.out, exist_ok=True)
    full_log = {}

    all_iris = []
    for src, cfg in CITIES.items():
        log = Counter()
        pop, conso, iris = build_source(
            src, cfg, rng, args.persons, args.addr_per_street, log)
        s = src.lower()
        write_csv(f"{args.out}/{s}_population.csv",
                  ["ID_Personne", "Nom", "Prénom", "Adresse", "CSP"], pop, cfg["delim"])
        write_csv(f"{args.out}/{s}_consommation.csv",
                  ["ID_Adr", "N", "Nom_Rue", "Code_Postal", "NB_KW_Jour"], conso, cfg["delim"])
        all_iris += iris
        log["lignes_population"] = len(pop)
        log["lignes_consommation"] = len(conso)
        full_log[src] = dict(sorted(log.items()))

    # S4 : doublons / valeur manquante
    for row in rng.sample(all_iris, 2):
        all_iris.append(list(row))
    all_iris[rng.randrange(len(all_iris))][2] = None
    write_csv(f"{args.out}/s4_iris.csv",
              ["ID_Rue", "ID_Ville", "ID_Iris", "Nom_Rue"], all_iris, ";")

    log = Counter()
    write_csv(f"{args.out}/s3_csp.csv",
              ["ID_CSP", "Desc", "Salaire_Moyen", "Salaire_Min", "Salaire_Max"],
              build_csp(rng, log), ";")
    full_log["S3"] = dict(log)
    full_log["S4"] = {"doublons": 2, "iris_manquant": 1}

    with open(f"{args.out}/_anomalies_log.json", "w", encoding="utf-8") as f:
        json.dump(full_log, f, indent=2, ensure_ascii=False)
    print(f"OK -> {args.out}")
    for k, v in full_log.items():
        print(k, {a: b for a, b in v.items() if a.startswith("lignes")})


if __name__ == "__main__":
    main()
