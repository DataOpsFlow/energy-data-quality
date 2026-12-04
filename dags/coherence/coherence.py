"""Pure-Python implementation of the nine coherence evaluations.

The module deliberately has no Airflow or database dependency, so rules can be
unit-tested independently from DAG scheduling and CSV persistence.
"""

from __future__ import annotations

import re
import unicodedata
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from lib.csv_utils import read_csv_rows
from lib.paths import STAGING_DIR

FACTOR = "Coherence"

# Exact business mapping agreed for the Paris population source.
PARIS_CSP_MAPPING = {
    "cadre": 3,
    "cadres et professions intellectuelles superieures": 3,
    "employe": 5,
    "professions intermediaires": 4,
    "ouvrier": 6,
    "commercant / artisan": 2,
    "agriculteur": 1,
}

# These categories are deliberate exclusions from the CSP target. They are
# not official CSP IDs and must never be assigned invented identifiers.
PARIS_CSP_EXPECTED_EXCLUSIONS = {
    "etudiant",
    "etudiante",
    "retraite",
    "retraitee",
}

EVRY_STREET_PREFIXES = (
    "RUE", "PLACE", "SQUARE", "BOULEVARD", "BD", "ALLEE", "AVENUE",
    "AV", "IMPASSE", "CHEMIN", "PASSAGE", "QUAI", "COURS",
    "ESPLANADE", "PARVIS", "SENTIER", "VOIE",
)
EVRY_PREFIX_PATTERN = re.compile(
    r"^(?:" + "|".join(re.escape(value) for value in EVRY_STREET_PREFIXES)
    + r")\s+",
    flags=re.IGNORECASE,
)


def is_missing(value: Any) -> bool:
    if value is None:
        return True
    return str(value).strip().casefold() in {"", "null", "none", "nan", "n/a", "na"}


def strip_accents(value: Any) -> str:
    text = "" if value is None else str(value)
    return "".join(
        char for char in unicodedata.normalize("NFKD", text)
        if not unicodedata.combining(char)
    )


def normalize_text(value: Any) -> str:
    """Accent-insensitive, case-insensitive, whitespace-normalised text."""
    text = strip_accents(value).casefold().strip()
    return re.sub(r"\s+", " ", text)


def normalize_evry_street(value: Any) -> str:
    """Normalise an Évry street name and remove a known leading street type."""
    text = strip_accents(value).upper().strip()
    text = re.sub(r"\s+", " ", text)
    text = EVRY_PREFIX_PATTERN.sub("", text)
    return normalize_text(text)


def parse_decimal(value: Any) -> Decimal | None:
    """Parse French-formatted numeric values without guessing at bad values."""
    if is_missing(value):
        return None
    text = str(value).strip().replace("\u00a0", "").replace("\u202f", "")
    text = re.sub(r"\s+", "", text)
    if "," in text and "." in text:
        # In a value such as 1.234,56, the final comma is the decimal separator.
        text = text.replace(".", "").replace(",", ".")
    elif "," in text:
        text = text.replace(",", ".")
    try:
        return Decimal(text)
    except (InvalidOperation, ValueError):
        return None


def parse_integer(value: Any) -> int | None:
    number = parse_decimal(value)
    if number is None or number != number.to_integral_value():
        return None
    return int(number)


def _get(row: dict[str, Any], *names: str) -> Any:
    """Case-insensitive column lookup, supporting the known salary typo."""
    indexed = {str(key).strip().casefold(): value for key, value in row.items()}
    for name in names:
        if name.casefold() in indexed:
            return indexed[name.casefold()]
    return None


def _build_result(
    *,
    total: int,
    conformes: int,
    details: list[str] | None = None,
) -> dict[str, Any]:
    if total == 0:
        resultat = None
        statut = "WARN"
        message_parts = ["Aucune ligne éligible pour cette évaluation."]
    else:
        resultat = round((conformes / total) * 100, 4)
        statut = "OK" if conformes == total else "WARN"
        message_parts = [f"{conformes}/{total} valeur(s) conforme(s)."]
    if details:
        message_parts.extend(details)
    return {
        "total_lignes": total,
        "total_conformes": conformes,
        "resultat": resultat,
        "statut": statut,
        "message": " ".join(message_parts),
    }


REQUIRED_COLUMNS = {
    "consommation_paris": {"ID_Adr", "N", "Nom_Rue", "Code_Postal", "NB_KW_Jour"},
    "consommation_evry": {"Code_Postal", "Nom_Rue"},
    "population_paris": {"CSP"},
    "population_evry": {"CSP"},
    "csp": {"ID_CSP", "Desc", "Salaire_Min", "Salaire_Max"},
    "iris": {"ID_Rue", "ID_Ville", "ID_IRIS"},
}


def _read_table(table: str, staging_dir: str | Path = STAGING_DIR) -> list[dict[str, str]]:
    path = Path(staging_dir) / f"{table}.csv"
    fieldnames, rows = read_csv_rows(path)
    present = set(fieldnames)
    required = REQUIRED_COLUMNS.get(table, set())
    missing = sorted(required - present)
    if table == "csp" and not ({"Salaire_Moyen", "Salair_Moyen"} & present):
        missing.append("Salaire_Moyen (ou ancien nom Salair_Moyen)")
    if missing:
        raise ValueError(f"Schéma invalide pour {table}: colonnes absentes {missing}")
    return rows


def load_rule_tables(rule: dict[str, Any], staging_dir: str | Path = STAGING_DIR):
    """Load only the source and optional reference needed by a rule."""
    names = [rule["source"]]
    if rule.get("ref_source") and rule["ref_source"] not in names:
        names.append(rule["ref_source"])
    return {name: _read_table(name, staging_dir) for name in names}


def load_coherence_tables(
    staging_dir: str | Path = STAGING_DIR,
) -> dict[str, list[dict[str, str]]]:
    """Load and validate every table used by the coherence checks."""
    return {
        name: _read_table(name, staging_dir)
        for name in REQUIRED_COLUMNS
    }


def _eligible_values(rows: list[dict[str, Any]], attribute: str):
    values = []
    missing = 0
    for row in rows:
        value = _get(row, attribute)
        if is_missing(value):
            missing += 1
        else:
            values.append(value)
    return values, missing


def evaluate_positivity(tables: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    rows = tables["consommation_paris"]
    values, missing = _eligible_values(rows, "NB_KW_Jour")
    conformes = sum(
        1 for value in values
        if (number := parse_decimal(value)) is not None and number >= 0
    )
    invalid_numeric = sum(1 for value in values if parse_decimal(value) is None)
    details = [f"Valeurs manquantes ignorées : {missing}."]
    if invalid_numeric:
        details.append(f"Valeurs non numériques : {invalid_numeric}.")
    return _build_result(total=len(values), conformes=conformes, details=details)


def evaluate_postal_code(
    rows: list[dict[str, Any]], attribute: str, pattern: re.Pattern[str]
) -> dict[str, Any]:
    values, missing = _eligible_values(rows, attribute)
    conformes = sum(1 for value in values if pattern.fullmatch(str(value).strip()))
    invalid = len(values) - conformes
    details = [f"Codes postaux manquants ignorés : {missing}."]
    if invalid:
        details.append(f"Codes postaux non conformes : {invalid}.")
    return _build_result(total=len(values), conformes=conformes, details=details)


def evaluate_salary_hierarchy(rows: list[dict[str, Any]]) -> dict[str, Any]:
    total = 0
    conformes = 0
    missing_mean_csp6 = 0
    missing_mean_other = 0
    invalid_bounds = 0

    for row in rows:
        csp_id = parse_integer(_get(row, "ID_CSP"))
        mean_raw = _get(row, "Salaire_Moyen", "Salair_Moyen")
        min_raw = _get(row, "Salaire_Min")
        max_raw = _get(row, "Salaire_Max")
        mean_missing = is_missing(mean_raw)

        # A missing mean for CSP 6 is an explicitly accepted project exception.
        if mean_missing and csp_id == 6:
            total += 1
            conformes += 1
            missing_mean_csp6 += 1
            continue

        total += 1
        if mean_missing:
            missing_mean_other += 1
            continue

        mean_value = parse_decimal(mean_raw)
        min_value = parse_decimal(min_raw)
        max_value = parse_decimal(max_raw)
        if mean_value is None or min_value is None or max_value is None:
            invalid_bounds += 1
            continue
        if min_value <= mean_value <= max_value:
            conformes += 1

    details = [
        f"Salaire moyen manquant accepté pour CSP 6 : {missing_mean_csp6}.",
        f"Salaire moyen manquant hors CSP 6 : {missing_mean_other}.",
    ]
    if invalid_bounds:
        details.append(f"Valeurs salariales absentes ou non numériques : {invalid_bounds}.")
    return _build_result(total=total, conformes=conformes, details=details)


def evaluate_paris_address_id(rows: list[dict[str, Any]]) -> dict[str, Any]:
    total = 0
    conformes = 0
    ignored_missing = 0

    for row in rows:
        address_id = _get(row, "ID_Adr")
        number = _get(row, "N")
        street = _get(row, "Nom_Rue")
        if any(is_missing(value) for value in (address_id, number, street)):
            ignored_missing += 1
            continue

        street_text = strip_accents(street).strip()
        first_char = street_text[:1].upper()
        expected_prefix = f"{str(number).strip()}{first_char}"
        # Preserve the original rule: one optional letter suffix only.
        pattern = re.compile(r"^" + re.escape(expected_prefix) + r"[A-Za-z]?$", re.IGNORECASE)
        total += 1
        if pattern.fullmatch(str(address_id).strip()):
            conformes += 1

    return _build_result(
        total=total,
        conformes=conformes,
        details=[f"Lignes ignorées car une composante est manquante : {ignored_missing}."],
    )


def evaluate_evry_population_csp(
    population_rows: list[dict[str, Any]], csp_rows: list[dict[str, Any]]
) -> dict[str, Any]:
    valid_ids = {
        value for row in csp_rows
        if (value := parse_integer(_get(row, "ID_CSP"))) is not None
    }
    values, missing = _eligible_values(population_rows, "CSP")
    conformes = 0
    invalid_numeric = 0
    for value in values:
        csp_id = parse_integer(value)
        if csp_id is None:
            invalid_numeric += 1
        elif csp_id in valid_ids:
            conformes += 1
    return _build_result(
        total=len(values),
        conformes=conformes,
        details=[
            f"Valeurs CSP manquantes ignorées : {missing}.",
            f"Valeurs CSP non numériques : {invalid_numeric}.",
        ],
    )


def _build_iris_index(
    iris_rows: list[dict[str, Any]], city: str, *, evry_normalization: bool
) -> dict[str, set[str]]:
    index: dict[str, set[str]] = {}
    target_city = normalize_text(city)
    for row in iris_rows:
        if normalize_text(_get(row, "ID_Ville")) != target_city:
            continue
        street = _get(row, "ID_Rue")
        iris_id = _get(row, "ID_IRIS")
        if is_missing(street) or is_missing(iris_id):
            continue
        key = normalize_evry_street(street) if evry_normalization else normalize_text(street)
        if key:
            index.setdefault(key, set()).add(str(iris_id).strip())
    return index


def evaluate_consumption_iris(
    consumption_rows: list[dict[str, Any]],
    iris_rows: list[dict[str, Any]],
    *,
    city: str,
    evry_normalization: bool,
) -> dict[str, Any]:
    index = _build_iris_index(iris_rows, city, evry_normalization=evry_normalization)
    total = 0
    unique_matches = 0
    no_match = 0
    ambiguous = 0
    missing_street = 0

    for row in consumption_rows:
        street = _get(row, "Nom_Rue")
        if is_missing(street):
            missing_street += 1
            continue
        total += 1
        key = normalize_evry_street(street) if evry_normalization else normalize_text(street)
        matches = index.get(key, set())
        if len(matches) == 1:
            unique_matches += 1
        elif len(matches) == 0:
            no_match += 1
        else:
            ambiguous += 1

    details = [
        f"Correspondances IRIS uniques : {unique_matches}.",
        f"Rues sans correspondance : {no_match}.",
        f"Rues avec correspondance ambiguë : {ambiguous}.",
        f"Noms de rue manquants ignorés : {missing_street}.",
    ]
    return _build_result(total=total, conformes=unique_matches, details=details)


def evaluate_paris_population_csp(
    population_rows: list[dict[str, Any]], csp_rows: list[dict[str, Any]]
) -> dict[str, Any]:
    valid_ids = {
        value for row in csp_rows
        if (value := parse_integer(_get(row, "ID_CSP"))) is not None
    }
    total = 0
    conformes = 0
    expected_exclusions = 0
    missing_labels = 0
    unmapped_labels: set[str] = set()

    for row in population_rows:
        raw_label = _get(row, "CSP")
        if is_missing(raw_label):
            missing_labels += 1
            continue
        label = normalize_text(raw_label)
        if label in PARIS_CSP_EXPECTED_EXCLUSIONS:
            expected_exclusions += 1
            continue

        total += 1
        mapped_id = PARIS_CSP_MAPPING.get(label)
        if mapped_id is not None and mapped_id in valid_ids:
            conformes += 1
        else:
            unmapped_labels.add(str(raw_label).strip())

    details = [
        f"Exclusions métier attendues (Étudiant/Retraitée) : {expected_exclusions}.",
        f"Libellés CSP manquants ignorés : {missing_labels}.",
    ]
    if unmapped_labels:
        details.append("Libellés non mappés : " + ", ".join(sorted(unmapped_labels)) + ".")
    return _build_result(total=total, conformes=conformes, details=details)


RULES: list[dict[str, Any]] = [
    {
        "metrique": "Positivité_Energie_Paris",
        "source": "consommation_paris", "attribut": "NB_KW_Jour",
        "ref_source": None, "ref_attribut": None,
        "evaluator": "positivity",
    },
    {
        "metrique": "Format_Code_Postal_Paris",
        "source": "consommation_paris", "attribut": "Code_Postal",
        "ref_source": None, "ref_attribut": None,
        "evaluator": "postal_paris",
    },
    {
        "metrique": "Format_Code_Postal_Evry",
        "source": "consommation_evry", "attribut": "Code_Postal",
        "ref_source": None, "ref_attribut": None,
        "evaluator": "postal_evry",
    },
    {
        "metrique": "Hierarchie_Salaires_CSP",
        "source": "csp", "attribut": "Salair_Moyen",
        "ref_source": None, "ref_attribut": None,
        "evaluator": "salary_hierarchy",
    },
    {
        "metrique": "Logique_ID_Adr_Paris",
        "source": "consommation_paris", "attribut": "ID_Adr",
        "ref_source": None, "ref_attribut": None,
        "evaluator": "paris_address_id",
    },
    {
        "metrique": "Integrite_population_evry_Vers_CSP",
        "source": "population_evry", "attribut": "CSP",
        "ref_source": "csp", "ref_attribut": "ID_CSP",
        "evaluator": "evry_population_csp",
    },
    {
        "metrique": "Integrite_Conso_Paris_Vers_IRIS",
        "source": "consommation_paris", "attribut": "Nom_Rue",
        "ref_source": "iris", "ref_attribut": "ID_Rue",
        "evaluator": "paris_consumption_iris",
    },
    {
        "metrique": "Integrite_population_paris_Vers_CSP",
        "source": "population_paris", "attribut": "CSP",
        "ref_source": "csp", "ref_attribut": "Desc",
        "evaluator": "paris_population_csp",
    },
    {
        "metrique": "Integrite_Conso_Evry_Vers_IRIS",
        "source": "consommation_evry", "attribut": "Nom_Rue",
        "ref_source": "iris", "ref_attribut": "ID_Rue",
        "evaluator": "evry_consumption_iris",
    },
]


def evaluate_rule(rule: dict[str, Any], tables: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    """Dispatch one configured rule and return its counts, status and message."""
    evaluator = rule["evaluator"]
    source_rows = tables[rule["source"]]

    if evaluator == "positivity":
        result = evaluate_positivity(tables)
    elif evaluator == "postal_paris":
        result = evaluate_postal_code(source_rows, "Code_Postal", re.compile(r"75[0-9]{3}"))
    elif evaluator == "postal_evry":
        result = evaluate_postal_code(source_rows, "Code_Postal", re.compile(r"91[0-9]{3}"))
    elif evaluator == "salary_hierarchy":
        result = evaluate_salary_hierarchy(source_rows)
    elif evaluator == "paris_address_id":
        result = evaluate_paris_address_id(source_rows)
    elif evaluator == "evry_population_csp":
        result = evaluate_evry_population_csp(source_rows, tables["csp"])
    elif evaluator == "paris_consumption_iris":
        result = evaluate_consumption_iris(
            source_rows, tables["iris"], city="Paris", evry_normalization=False
        )
    elif evaluator == "paris_population_csp":
        result = evaluate_paris_population_csp(source_rows, tables["csp"])
    elif evaluator == "evry_consumption_iris":
        result = evaluate_consumption_iris(
            source_rows, tables["iris"], city="Evry-Courcouronnes", evry_normalization=True
        )
    else:
        raise ValueError(f"Évaluateur inconnu : {evaluator}")
    return result


def split_rows_by_coherence(
    table: str,
    tables: dict[str, list[dict[str, Any]]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Partition a source table into accepted rows and rows with rejection reasons.

    Missing values that the corresponding evaluation deliberately ignores stay
    in the accepted output. No source values are silently corrected or removed.
    """
    if table not in REQUIRED_COLUMNS:
        raise ValueError(f"Table de cohérence inconnue : {table}")

    csp_ids = {
        value for row in tables["csp"]
        if (value := parse_integer(_get(row, "ID_CSP"))) is not None
    }
    paris_iris = _build_iris_index(
        tables["iris"], "Paris", evry_normalization=False)
    evry_iris = _build_iris_index(
        tables["iris"], "Evry-Courcouronnes", evry_normalization=True)

    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for row in tables[table]:
        reasons = _row_rejection_reasons(
            table, row, csp_ids, paris_iris, evry_iris)
        if reasons:
            rejected.append({**row, "rejection_reasons": "; ".join(reasons)})
        else:
            accepted.append(dict(row))
    return accepted, rejected


def _row_rejection_reasons(
    table: str,
    row: dict[str, Any],
    csp_ids: set[int],
    paris_iris: dict[str, set[str]],
    evry_iris: dict[str, set[str]],
) -> list[str]:
    reasons = []

    if table == "consommation_paris":
        energy = _get(row, "NB_KW_Jour")
        if not is_missing(energy):
            number = parse_decimal(energy)
            if number is None or number < 0:
                reasons.append("NB_KW_Jour doit être un nombre positif ou nul")

        postal_code = _get(row, "Code_Postal")
        if not is_missing(postal_code) and not re.fullmatch(
            r"75[0-9]{3}", str(postal_code).strip()
        ):
            reasons.append("Code_Postal invalide pour Paris")

        address_id = _get(row, "ID_Adr")
        number = _get(row, "N")
        street = _get(row, "Nom_Rue")
        if not any(is_missing(value) for value in (address_id, number, street)):
            expected_prefix = (
                f"{str(number).strip()}"
                f"{strip_accents(street).strip()[:1].upper()}"
            )
            if not re.fullmatch(
                re.escape(expected_prefix) + r"[A-Za-z]?",
                str(address_id).strip(),
                flags=re.IGNORECASE,
            ):
                reasons.append("ID_Adr incohérent avec N et Nom_Rue")

        if not is_missing(street):
            key = normalize_text(street)
            matches = paris_iris.get(key, set())
            if len(matches) == 0:
                reasons.append("Nom_Rue absent du référentiel IRIS de Paris")
            elif len(matches) > 1:
                reasons.append("Nom_Rue correspond à plusieurs IRIS de Paris")

    elif table == "consommation_evry":
        postal_code = _get(row, "Code_Postal")
        if not is_missing(postal_code) and not re.fullmatch(
            r"91[0-9]{3}", str(postal_code).strip()
        ):
            reasons.append("Code_Postal invalide pour Évry")

        street = _get(row, "Nom_Rue")
        if not is_missing(street):
            key = normalize_evry_street(street)
            matches = evry_iris.get(key, set())
            if len(matches) == 0:
                reasons.append("Nom_Rue absent du référentiel IRIS d'Évry")
            elif len(matches) > 1:
                reasons.append("Nom_Rue correspond à plusieurs IRIS d'Évry")

    elif table == "csp":
        csp_id = parse_integer(_get(row, "ID_CSP"))
        mean = _get(row, "Salaire_Moyen", "Salair_Moyen")
        if is_missing(mean) and csp_id == 6:
            return reasons
        minimum = parse_decimal(_get(row, "Salaire_Min"))
        mean_value = parse_decimal(mean)
        maximum = parse_decimal(_get(row, "Salaire_Max"))
        if (
            is_missing(mean)
            or minimum is None
            or mean_value is None
            or maximum is None
            or not minimum <= mean_value <= maximum
        ):
            reasons.append("Salaire_Moyen doit être compris entre Salaire_Min et Salaire_Max")

    elif table == "population_evry":
        csp = _get(row, "CSP")
        if not is_missing(csp):
            csp_id = parse_integer(csp)
            if csp_id is None:
                reasons.append("CSP doit être un identifiant numérique")
            elif csp_id not in csp_ids:
                reasons.append("CSP absent du référentiel")

    elif table == "population_paris":
        csp = _get(row, "CSP")
        if not is_missing(csp):
            label = normalize_text(csp)
            if label not in PARIS_CSP_EXPECTED_EXCLUSIONS:
                mapped_id = PARIS_CSP_MAPPING.get(label)
                if mapped_id is None or mapped_id not in csp_ids:
                    reasons.append("Libellé CSP absent du référentiel")

    return reasons
