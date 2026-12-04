"""Deterministic matching rules for the three inter-source relationships."""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path
from typing import Any

from coherence.coherence import (
    PARIS_CSP_EXPECTED_EXCLUSIONS,
    PARIS_CSP_MAPPING,
    is_missing,
    normalize_evry_street,
    normalize_text,
    parse_integer,
)
from coherence.coherence_config import (
    COHERENCE_THRESHOLD,
    PARIS_IRIS_POSTAL_CODES,
)
from lib.csv_utils import read_csv_rows

_ADDRESS_PATTERN = re.compile(
    r"^\s*(?:(?P<city>[^,]+?)\s*,\s*)?"
    r"(?:(?P<postal>\d{5})\s*,\s*)?"
    r"(?P<number>\d+)\s*(?P<suffix>bis|ter|quater)?\s+"
    r"(?P<street>.+?)\s*$",
    re.IGNORECASE,
)

_MAPPING_FIELDS = {
    "consommation_iris": [
        "run_id", "timestamp", "relationship", "city", "source_table",
        "source_row_id", "source_record_id", "reference_table",
        "reference_row_id", "reference_record_id", "source_street_raw",
        "reference_street_raw", "source_postal_raw",
        "source_postal_normalized", "street_key", "initial_candidate_count",
        "candidate_count", "candidate_ids", "matching_rule", "status", "reason",
    ],
    "population_consommation": [
        "run_id", "timestamp", "relationship", "city", "source_table",
        "source_row_id", "source_record_id", "reference_table",
        "reference_row_id", "reference_record_id", "address_raw",
        "address_city", "address_postal", "address_number", "address_suffix",
        "address_street_raw", "address_street_key", "initial_candidate_count",
        "candidate_count", "candidate_ids", "matching_rule", "status", "reason",
        "inhabitants_at_address", "allocation_coefficient",
    ],
    "population_csp": [
        "run_id", "timestamp", "relationship", "city", "source_table",
        "source_row_id", "source_record_id", "reference_table",
        "reference_row_id", "reference_record_id", "csp_raw",
        "csp_normalized", "candidate_count", "matching_rule", "status", "reason",
    ],
}

_METRIC_FIELDS = [
    "run_id", "timestamp", "relationship", "city", "records_controlled",
    "valid_correspondences", "unmatched_records", "ambiguous_records",
    "missing_required_values", "outside_reference_records",
    "coherence_rate", "threshold", "evaluation_status",
]


def mapping_fields(relationship: str) -> list[str]:
    return list(_MAPPING_FIELDS[relationship])


def metric_fields() -> list[str]:
    return list(_METRIC_FIELDS)


def read_table(prepared_dir: str | Path, table: str) -> list[dict[str, str | None]]:
    _, rows = read_csv_rows(Path(prepared_dir) / f"{table}.csv")
    return rows


def _row_id(table: str, index: int) -> str:
    return f"{table}:{index + 2}"


def _city_key(value: Any) -> str:
    return normalize_text(value).replace("-", " ").replace(" ", "")


def normalize_postal_code(value: Any) -> str:
    """Normalise comparison-only postal codes such as the source value 750050."""
    if is_missing(value):
        return ""
    text = str(value).strip()
    if re.fullmatch(r"\d+\.0+", text):
        text = text.split(".", 1)[0]
    digits = re.sub(r"\D", "", text)
    if len(digits) == 6 and digits.startswith("75") and digits.endswith("0"):
        return digits[:5]
    return digits


def _normalise_street(value: Any) -> str:
    return normalize_evry_street(value)


def _ref_city(row: dict[str, Any]) -> str:
    return _city_key(row.get("ID_Ville"))


def _ref_postal_code(row: dict[str, Any]) -> str:
    iris_id = normalize_text(row.get("ID_IRIS")).upper()
    postal = PARIS_IRIS_POSTAL_CODES.get(iris_id)
    return normalize_postal_code(postal)


def _metric_row(
    *,
    run_id: str,
    timestamp: str,
    relationship: str,
    city: str,
    mappings: list[dict[str, Any]],
) -> dict[str, Any]:
    statuses = [str(row["status"]) for row in mappings]
    counts = Counter(statuses)
    total = len(mappings)
    valid = counts["MATCH_UNIQUE"]
    rate = (valid / total * 100) if total else 0.0
    missing = sum(
        count for status, count in counts.items()
        if status in {
            "ADRESSE_MANQUANTE",
            "VALEUR_REQUISE_MANQUANTE",
            "CSP_MANQUANTE",
        }
    )
    outside = counts["CSP_HORS_REFERENTIEL"]
    unmatched = counts["SANS_CORRESPONDANCE"] + counts["CSP_ID_INVALIDE"]
    ambiguous = counts["CORRESPONDANCE_AMBIGUE"]
    return {
        "run_id": run_id,
        "timestamp": timestamp,
        "relationship": relationship,
        "city": city,
        "records_controlled": total,
        "valid_correspondences": valid,
        "unmatched_records": unmatched,
        "ambiguous_records": ambiguous,
        "missing_required_values": missing,
        "outside_reference_records": outside,
        "coherence_rate": round(rate, 4),
        "threshold": COHERENCE_THRESHOLD,
        "evaluation_status": "OK" if rate >= COHERENCE_THRESHOLD else "WARN",
    }


def _candidate_ids(
    candidates: list[tuple[int, dict[str, Any]]], identifier: str
) -> str:
    return "|".join(
        str(row.get(identifier, "")) for _, row in candidates
    )


def match_consumption_iris_city(
    prepared_dir: str | Path,
    *,
    city: str,
    run_id: str,
    timestamp: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Match consumption streets to exactly one city-scoped IRIS reference."""
    consumption_table = (
        "consommation_paris" if city == "Paris" else "consommation_evry"
    )
    consumption_rows = read_table(prepared_dir, consumption_table)
    iris_rows = read_table(prepared_dir, "iris")
    city_iris = [
        (index, row) for index, row in enumerate(iris_rows)
        if _ref_city(row) == _city_key(city)
    ]

    mappings = []
    for source_index, source in enumerate(consumption_rows):
        street = source.get("Nom_Rue")
        postal_raw = source.get("Code_Postal")
        postal_key = normalize_postal_code(postal_raw)
        street_key = _normalise_street(street)
        base = {
            "run_id": run_id,
            "timestamp": timestamp,
            "relationship": "consommation_iris",
            "city": city,
            "source_table": consumption_table,
            "source_row_id": _row_id(consumption_table, source_index),
            "source_record_id": source.get("ID_Adr", ""),
            "reference_table": "iris",
            "reference_row_id": "",
            "reference_record_id": "",
            "source_street_raw": street or "",
            "reference_street_raw": "",
            "source_postal_raw": postal_raw or "",
            "source_postal_normalized": postal_key,
            "street_key": street_key,
            "initial_candidate_count": 0,
            "candidate_count": 0,
            "candidate_ids": "",
            "matching_rule": "CITY + NORMALIZED_STREET",
            "status": "",
            "reason": "",
        }

        if is_missing(street):
            base["status"] = "VALEUR_REQUISE_MANQUANTE"
            base["reason"] = "Nom_Rue absent; aucun candidat évalué"
            mappings.append(base)
            continue

        candidates = [
            (index, row) for index, row in city_iris
            if _normalise_street(row.get("ID_Rue")) == street_key
        ]
        base["initial_candidate_count"] = len(candidates)
        selected = candidates

        if city == "Paris" and len(candidates) > 1:
            postal_matches = [
                (index, row) for index, row in candidates
                if _ref_postal_code(row) == postal_key and postal_key
            ]
            if postal_matches:
                selected = postal_matches
                base["matching_rule"] += " + POSTAL_CODE"
            else:
                base["matching_rule"] += " (POSTAL_CODE_UNRESOLVED)"

        base["candidate_count"] = len(selected)
        base["candidate_ids"] = _candidate_ids(selected, "ID_IRIS")
        if len(selected) == 1:
            reference_index, reference = selected[0]
            base.update({
                "reference_row_id": _row_id("iris", reference_index),
                "reference_record_id": reference.get("ID_IRIS", ""),
                "reference_street_raw": reference.get("ID_Rue", ""),
                "status": "MATCH_UNIQUE",
                "reason": "",
            })
        elif not selected:
            base.update({
                "status": "SANS_CORRESPONDANCE",
                "reason": "Aucun IRIS de la même ville ne porte cette rue normalisée",
            })
        else:
            base.update({
                "status": "CORRESPONDANCE_AMBIGUE",
                "reason": (
                    "Plusieurs IRIS restent possibles après comparaison "
                    "de la rue et du code postal"
                ),
            })
        mappings.append(base)

    return mappings, _metric_row(
        run_id=run_id,
        timestamp=timestamp,
        relationship="consommation_iris",
        city=city,
        mappings=mappings,
    )


def _parse_address(value: Any, default_city: str) -> dict[str, Any] | None:
    if is_missing(value):
        return None
    match = _ADDRESS_PATTERN.fullmatch(str(value))
    if match is None:
        return {
            "city": default_city,
            "postal": "",
            "number": "",
            "suffix": "",
            "street_raw": "",
            "street_key": "",
            "error": "Adresse renseignée mais format non reconnu",
        }
    city = (match.group("city") or default_city).strip()
    street = match.group("street").strip()
    return {
        "city": city,
        "postal": match.group("postal") or "",
        "number": match.group("number"),
        "suffix": (match.group("suffix") or "").casefold(),
        "street_raw": street,
        "street_key": _normalise_street(street),
        "error": "",
    }


def _consumption_key(row: dict[str, Any]) -> tuple[int | None, str, str]:
    number = parse_integer(row.get("N"))
    street_key = _normalise_street(row.get("Nom_Rue"))
    suffix = ""
    raw_number = row.get("N")
    if number is None and not is_missing(raw_number):
        match = re.fullmatch(
            r"\s*(\d+)\s*(bis|ter|quater)?\s*",
            str(raw_number),
            re.IGNORECASE,
        )
        if match:
            number = int(match.group(1))
            suffix = (match.group(2) or "").casefold()
    return number, suffix, street_key


def match_population_consumption_city(
    prepared_dir: str | Path,
    *,
    city: str,
    run_id: str,
    timestamp: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Match each person by city, number, suffix and full normalised street."""
    population_table = (
        "population_paris" if city == "Paris" else "population_evry"
    )
    consumption_table = (
        "consommation_paris" if city == "Paris" else "consommation_evry"
    )
    population_rows = read_table(prepared_dir, population_table)
    consumption_rows = read_table(prepared_dir, consumption_table)
    consumption_keys = [
        _consumption_key(row) for row in consumption_rows
    ]

    mappings = []
    for population_index, person in enumerate(population_rows):
        address = person.get("Adresse")
        parsed = _parse_address(address, city)
        base = {
            "run_id": run_id,
            "timestamp": timestamp,
            "relationship": "population_consommation",
            "city": city,
            "source_table": population_table,
            "source_row_id": _row_id(population_table, population_index),
            "source_record_id": person.get("ID_Personne", ""),
            "reference_table": consumption_table,
            "reference_row_id": "",
            "reference_record_id": "",
            "address_raw": address or "",
            "address_city": parsed["city"] if parsed else "",
            "address_postal": parsed["postal"] if parsed else "",
            "address_number": parsed["number"] if parsed else "",
            "address_suffix": parsed["suffix"] if parsed else "",
            "address_street_raw": parsed["street_raw"] if parsed else "",
            "address_street_key": parsed["street_key"] if parsed else "",
            "initial_candidate_count": 0,
            "candidate_count": 0,
            "candidate_ids": "",
            "matching_rule": "CITY + NUMBER + SUFFIX + NORMALIZED_STREET",
            "status": "",
            "reason": "",
            "inhabitants_at_address": "",
            "allocation_coefficient": "",
        }

        if is_missing(address):
            base.update({
                "status": "ADRESSE_MANQUANTE",
                "reason": "Adresse absente de la source population",
            })
            mappings.append(base)
            continue
        if parsed is None or parsed["error"]:
            base.update({
                "status": "SANS_CORRESPONDANCE",
                "reason": (
                    parsed["error"] if parsed else
                    "Adresse renseignée mais format non reconnu"
                ),
            })
            mappings.append(base)
            continue
        if _city_key(parsed["city"]) != _city_key(city):
            base.update({
                "status": "SANS_CORRESPONDANCE",
                "reason": "La ville de l'adresse diffère de la source population",
            })
            mappings.append(base)
            continue

        number = parse_integer(parsed["number"])
        street_key = parsed["street_key"]
        first_letter = street_key[:1]
        initial_candidates = [
            (index, consumption_rows[index])
            for index, (candidate_number, _suffix, candidate_street)
            in enumerate(consumption_keys)
            if (
                number is not None
                and candidate_number == number
                and candidate_street[:1] == first_letter
            )
        ]
        candidates = [
            (index, consumption_rows[index])
            for index, (candidate_number, candidate_suffix, candidate_street)
            in enumerate(consumption_keys)
            if (
                candidate_number == number
                and candidate_suffix == parsed["suffix"]
                and candidate_street == street_key
            )
        ]
        base["initial_candidate_count"] = len(initial_candidates)
        base["candidate_count"] = len(candidates)
        evidence_candidates = candidates or initial_candidates
        base["candidate_ids"] = _candidate_ids(evidence_candidates, "ID_Adr")

        if len(candidates) == 1:
            consumption_index, consumption = candidates[0]
            base.update({
                "reference_row_id": _row_id(consumption_table, consumption_index),
                "reference_record_id": consumption.get("ID_Adr", ""),
                "status": "MATCH_UNIQUE",
                "reason": "",
            })
        elif not candidates:
            reason = (
                "Aucun point de consommation ne correspond à la clé complète "
                "de ville, numéro, suffixe et voie"
            )
            if initial_candidates:
                reason += (
                    "; les candidats du numéro et de l'initiale ont échoué "
                    "à la vérification de voie ou de suffixe"
                )
            if parsed["suffix"] and initial_candidates:
                reason += (
                    "; suffixe significatif absent du point candidat "
                    "(ex. bis ne correspond pas au numéro sans suffixe)"
                )
            base.update({
                "status": "SANS_CORRESPONDANCE",
                "reason": reason,
            })
        else:
            base.update({
                "status": "CORRESPONDANCE_AMBIGUE",
                "reason": "Plusieurs points correspondent à la clé d'adresse complète",
            })
        mappings.append(base)

    return mappings, _metric_row(
        run_id=run_id,
        timestamp=timestamp,
        relationship="population_consommation",
        city=city,
        mappings=mappings,
    )


def match_population_csp_city(
    prepared_dir: str | Path,
    *,
    city: str,
    run_id: str,
    timestamp: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Validate Paris labels exactly and Évry identifiers against the reference."""
    population_table = (
        "population_paris" if city == "Paris" else "population_evry"
    )
    population_rows = read_table(prepared_dir, population_table)
    csp_rows = read_table(prepared_dir, "csp")
    csp_ids: dict[int, list[tuple[int, dict[str, Any]]]] = {}
    for index, csp in enumerate(csp_rows):
        csp_id = parse_integer(csp.get("ID_CSP"))
        if csp_id is not None:
            csp_ids.setdefault(csp_id, []).append((index, csp))

    mappings = []
    for population_index, person in enumerate(population_rows):
        raw_csp = person.get("CSP")
        normalized = normalize_text(raw_csp)
        base = {
            "run_id": run_id,
            "timestamp": timestamp,
            "relationship": "population_csp",
            "city": city,
            "source_table": population_table,
            "source_row_id": _row_id(population_table, population_index),
            "source_record_id": person.get("ID_Personne", ""),
            "reference_table": "csp",
            "reference_row_id": "",
            "reference_record_id": "",
            "csp_raw": raw_csp or "",
            "csp_normalized": normalized,
            "candidate_count": 0,
            "matching_rule": "",
            "status": "",
            "reason": "",
        }

        if is_missing(raw_csp):
            base.update({
                "status": "CSP_MANQUANTE",
                "reason": "CSP absente de la source population",
            })
            mappings.append(base)
            continue

        if city == "Paris":
            if normalized in PARIS_CSP_EXPECTED_EXCLUSIONS:
                base.update({
                    "status": "CSP_HORS_REFERENTIEL",
                    "reason": (
                        "Catégorie explicitement hors référentiel officiel "
                        "(Étudiant/Retraitée); conservée sans ID_CSP"
                    ),
                    "matching_rule": "EXPLICIT_OUTSIDE_REFERENCE_CATEGORY",
                })
                mappings.append(base)
                continue
            mapped_id = PARIS_CSP_MAPPING.get(normalized)
            if mapped_id is None:
                base.update({
                    "status": "SANS_CORRESPONDANCE",
                    "reason": "Libellé CSP absent du mapping explicite",
                    "matching_rule": "EXACT_NORMALIZED_LABEL",
                })
                mappings.append(base)
                continue
            candidates = csp_ids.get(mapped_id, [])
            base["matching_rule"] = "EXACT_NORMALIZED_LABEL + ID_CSP_REFERENCE"
        else:
            mapped_id = parse_integer(raw_csp)
            if mapped_id is None:
                base.update({
                    "status": "CSP_ID_INVALIDE",
                    "reason": "CSP doit être un identifiant entier",
                    "matching_rule": "SAFE_INTEGER + ID_CSP_REFERENCE",
                })
                mappings.append(base)
                continue
            candidates = csp_ids.get(mapped_id, [])
            base["matching_rule"] = "SAFE_INTEGER + ID_CSP_REFERENCE"

        base["candidate_count"] = len(candidates)
        if len(candidates) == 1:
            reference_index, reference = candidates[0]
            base.update({
                "reference_row_id": _row_id("csp", reference_index),
                "reference_record_id": reference.get("ID_CSP", ""),
                "status": "MATCH_UNIQUE",
                "reason": "",
            })
        elif not candidates:
            base.update({
                "status": "CSP_ID_INVALIDE",
                "reason": f"ID_CSP {mapped_id} absent du référentiel",
            })
        else:
            base.update({
                "status": "CORRESPONDANCE_AMBIGUE",
                "reason": f"ID_CSP {mapped_id} apparaît plusieurs fois dans le référentiel",
            })
        mappings.append(base)

    return mappings, _metric_row(
        run_id=run_id,
        timestamp=timestamp,
        relationship="population_csp",
        city=city,
        mappings=mappings,
    )
