"""CSV-only orchestration helpers for the inter-source coherence DAG."""

from __future__ import annotations

import hashlib
import re
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

from coherence.coherence import (
    is_missing,
    parse_integer,
)
from coherence.coherence_config import (
    AUDIT_DIR,
    BRIDGES_DIR,
    CLEANED_DIR,
    COHERENCE_THRESHOLD,
    METRICS_DIR,
    RAW_DIR,
    REJECTS_DIR,
    REQUIRED_COLUMNS,
    SOURCE_IDENTIFIERS,
    STAGING_DIR,
    TABLE_FILES,
)
from coherence.metamodel import (
    EVALUATION_FIELDS,
    OBJECT_FIELDS,
    record_evaluation,
    validate_evaluations,
)
from coherence.relationships import (
    mapping_fields,
    match_consumption_iris_city,
    match_population_consumption_city,
    match_population_csp_city,
    metric_fields,
)
from lib.csv_utils import read_csv_rows, write_csv_rows
from lib.log import get_logger


def _safe_run_id(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)


def _write(
    context: dict[str, Any],
    relative_path: str,
    fields: list[str],
    rows: list[dict[str, Any]],
) -> str:
    path = Path(context["work_dir"]) / relative_path
    write_csv_rows(path, fields, rows, atomic=True)
    return str(path)


def _read_file(files: dict[str, str], key: str):
    try:
        return read_csv_rows(files[key])
    except KeyError as exc:
        raise KeyError(f"Pipeline step is missing file reference {key!r}") from exc


def _source_path(context: dict[str, Any], table: str) -> Path:
    return Path(context["raw_dir"]) / TABLE_FILES[table]


def initialize_run(
    *,
    dag_id: str,
    run_id: str,
    timestamp: str,
    raw_dir: str | Path = RAW_DIR,
    staging_dir: str | Path = STAGING_DIR,
    bridges_dir: str | Path = BRIDGES_DIR,
    rejects_dir: str | Path = REJECTS_DIR,
    cleaned_dir: str | Path = CLEANED_DIR,
    metrics_dir: str | Path = METRICS_DIR,
    audit_dir: str | Path = AUDIT_DIR,
) -> dict[str, Any]:
    """Create run-specific paths and persist the execution context as CSV."""
    run_directory = Path(staging_dir) / _safe_run_id(run_id)
    context = {
        "dag_id": dag_id,
        "run_id": run_id,
        "timestamp": timestamp,
        "raw_dir": str(raw_dir),
        "run_dir": str(run_directory),
        "work_dir": str(run_directory / "working"),
        "prepared_dir": str(run_directory / "prepared"),
        "bridges_dir": str(bridges_dir),
        "rejects_dir": str(rejects_dir),
        "cleaned_dir": str(Path(cleaned_dir) / _safe_run_id(run_id)),
        "metrics_dir": str(metrics_dir),
        "audit_dir": str(audit_dir),
    }
    context_path = run_directory / "run_context.csv"
    write_csv_rows(
        context_path,
        ["dag_id", "run_id", "timestamp"],
        [{
            "dag_id": dag_id,
            "run_id": run_id,
            "timestamp": timestamp,
        }],
        atomic=True,
    )
    return {"context": context, "files": {"run_context": str(context_path)}}


def _check_input_files(context: dict[str, Any]) -> dict[str, str]:
    rows = []
    for table, filename in TABLE_FILES.items():
        path = _source_path(context, table)
        if not path.is_file():
            raise FileNotFoundError(f"Required source CSV is missing: {path}")
        fields, records = read_csv_rows(path)
        if not fields:
            raise ValueError(f"Source CSV is empty or has no header: {path}")
        rows.append({
            "table": table,
            "path": str(path),
            "bytes": path.stat().st_size,
            "row_count": len(records),
            "columns": "|".join(fields),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "readable": "True",
        })
    output = _write(
        context,
        "diagnostics/input_files.csv",
        ["table", "path", "bytes", "row_count", "columns", "sha256", "readable"],
        rows,
    )
    return {"input_files": output}


def _validate_source_schemas(context: dict[str, Any]) -> dict[str, str]:
    rows = []
    for table in TABLE_FILES:
        path = _source_path(context, table)
        fields, _ = read_csv_rows(path)
        if len(fields) != len(set(fields)):
            raise ValueError(f"Duplicate CSV columns in {path}: {fields}")
        missing = sorted(REQUIRED_COLUMNS[table] - set(fields))
        if missing:
            raise ValueError(
                f"Invalid schema in {path}; required columns are missing: {missing}"
            )
        rows.append({
            "table": table,
            "path": str(path),
            "required_columns": "|".join(sorted(REQUIRED_COLUMNS[table])),
            "validated": "True",
        })
    output = _write(
        context,
        "diagnostics/source_schemas.csv",
        ["table", "path", "required_columns", "validated"],
        rows,
    )
    return {"source_schemas": output}


def _inspect_source_integrity(context: dict[str, Any]) -> dict[str, str]:
    integrity_rows = []
    csp_ids = set()
    _, csp_rows = read_csv_rows(_source_path(context, "csp"))
    for row in csp_rows:
        csp_id = parse_integer(row.get("ID_CSP"))
        if csp_id is not None:
            csp_ids.add(csp_id)

    for table in TABLE_FILES:
        path = _source_path(context, table)
        _, rows = read_csv_rows(path)
        identifier = SOURCE_IDENTIFIERS[table]
        missing_ids = [
            index + 2 for index, row in enumerate(rows)
            if is_missing(row.get(identifier))
        ]
        duplicate_ids = []
        seen = set()
        if table != "iris":
            for index, row in enumerate(rows):
                value = str(row.get(identifier, "")).strip()
                if value in seen:
                    duplicate_ids.append(index + 2)
                seen.add(value)
        if missing_ids or duplicate_ids:
            raise ValueError(
                f"Identifier integrity failed for {path}: "
                f"missing_rows={missing_ids[:10]}, "
                f"duplicate_rows={duplicate_ids[:10]}"
            )

        invalid_csp_refs = 0
        if table == "population_evry":
            invalid_csp_refs = sum(
                1 for row in rows
                if (
                    (value := parse_integer(row.get("CSP"))) is None
                    or value not in csp_ids
                )
            )
        iris_city_rows = (
            sum(1 for row in rows if row.get("ID_Ville"))
            if table == "iris" else ""
        )
        integrity_rows.append({
            "table": table,
            "identifier": identifier,
            "rows": len(rows),
            "missing_identifier_rows": 0,
            "duplicate_identifier_rows": 0,
            "repeated_iris_id_allowed": (
                "True" if table == "iris" else "False"
            ),
            "invalid_population_csp_references": invalid_csp_refs,
            "reference_rows_with_city": iris_city_rows,
        })

    output = _write(
        context,
        "diagnostics/source_integrity.csv",
        [
            "table", "identifier", "rows", "missing_identifier_rows",
            "duplicate_identifier_rows", "repeated_iris_id_allowed",
            "invalid_population_csp_references", "reference_rows_with_city",
        ],
        integrity_rows,
    )
    return {"source_integrity": output}


def _prepare_working_data(context: dict[str, Any]) -> dict[str, str]:
    output_files = {}
    manifest_rows = []
    for table, filename in TABLE_FILES.items():
        source = _source_path(context, table)
        fields, rows = read_csv_rows(source)
        prepared_rows = []
        for index, row in enumerate(rows):
            prepared = dict(row)
            prepared["__source_row_id"] = f"{table}:{index + 2}"
            prepared_rows.append(prepared)
        prepared_fields = [*fields, "__source_row_id"]
        destination = Path(context["prepared_dir"]) / filename
        write_csv_rows(destination, prepared_fields, prepared_rows, atomic=True)
        key = f"prepared_{table}"
        output_files[key] = str(destination)
        manifest_rows.append({
            "table": table,
            "source_path": str(source),
            "prepared_path": str(destination),
            "rows": len(rows),
            "columns": "|".join(fields),
        })
    manifest = _write(
        context,
        "input_manifest.csv",
        ["table", "source_path", "prepared_path", "rows", "columns"],
        manifest_rows,
    )
    output_files["input_manifest"] = manifest
    return output_files


def _consolidate_correspondences(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    mappings = {
        relationship: []
        for relationship in (
            "consommation_iris",
            "population_consommation",
            "population_csp",
        )
    }
    city_exports = {
        ("consommation_iris", "Paris"): "export_paris_consommation_iris",
        ("consommation_iris", "Evry-Courcouronnes"):
            "export_evry_consommation_iris",
        ("population_consommation", "Paris"):
            "export_paris_population_consommation",
        ("population_consommation", "Evry-Courcouronnes"):
            "export_evry_population_consommation",
        ("population_csp", "Paris"): "export_paris_population_csp",
        ("population_csp", "Evry-Courcouronnes"):
            "export_evry_population_csp",
    }
    for (relationship, _city), key in city_exports.items():
        _, rows = _read_file(files, key)
        mappings[relationship].extend(rows)

    outputs = {}
    for relationship, rows in mappings.items():
        path = Path(context["bridges_dir"]) / f"{relationship}_mapping.csv"
        write_csv_rows(
            path, mapping_fields(relationship), rows, atomic=True)
        outputs[f"consolidated_{relationship}"] = str(path)
    return outputs


def _classify_rejected_records(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    outputs = {}
    for relationship in (
        "consommation_iris",
        "population_consommation",
        "population_csp",
    ):
        _, mappings = _read_file(files, f"consolidated_{relationship}")
        rejected = [
            row for row in mappings if row["status"] != "MATCH_UNIQUE"
        ]
        path = _write(
            context,
            f"rejections/{relationship}.csv",
            mapping_fields(relationship),
            rejected,
        )
        outputs[f"classified_rejections_{relationship}"] = path
    return outputs


def _export_rejection_files(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    outputs = {}
    for relationship in (
        "consommation_iris",
        "population_consommation",
        "population_csp",
    ):
        _, rows = _read_file(
            files, f"classified_rejections_{relationship}")
        path = (
            Path(context["rejects_dir"])
            / f"coherence_{relationship}.csv"
        )
        write_csv_rows(
            path, mapping_fields(relationship), rows, atomic=True)
        outputs[f"rejected_{relationship}"] = str(path)
    return outputs


def _export_cleaned_source_tables(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    mappings = {}
    for relationship in (
        "consommation_iris",
        "population_consommation",
        "population_csp",
    ):
        _, rows = _read_file(files, f"consolidated_{relationship}")
        mappings[relationship] = {
            row["source_row_id"]: row for row in rows
        }

    outputs = {}
    for table, filename in TABLE_FILES.items():
        original_fields, original_rows = read_csv_rows(
            _source_path(context, table))
        fields = [*original_fields, "coherence_run_id", "coherence_timestamp"]
        relationship = None
        additional = []
        if table.startswith("consommation_"):
            relationship = "consommation_iris"
            additional = [
                "iris_match_status", "iris_reference_id",
                "iris_candidate_count",
            ]
        elif table.startswith("population_"):
            additional = [
                "consommation_match_status", "consommation_reference_id",
                "inhabitants_at_address", "allocation_coefficient",
                "csp_match_status", "csp_reference_id",
            ]
        fields.extend(additional)
        cleaned_rows = []
        for index, source in enumerate(original_rows):
            source_row_id = f"{table}:{index + 2}"
            row = {
                **source,
                "coherence_run_id": context["run_id"],
                "coherence_timestamp": context["timestamp"],
            }
            if table.startswith("consommation_"):
                match = mappings[relationship].get(source_row_id, {})
                row.update({
                    "iris_match_status": match.get("status", ""),
                    "iris_reference_id": match.get("reference_record_id", ""),
                    "iris_candidate_count": match.get("candidate_count", ""),
                })
            elif table.startswith("population_"):
                consumption_match = mappings[
                    "population_consommation"].get(source_row_id, {})
                csp_match = mappings["population_csp"].get(source_row_id, {})
                row.update({
                    "consommation_match_status": consumption_match.get(
                        "status", ""),
                    "consommation_reference_id": consumption_match.get(
                        "reference_record_id", ""),
                    "inhabitants_at_address": consumption_match.get(
                        "inhabitants_at_address", ""),
                    "allocation_coefficient": consumption_match.get(
                        "allocation_coefficient", ""),
                    "csp_match_status": csp_match.get("status", ""),
                    "csp_reference_id": csp_match.get(
                        "reference_record_id", ""),
                })
            cleaned_rows.append(row)
        if len(cleaned_rows) != len(original_rows):
            raise RuntimeError(f"Cleaned output row count mismatch for {table}")
        path = Path(context["cleaned_dir"]) / filename
        write_csv_rows(path, fields, cleaned_rows, atomic=True)
        outputs[f"cleaned_{table}"] = str(path)
    return outputs


def _calculate_coherence_metrics(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    metrics = []
    for relationship in (
        "consommation_iris",
        "population_consommation",
        "population_csp",
    ):
        _, mappings = _read_file(files, f"consolidated_{relationship}")
        for city in ("Paris", "Evry-Courcouronnes"):
            city_rows = [row for row in mappings if row["city"] == city]
            counts = Counter(row["status"] for row in city_rows)
            total = len(city_rows)
            valid = counts["MATCH_UNIQUE"]
            metrics.append({
                "run_id": context["run_id"],
                "timestamp": context["timestamp"],
                "relationship": relationship,
                "city": city,
                "records_controlled": total,
                "valid_correspondences": valid,
                "unmatched_records": (
                    counts["SANS_CORRESPONDANCE"]
                    + counts["CSP_ID_INVALIDE"]
                ),
                "ambiguous_records": counts["CORRESPONDANCE_AMBIGUE"],
                "missing_required_values": sum(
                    count for status, count in counts.items()
                    if status in {
                        "ADRESSE_MANQUANTE",
                        "VALEUR_REQUISE_MANQUANTE",
                        "CSP_MANQUANTE",
                    }
                ),
                "outside_reference_records": counts["CSP_HORS_REFERENTIEL"],
                "coherence_rate": round(
                    valid / total * 100 if total else 0.0, 4),
                "threshold": "",
                "evaluation_status": "",
            })
    path = _write(
        context,
        "metrics/coherence_metrics_unthresholded.csv",
        metric_fields(),
        metrics,
    )
    return {"unthresholded_metrics": path}


def _evaluate_coherence_thresholds(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    _, metrics = _read_file(files, "unthresholded_metrics")
    log = get_logger()
    for metric in metrics:
        metric["threshold"] = COHERENCE_THRESHOLD
        metric["evaluation_status"] = (
            "OK"
            if float(metric["coherence_rate"]) >= COHERENCE_THRESHOLD
            else "WARN"
        )
        message = (
            "%s | %s: %s/%s (%.2f%%), threshold=%.1f%%, status=%s"
        )
        args = (
            metric["relationship"],
            metric["city"],
            metric["valid_correspondences"],
            metric["records_controlled"],
            float(metric["coherence_rate"]),
            COHERENCE_THRESHOLD,
            metric["evaluation_status"],
        )
        (log.warning if metric["evaluation_status"] == "WARN" else log.info)(
            message, *args)
    path = Path(context["metrics_dir"]) / "coherence_metrics.csv"
    write_csv_rows(path, metric_fields(), metrics, atomic=True)
    return {"threshold_metrics": str(path)}


def _update_csv_metamodel(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    _, metrics = _read_file(files, "threshold_metrics")
    object_by_relation_city = {
        ("consommation_iris", "Paris"): (
            "consommation_paris", "Nom_Rue", "iris", "ID_Rue"),
        ("consommation_iris", "Evry-Courcouronnes"): (
            "consommation_evry", "Nom_Rue", "iris", "ID_Rue"),
        ("population_consommation", "Paris"): (
            "population_paris", "Adresse", "consommation_paris", "ID_Adr"),
        ("population_consommation", "Evry-Courcouronnes"): (
            "population_evry", "Adresse", "consommation_evry", "ID_Adr"),
        ("population_csp", "Paris"): (
            "population_paris", "CSP", "csp", "ID_CSP"),
        ("population_csp", "Evry-Courcouronnes"): (
            "population_evry", "CSP", "csp", "ID_CSP"),
    }
    for metric in metrics:
        metric_name = (
            f"Taux_coherence ({metric['relationship']}, {metric['city']})"
        )
        evaluation_id = str(uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"{context['dag_id']}:{context['run_id']}:{metric_name}",
        ))
        source, attribute, reference, reference_attribute = (
            object_by_relation_city[
                (metric["relationship"], metric["city"])]
        )
        record_evaluation(
            context["audit_dir"],
            evaluation_id=evaluation_id,
            timestamp=context["timestamp"],
            metric=metric_name,
            result=float(metric["coherence_rate"]),
            conforming_rows=int(metric["valid_correspondences"]),
            total_rows=int(metric["records_controlled"]),
            objects=[
                (source, attribute, False),
                (reference, reference_attribute, True),
            ],
        )
    return {
        "evaluation_metamodel": str(Path(context["audit_dir"]) / "Evaluation.csv"),
        "object_metamodel": str(Path(context["audit_dir"]) / "Objet_evalue.csv"),
    }


def _validate_final_output_schemas(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    for relationship in (
        "consommation_iris",
        "population_consommation",
        "population_csp",
    ):
        for key in (
            f"consolidated_{relationship}",
            f"rejected_{relationship}",
        ):
            fields, _ = _read_file(files, key)
            if fields != mapping_fields(relationship):
                raise ValueError(f"Unexpected output schema in {files[key]}")
    fields, _ = _read_file(files, "threshold_metrics")
    if fields != metric_fields():
        raise ValueError("Unexpected coherence metrics schema")
    for key, expected in (
        ("evaluation_metamodel", EVALUATION_FIELDS),
        ("object_metamodel", OBJECT_FIELDS),
    ):
        fields, _ = read_csv_rows(files[key])
        if fields != expected:
            raise ValueError(f"Unexpected metamodel schema in {files[key]}")
    for table in TABLE_FILES:
        fields, _ = read_csv_rows(files[f"cleaned_{table}"])
        if not REQUIRED_COLUMNS[table] <= set(fields):
            raise ValueError(f"Cleaned output lost required columns for {table}")
        extra_columns = {"coherence_run_id", "coherence_timestamp"}
        if table.startswith("consommation_"):
            extra_columns |= {
                "iris_match_status",
                "iris_reference_id",
                "iris_candidate_count",
            }
        elif table.startswith("population_"):
            extra_columns |= {
                "consommation_match_status",
                "consommation_reference_id",
                "inhabitants_at_address",
                "allocation_coefficient",
                "csp_match_status",
                "csp_reference_id",
            }
        if not extra_columns <= set(fields):
            raise ValueError(f"Cleaned output schema is incomplete for {table}")
    marker = _write(
        context,
        "diagnostics/final_schemas_validated.csv",
        ["validated"],
        [{"validated": "True"}],
    )
    return {"final_schemas_validated": marker}


def _validate_output_row_counts(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    checks = []
    source_counts = {}
    for table, filename in TABLE_FILES.items():
        _, raw_rows = read_csv_rows(_source_path(context, table))
        _, cleaned_rows = read_csv_rows(files[f"cleaned_{table}"])
        source_counts[table] = len(raw_rows)
        if len(raw_rows) != len(cleaned_rows):
            raise RuntimeError(f"Row count changed while cleaning {table}")
        checks.append({
            "output": f"cleaned_{table}",
            "input_rows": len(raw_rows),
            "output_rows": len(cleaned_rows),
            "validated": "True",
        })

    for relationship in (
        "consommation_iris",
        "population_consommation",
        "population_csp",
    ):
        _, mapping_rows = read_csv_rows(files[f"consolidated_{relationship}"])
        _, rejected_rows = read_csv_rows(files[f"rejected_{relationship}"])
        expected_rejected = sum(
            row["status"] != "MATCH_UNIQUE" for row in mapping_rows
        )
        expected_total = (
            source_counts["consommation_paris"]
            + source_counts["consommation_evry"]
            if relationship == "consommation_iris"
            else source_counts["population_paris"]
            + source_counts["population_evry"]
        )
        if (
            len(mapping_rows) != expected_total
            or len(rejected_rows) != expected_rejected
        ):
            raise RuntimeError(
                f"Relationship row counts do not reconcile for {relationship}"
            )
        checks.append({
            "output": relationship,
            "input_rows": expected_total,
            "output_rows": len(mapping_rows),
            "validated": "True",
        })

    _, metric_rows = _read_file(files, "threshold_metrics")
    expected_evaluation_ids = {
        str(uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"{context['dag_id']}:{context['run_id']}:"
            f"Taux_coherence ({metric['relationship']}, {metric['city']})",
        ))
        for metric in metric_rows
    }
    validate_evaluations(context["audit_dir"], expected_evaluation_ids)

    path = _write(
        context,
        "diagnostics/output_row_counts.csv",
        ["output", "input_rows", "output_rows", "validated"],
        checks,
    )
    return {"output_row_counts": path}


def _generate_execution_summary(
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    _, metrics = _read_file(files, "threshold_metrics")
    rows = []
    log = get_logger()
    log.info("=== dq_coherence_inter_sources execution summary ===")
    for metric in metrics:
        rows.append({
            **metric,
            "mapping_file": str(
                Path(context["bridges_dir"])
                / f"{metric['relationship']}_mapping.csv"
            ),
            "rejection_file": str(
                Path(context["rejects_dir"])
                / f"coherence_{metric['relationship']}.csv"
            ),
        })
        log.info(
            "%s / %s: %s/%s (%.2f%%), status=%s",
            metric["relationship"],
            metric["city"],
            metric["valid_correspondences"],
            metric["records_controlled"],
            float(metric["coherence_rate"]),
            metric["evaluation_status"],
        )
    fields = [
        *metric_fields(), "mapping_file", "rejection_file",
    ]
    path = Path(context["metrics_dir"]) / "coherence_execution_summary.csv"
    write_csv_rows(path, fields, rows, atomic=True)
    return {"execution_summary": str(path)}


def _write_city_mapping(
    context: dict[str, Any],
    relationship: str,
    city: str,
    rows: list[dict[str, Any]],
) -> str:
    city_key = "paris" if city == "Paris" else "evry"
    path = (
        Path(context["work_dir"])
        / "relationship_results"
        / relationship
        / f"{city_key}.csv"
    )
    write_csv_rows(path, mapping_fields(relationship), rows, atomic=True)
    return str(path)


def _export_city_mapping_files(
    context: dict[str, Any],
    files: dict[str, str],
    relationship: str,
    output_prefix: str,
    input_keys: tuple[str, str],
) -> dict[str, str]:
    outputs = {}
    for city, input_key in zip(
        ("Paris", "Evry-Courcouronnes"), input_keys, strict=True
    ):
        _, rows = _read_file(files, input_key)
        path = _write_city_mapping(context, relationship, city, rows)
        city_key = "paris" if city == "Paris" else "evry"
        outputs[f"export_{city_key}_{output_prefix}"] = path
    return outputs


def _compact_relationship_operation(
    operation: str,
    context: dict[str, Any],
    files: dict[str, str],
) -> dict[str, str]:
    if operation in {"match_paris_iris", "match_evry_iris"}:
        city = "Paris" if operation == "match_paris_iris" else "Evry-Courcouronnes"
        rows, _ = match_consumption_iris_city(
            context["prepared_dir"],
            city=city,
            run_id=context["run_id"],
            timestamp=context["timestamp"],
        )
        city_key = "paris" if city == "Paris" else "evry"
        return {
            f"iris_{city_key}": _write_city_mapping(
                context, "consommation_iris", city, rows)
        }

    if operation in {"match_paris_addresses", "match_evry_addresses"}:
        city = "Paris" if operation == "match_paris_addresses" else "Evry-Courcouronnes"
        rows, _ = match_population_consumption_city(
            context["prepared_dir"],
            city=city,
            run_id=context["run_id"],
            timestamp=context["timestamp"],
        )
        city_key = "paris" if city == "Paris" else "evry"
        return {
            f"population_{city_key}": _write_city_mapping(
                context, "population_consommation", city, rows)
        }

    if operation in {"map_paris_csp", "validate_evry_csp"}:
        city = "Paris" if operation == "map_paris_csp" else "Evry-Courcouronnes"
        rows, _ = match_population_csp_city(
            context["prepared_dir"],
            city=city,
            run_id=context["run_id"],
            timestamp=context["timestamp"],
        )
        city_key = "paris" if city == "Paris" else "evry"
        return {
            f"csp_{city_key}": _write_city_mapping(
                context, "population_csp", city, rows)
        }

    if operation == "calculate_shared_address_allocation":
        outputs = {}
        for city_key in ("paris", "evry"):
            _, rows = _read_file(files, f"population_{city_key}")
            counts = Counter(
                row["reference_row_id"] for row in rows
                if row["status"] == "MATCH_UNIQUE"
            )
            for row in rows:
                if row["status"] == "MATCH_UNIQUE":
                    count = counts[row["reference_row_id"]]
                    row["inhabitants_at_address"] = count
                    row["allocation_coefficient"] = f"{1 / count:.10g}"
            city = "Paris" if city_key == "paris" else "Evry-Courcouronnes"
            outputs[f"allocated_population_{city_key}"] = (
                _write_city_mapping(
                    context, "population_consommation", city, rows)
            )
        return outputs

    if operation == "export_iris_mapping":
        return _export_city_mapping_files(
            context,
            files,
            "consommation_iris",
            "consommation_iris",
            ("iris_paris", "iris_evry"),
        )
    if operation == "export_population_consumption_mapping":
        return _export_city_mapping_files(
            context,
            files,
            "population_consommation",
            "population_consommation",
            ("allocated_population_paris", "allocated_population_evry"),
        )
    if operation == "export_population_csp_mapping":
        return _export_city_mapping_files(
            context,
            files,
            "population_csp",
            "population_csp",
            ("csp_paris", "csp_evry"),
        )
    raise ValueError(f"Unknown compact relationship operation: {operation}")


def execute_compact_step(
    operation: str,
    input_results: list[dict[str, Any]],
) -> dict[str, Any]:
    """Execute one visible compact-DAG task and return CSV path metadata."""
    if not input_results:
        raise ValueError(f"Pipeline operation has no inputs: {operation}")
    context = input_results[0]["context"]
    files: dict[str, str] = {}
    for result in input_results:
        if result["context"]["run_id"] != context["run_id"]:
            raise ValueError("Pipeline step received outputs from different runs")
        files.update(result["files"])

    if operation == "check_input_files":
        output_files = _check_input_files(context)
    elif operation == "prepare_data":
        _validate_source_schemas(context)
        _inspect_source_integrity(context)
        output_files = _prepare_working_data(context)
    elif operation == "consolidate_coherence_results":
        output_files = _consolidate_correspondences(context, files)
    elif operation == "export_rejections":
        classified = _classify_rejected_records(context, files)
        output_files = _export_rejection_files(
            context, {**files, **classified})
    elif operation == "calculate_coherence_metrics":
        unthresholded = _calculate_coherence_metrics(context, files)
        output_files = _evaluate_coherence_thresholds(
            context, {**files, **unthresholded})
    elif operation == "update_csv_metamodel":
        output_files = _update_csv_metamodel(context, files)
    elif operation == "validate_and_export_results":
        cleaned = _export_cleaned_source_tables(context, files)
        all_files = {**files, **cleaned}
        schemas = _validate_final_output_schemas(context, all_files)
        all_files.update(schemas)
        counts = _validate_output_row_counts(context, all_files)
        all_files.update(counts)
        output_files = _generate_execution_summary(context, all_files)
        output_files.update(cleaned)
        output_files.update(schemas)
        output_files.update(counts)
    else:
        output_files = _compact_relationship_operation(
            operation, context, files)
    return {"context": context, "files": output_files}
