"""Compact CSV-only workflow for inter-source coherence decisions."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.utils.task_group import TaskGroup

from coherence.coherence_config import (
    AUDIT_DIR,
    BRIDGES_DIR,
    CLEANED_DIR,
    METRICS_DIR,
    RAW_DIR,
    REJECTS_DIR,
    STAGING_DIR,
)
from coherence.coherence_pipeline import execute_compact_step, initialize_run

_DOCS = {
    "check_input_files": (
        "Checks that the six required raw CSV files exist and are readable. "
        "Creates this run's context and records a CSV input manifest. Raw "
        "sources are never modified."
    ),
    "prepare_data": (
        "Validates required columns and source identifiers, then creates "
        "run-scoped CSV working copies with stable source-row IDs."
    ),
    "match_paris_iris": (
        "Filters IRIS references to Paris, normalizes street keys, and uses "
        "postal-code evidence to disambiguate BROCA. Returns a CSV of one "
        "decision per consumption row, including unmatched and ambiguous cases."
    ),
    "match_evry_iris": (
        "Filters IRIS references to Évry-Courcouronnes, strips known street-type "
        "prefixes from comparison keys, and matches exact normalized streets."
    ),
    "export_iris_mapping": (
        "Combines Paris and Évry IRIS decisions into run-scoped mapping CSVs "
        "with unique, unmatched, ambiguous, and missing statuses."
    ),
    "match_paris_addresses": (
        "Parses Paris population addresses, builds initial number/street "
        "candidates, then validates city, number, suffix, and full street name."
    ),
    "match_evry_addresses": (
        "Parses Évry house numbers, significant suffixes, and streets; matches "
        "normalized full keys so 2bis never collapses to 2."
    ),
    "calculate_shared_address_allocation": (
        "For each city, counts people assigned to each unique measurement point "
        "and assigns each matched person an equal 1 / person-count coefficient."
    ),
    "export_population_consumption_mapping": (
        "Combines the city decisions and shared-address allocations into "
        "run-scoped population-to-consumption mapping CSVs."
    ),
    "map_paris_csp": (
        "Applies only the explicit Paris text-to-ID mapping and validates mapped "
        "IDs against the CSP reference. Étudiant and Retraitée remain excluded "
        "without invented identifiers."
    ),
    "validate_evry_csp": (
        "Parses Évry CSP identifiers as integers and validates them against "
        "reference rows; malformed and absent IDs remain explicitly classified."
    ),
    "export_population_csp_mapping": (
        "Combines Paris and Évry CSP decisions, retaining valid, invalid, "
        "missing, and outside-reference categories with reasons."
    ),
    "consolidate_coherence_results": (
        "Collects the three relationship exports and atomically writes their "
        "consolidated mapping CSVs under data/bridges/."
    ),
    "export_rejections": (
        "Writes every non-unique or out-of-reference correspondence to a "
        "traceable rejection CSV with source IDs, evidence, status, and reason."
    ),
    "calculate_coherence_metrics": (
        "Calculates six city/relationship coherence rates, applies the 90% "
        "threshold, and logs WARN for low quality without failing the run."
    ),
    "update_csv_metamodel": (
        "Upserts deterministic evaluations and source/reference objects in the "
        "CSV metamodel using the existing project fields."
    ),
    "validate_and_export_results": (
        "Validates mapping, rejection, metrics, and metamodel schemas; verifies "
        "source-to-cleaned row counts; exports cleaned CSVs and an execution "
        "summary."
    ),
}


@dag(
    dag_id="dq_coherence_inter_sources",
    description="Compact three-relationship inter-source coherence evaluation",
    start_date=datetime(2026, 11, 2),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-quality",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=10),
    },
    tags=["M2_DataScale", "Qualite", "Coherence", "Inter-sources"],
    doc_md=__doc__,
)
def dq_coherence_inter_sources():
    @task(task_id="check_input_files", doc_md=_DOCS["check_input_files"])
    def check_input_files():
        current = get_current_context()
        logical_date = current["logical_date"]
        if logical_date is None:
            raise RuntimeError("Airflow run is missing its logical date")
        run = initialize_run(
            dag_id="dq_coherence_inter_sources",
            run_id=current["run_id"],
            timestamp=logical_date.isoformat(timespec="seconds"),
            raw_dir=RAW_DIR,
            staging_dir=STAGING_DIR,
            bridges_dir=BRIDGES_DIR,
            rejects_dir=REJECTS_DIR,
            cleaned_dir=CLEANED_DIR,
            metrics_dir=METRICS_DIR,
            audit_dir=AUDIT_DIR,
        )
        return execute_compact_step("check_input_files", [run])

    def step(task_id: str, inputs):
        @task(task_id=task_id, doc_md=_DOCS[task_id])
        def execute(input_results):
            return execute_compact_step(task_id, input_results)

        return execute(inputs)

    checked = check_input_files()
    prepared = step("prepare_data", [checked])

    with TaskGroup(group_id="consommation_iris"):
        iris_paris = step("match_paris_iris", [prepared])
        iris_evry = step("match_evry_iris", [prepared])
        iris_export = step("export_iris_mapping", [iris_paris, iris_evry])

    with TaskGroup(group_id="population_consommation"):
        addresses_paris = step("match_paris_addresses", [prepared])
        addresses_evry = step("match_evry_addresses", [prepared])
        allocations = step(
            "calculate_shared_address_allocation",
            [addresses_paris, addresses_evry],
        )
        population_consumption_export = step(
            "export_population_consumption_mapping", [allocations])

    with TaskGroup(group_id="population_csp"):
        csp_paris = step("map_paris_csp", [prepared])
        csp_evry = step("validate_evry_csp", [prepared])
        population_csp_export = step(
            "export_population_csp_mapping", [csp_paris, csp_evry])

    consolidated = step(
        "consolidate_coherence_results",
        [iris_export, population_consumption_export, population_csp_export],
    )
    rejections = step("export_rejections", [consolidated])
    metrics = step("calculate_coherence_metrics", [consolidated, rejections])
    metamodel = step("update_csv_metamodel", [metrics])
    return step(
        "validate_and_export_results",
        [consolidated, rejections, metrics, metamodel],
    )


coherence_dag = dq_coherence_inter_sources()
