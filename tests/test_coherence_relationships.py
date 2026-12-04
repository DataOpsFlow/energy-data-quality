import hashlib
import stat
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))

from coherence.coherence_pipeline import (  # noqa: E402
    execute_compact_step,
    initialize_run,
)
from coherence.relationships import normalize_evry_street, normalize_postal_code  # noqa: E402
from lib.csv_utils import read_csv_rows, write_csv_rows  # noqa: E402

RAW_DIR = ROOT / "data" / "raw"
RUN_ID = "manual__coherence_integration"
TIMESTAMP = "2026-12-03T00:00:00+00:00"


def file_hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def rows_by_city(path):
    _, rows = read_csv_rows(path)
    return {
        city: [row for row in rows if row["city"] == city]
        for city in ("Paris", "Evry-Courcouronnes")
    }


def run_pipeline(root):
    run = initialize_run(
        dag_id="dq_coherence_inter_sources",
        run_id=RUN_ID,
        timestamp=TIMESTAMP,
        raw_dir=RAW_DIR,
        staging_dir=root / "staging",
        bridges_dir=root / "bridges",
        rejects_dir=root / "rejects",
        cleaned_dir=root / "cleaned",
        metrics_dir=root / "metrics",
        audit_dir=root / "audit",
    )

    def step(name, *inputs):
        return execute_compact_step(name, list(inputs))

    checked = step("check_input_files", run)
    prepared = step("prepare_data", checked)
    iris_paris = step("match_paris_iris", prepared)
    iris_evry = step("match_evry_iris", prepared)
    iris_export = step("export_iris_mapping", iris_paris, iris_evry)
    population_paris = step("match_paris_addresses", prepared)
    population_evry = step("match_evry_addresses", prepared)
    allocations = step(
        "calculate_shared_address_allocation",
        population_paris, population_evry,
    )
    population_export = step(
        "export_population_consumption_mapping", allocations)
    csp_paris = step("map_paris_csp", prepared)
    csp_evry = step("validate_evry_csp", prepared)
    csp_export = step(
        "export_population_csp_mapping", csp_paris, csp_evry)
    consolidated = step(
        "consolidate_coherence_results",
        iris_export, population_export, csp_export,
    )
    rejections = step("export_rejections", consolidated)
    metrics = step("calculate_coherence_metrics", consolidated, rejections)
    metamodel = step("update_csv_metamodel", metrics)
    validated = step(
        "validate_and_export_results",
        consolidated, rejections, metrics, metamodel,
    )
    return {
        "context": run["context"],
        "files": {
            **consolidated["files"],
            **rejections["files"],
            **metrics["files"],
            **metamodel["files"],
            **validated["files"],
        },
    }


class CoherenceRelationshipTests(unittest.TestCase):
    def test_atomic_csv_outputs_are_group_readable(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output = Path(temp_dir) / "output.csv"
            write_csv_rows(output, ["value"], [{"value": "readable"}], atomic=True)

            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o640)

    def test_comparison_normalization_preserves_known_rules(self):
        self.assertEqual(normalize_postal_code("750050"), "75005")
        self.assertEqual(normalize_postal_code("75005.0"), "75005")
        self.assertEqual(normalize_evry_street("BOULEVARD AGUADO"), "aguado")
        self.assertEqual(normalize_evry_street("aguado"), "aguado")

    def test_complete_workflow_results_and_idempotency(self):
        source_hashes = {path: file_hash(path) for path in RAW_DIR.glob("*.csv")}
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            result = run_pipeline(root)
            files = result["files"]
            _, metrics = read_csv_rows(files["threshold_metrics"])
            metric_by_relation_city = {
                (row["relationship"], row["city"]): row for row in metrics
            }

            self.assertEqual(len(metrics), 6)
            self.assertEqual(
                sum(row["evaluation_status"] == "WARN" for row in metrics), 3)
            self.assertEqual(
                (metric_by_relation_city[
                    ("consommation_iris", "Paris")]["valid_correspondences"],
                 metric_by_relation_city[
                    ("consommation_iris", "Paris")]["records_controlled"]),
                ("13", "13"),
            )
            self.assertEqual(
                (metric_by_relation_city[
                    ("consommation_iris", "Evry-Courcouronnes")][
                        "valid_correspondences"],
                 metric_by_relation_city[
                    ("consommation_iris", "Evry-Courcouronnes")][
                        "records_controlled"]),
                ("8", "12"),
            )
            self.assertEqual(
                (metric_by_relation_city[
                    ("population_consommation", "Paris")][
                        "valid_correspondences"],
                 metric_by_relation_city[
                    ("population_consommation", "Paris")][
                        "records_controlled"]),
                ("12", "12"),
            )
            self.assertEqual(
                (metric_by_relation_city[
                    ("population_consommation", "Evry-Courcouronnes")][
                        "valid_correspondences"],
                 metric_by_relation_city[
                    ("population_consommation", "Evry-Courcouronnes")][
                        "missing_required_values"]),
                ("7", "4"),
            )
            self.assertEqual(
                (metric_by_relation_city[
                    ("population_csp", "Paris")]["valid_correspondences"],
                 metric_by_relation_city[
                    ("population_csp", "Paris")][
                        "outside_reference_records"]),
                ("10", "2"),
            )
            self.assertEqual(
                (metric_by_relation_city[
                    ("population_csp", "Evry-Courcouronnes")][
                        "valid_correspondences"],
                 metric_by_relation_city[
                    ("population_csp", "Evry-Courcouronnes")][
                        "records_controlled"]),
                ("12", "12"),
            )

            iris = rows_by_city(files["consolidated_consommation_iris"])
            broca = next(
                row for row in iris["Paris"]
                if row["source_record_id"] == "79Br"
            )
            self.assertEqual(broca["source_postal_raw"], "750050")
            self.assertEqual(broca["source_postal_normalized"], "75005")
            self.assertEqual(broca["reference_record_id"], "Val de Grace 1")
            self.assertEqual(
                sum(row["status"] == "SANS_CORRESPONDANCE"
                    for row in iris["Evry-Courcouronnes"]),
                4,
            )

            population = rows_by_city(
                files["consolidated_population_consommation"])
            missing = [
                row for row in population["Evry-Courcouronnes"]
                if row["status"] == "ADRESSE_MANQUANTE"
            ]
            self.assertEqual(len(missing), 4)
            bis_address = next(
                row for row in population["Evry-Courcouronnes"]
                if row["source_record_id"] == "RoyAhm"
            )
            self.assertEqual(bis_address["status"], "SANS_CORRESPONDANCE")
            self.assertIn("suffixe", bis_address["reason"])
            shared = [
                row for row in population["Evry-Courcouronnes"]
                if row["reference_record_id"] == "231901"
            ]
            self.assertEqual(len(shared), 2)
            self.assertTrue(all(
                row["inhabitants_at_address"] == "2"
                and row["allocation_coefficient"] == "0.5"
                for row in shared
            ))

            csp = rows_by_city(files["consolidated_population_csp"])
            excluded = [
                row for row in csp["Paris"]
                if row["status"] == "CSP_HORS_REFERENTIEL"
            ]
            self.assertEqual(len(excluded), 2)
            self.assertTrue(all(
                not row["reference_record_id"] for row in excluded
            ))

            _, cleaned = read_csv_rows(files["cleaned_consommation_evry"])
            self.assertEqual(len(cleaned), 12)
            self.assertTrue(all(
                row["coherence_run_id"] == RUN_ID for row in cleaned
            ))
            _, rejected = read_csv_rows(files["rejected_consommation_iris"])
            self.assertTrue(all(row["reason"] for row in rejected))
            _, summary = read_csv_rows(files["execution_summary"])
            self.assertEqual(len(summary), 6)
            _, row_counts = read_csv_rows(files["output_row_counts"])
            self.assertTrue(all(row["validated"] == "True" for row in row_counts))
            self.assertEqual(
                source_hashes,
                {path: file_hash(path) for path in source_hashes},
            )

            persistent_paths = [
                Path(path) for path in files.values()
                if Path(path).is_file()
            ]
            first_hashes = {path: file_hash(path) for path in persistent_paths}
            run_pipeline(root)
            self.assertEqual(
                first_hashes,
                {path: file_hash(path) for path in persistent_paths},
            )


if __name__ == "__main__":
    unittest.main()
