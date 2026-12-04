# Airflow

Local Apache Airflow environment (Docker Compose) used to orchestrate a Data project.

## Overview

- Runs Airflow in a single container with `airflow standalone` (API server, scheduler, dag-processor, triggerer in one process group).
- Your code is mounted from the host: `dags/`, `seeds/`, `data/`.
- Login uses Airflow 3's Simple Auth Manager with a user `admin` whose password is stored in `auth/passwords.json`.

## Architecture

```
 host                                   container (apache/airflow, "standalone")
 ./dags   ──────────────────────────▶   /opt/airflow/dags      ─▶ dag-processor ─▶ metadata DB
 ./seeds  ──────────────────────────▶   /opt/airflow/seeds                              │
 ./data   ──────────────────────────▶   /opt/airflow/data      scheduler / triggerer ◀──┘
 ./auth   ──────────────────────────▶   /opt/airflow/auth      api-server :8080 ◀── browser
```

## Project structure

```
airflow/
├── README.md             # this file
├── docker-compose.yml    # Airflow service, ports, env, volumes
├── .env.example          # AIRFLOW_UID for the container user
├── .gitignore            # keeps .env and auth/passwords.json out of git
├── entry_point.sh        # prepare folders, start compose, wait for :8080
├── auth/passwords.json   # admin password (created by you or by Airflow)
├── dags/                 # Airflow DAGs                       TODO: VERIFY contents
├── seeds/                # seed files (dbt seeds?)            TODO: VERIFY contents
├── data/                 # input/output data       TODO: VERIFY contents
├── scripts/              # scripts such as: Synthetic data generator..etc
```

## Prerequisites

- Linux/macOS host with Docker Engine and the Docker Compose plugin (`docker compose version` must work).
- Your user can run `docker` without sudo.
- Free port 8080.
- Git, curl.

## Installation (fresh machine)

```bash
git clone <repository>        # TODO: VERIFY repository URL
cd airflow
cp .env.example .env
sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env   # container user must match your host uid
mkdir -p auth dags seeds data
chmod -R a+rwX auth                                       # Airflow opens passwords.json in append mode
```

### Custom admin password (optional, before first start)

```bash
echo '{"admin": "ChooseYourPassword"}' > auth/passwords.json
chmod a+rw auth/passwords.json
```

If you skip this, Airflow generates a random password and writes it to `auth/passwords.json`.

## Python environment and data

Create the virtual environment and install the dependencies from the lock file:

```bash
uv sync
```

Generate the synthetic datasets (with deliberate quality anomalies):

```bash
uv run scripts/generate_data.py --out data/raw --seed 42
```

This writes the S1 to S4 CSV files and `_anomalies_log.json`, the ground truth
of injected anomalies, into `data/raw/`. The same seed always gives the same
files. The generated raw data is committed to the repository, so you only need
to regenerate it if you change the script.

## Environment variables

| Variable                                               | Where   | Meaning                                                                                                                   |
| ------------------------------------------------------ | ------- | ------------------------------------------------------------------------------------------------------------------------- |
| `AIRFLOW_UID`                                          | `.env`  | Host uid used for `user:` in compose. Get it with `id -u`.                                                                |
| `HOME`                                                 | compose | Keeps Airflow's image-local Python installation available when `AIRFLOW_UID` is a host user that exists in the container. |
| `AIRFLOW__CORE__LOAD_EXAMPLES=False`                   | compose | Do not load example DAGs                                                                                                  |
| `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=admin:admin` | compose | Username `admin` with role `admin`                                                                                        |
| `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE`    | compose | `/opt/airflow/auth/passwords.json`                                                                                        |

No secrets are stored in this repo.

## Running

```bash
chmod +x entry_point.sh
./entry_point.sh
```

Or manually: `docker compose up -d`. Open <http://localhost:8080>, user `admin`, password from `cat auth/passwords.json`.

First start can take 1-2 minutes (DB migrations).

## Verification

```bash
docker compose ps            # STATUS: Up
curl -sI http://localhost:8080/ | head -1   # an HTTP status line (200/3xx)
cat auth/passwords.json      # admin password
```

Then log in at <http://localhost:8080> and check your DAGs appear (`TODO: VERIFY` names). Tests: `TODO: VERIFY` (none shown in the conversation).

## Inter-source coherence DAG

The single DAG `dq_coherence_inter_sources` validates the relationships among
the six CSV files in `data/raw/`. It uses Airflow 3's `airflow.sdk` TaskFlow API
and three parallel TaskGroups:

1. `consommation_iris`: city-scoped street matching; Paris resolves shared
   streets using the IRIS postal-code reference, while Évry strips only known
   street-type prefixes.
2. `population_consommation`: parses addresses and matches city, house number,
   suffix, and the full normalised street. It records people per matched point
   and an equal per-person allocation coefficient.
3. `population_csp`: applies an exact Paris label-to-ID mapping and validates
   Évry's integer IDs against `csp.csv`.

The 17 visible tasks start with `check_input_files` and `prepare_data`, which
validate the six files and create run-scoped copies under
`data/staging/dq_coherence_inter_sources/<run-id>/`. Raw files are read-only.
Each relationship TaskGroup keeps the city-specific operations separate and
exports CSV decisions. The three groups converge into consolidation,
rejections, metrics, metamodel updates, and final validation/export. Tasks
exchange only small context and CSV path metadata through XCom; they never
pass DataFrames. Cleaned source tables retain every original row and value
under `data/output/coherence/cleaned/<run-id>/`.

### Matching and metrics

Comparison keys are temporary: accents, case, and whitespace are normalised;
street-type prefixes are removed from both Évry keys; postal-code variants such
as `750050` are normalised only for comparison. Paris `BROCA` references remain
distinct (`Croulebarbe 7` / `75013` and `Val de Grace 1` / `75005`); a `75005`
consumption row is therefore not assigned to `Croulebarbe 7`. Population CSP
categories `Étudiant` and `Retraitée` stay in the population output with status
`CSP_HORS_REFERENTIEL` and no invented ID.

Mapping statuses are `MATCH_UNIQUE`, `SANS_CORRESPONDANCE`,
`CORRESPONDANCE_AMBIGUE`, `ADRESSE_MANQUANTE`, `CSP_HORS_REFERENTIEL`,
`CSP_ID_INVALIDE`, and `CSP_MANQUANTE`. Missing values are distinct from
unmatched values. The coherence denominator is every source record in the
relationship, including records with missing addresses and CSP categories
outside the reference. Thus Évry's four missing population addresses remain in
the denominator, as do the two out-of-reference Paris CSP categories.

Each city/relationship metric reports controlled records, unique matches,
unmatched/ambiguous/missing/out-of-reference counts, rate, threshold, and
status. The threshold is 90%; falling below it emits a visible `WARN` but does
not fail the Airflow task. Missing inputs, invalid schemas, processing errors,
and persistence errors fail the run.

### Airflow task graph

```mermaid
flowchart LR
    check_input_files --> prepare_data

    subgraph ci["consommation_iris"]
      direction TB
      match_paris_iris --> export_iris_mapping
      match_evry_iris --> export_iris_mapping
    end
    subgraph pc["population_consommation"]
      direction TB
      match_paris_addresses --> calculate_shared_address_allocation
      match_evry_addresses --> calculate_shared_address_allocation
      calculate_shared_address_allocation --> export_population_consumption_mapping
    end
    subgraph csp["population_csp"]
      direction TB
      map_paris_csp --> export_population_csp_mapping
      validate_evry_csp --> export_population_csp_mapping
    end

    prepare_data --> match_paris_iris
    prepare_data --> match_evry_iris
    prepare_data --> match_paris_addresses
    prepare_data --> match_evry_addresses
    prepare_data --> map_paris_csp
    prepare_data --> validate_evry_csp

    export_iris_mapping --> consolidate_coherence_results
    export_population_consumption_mapping --> consolidate_coherence_results
    export_population_csp_mapping --> consolidate_coherence_results
    consolidate_coherence_results --> export_rejections
    export_rejections --> calculate_coherence_metrics
    consolidate_coherence_results --> calculate_coherence_metrics
    calculate_coherence_metrics --> update_csv_metamodel
    update_csv_metamodel --> validate_and_export_results
    consolidate_coherence_results --> validate_and_export_results
    export_rejections --> validate_and_export_results
    calculate_coherence_metrics --> validate_and_export_results
```

### Outputs and audit

The DAG stores the latest relationship outputs together under
`data/output/coherence/`. Mapping, rejection, metric, and cleaned-source rows
carry the Airflow run ID and logical timestamp; metamodel evaluations use
deterministic IDs and their evaluation timestamp:

- `data/output/coherence/mappings/*_mapping.csv`
- `data/output/coherence/rejected/coherence_*.csv`
- `data/output/coherence/metrics/coherence_metrics.csv`
- `data/output/coherence/metrics/coherence_execution_summary.csv`
- `data/output/coherence/cleaned/<run-id>/<source>.csv`
- `data/output/coherence/audit/Evaluation.csv`
- `data/output/coherence/audit/Objet_evalue.csv`

Run-specific intermediate CSVs remain separate under
`data/staging/dq_coherence_inter_sources/<run-id>/`.

Mappings include stable source row numbers (CSV line numbers), original IDs and
values, candidate counts/IDs, matching evidence, and status. Rejection CSVs
contain every non-unique or out-of-reference decision with its reason and
candidate evidence. Source row numbers are deterministic and do not replace or
invent source identifiers.

The CSV metamodel is `data/output/coherence/audit/Evaluation.csv` and
`data/output/coherence/audit/Objet_evalue.csv`, using the project fields `ID`,
`facteur`, `datetime`, `metrique`, `resultat`, `total_conformes`, `total_lignes`, and
`ID`/`Source`/`Attribut`/`ID_Evaluation`/`Réf`. Evaluations and their source /
reference objects are upserted by deterministic IDs, so retries of a run do not
add duplicate audit entries. Relationship decision CSVs and metrics are
replaced atomically on each run.

### Verified source-data results

Integration checks on the repository's current raw CSVs produce:

| Relationship | City | Valid / controlled | Rate | Status |
|---|---|---:|---:|---|
| Consommation → IRIS | Paris | 13 / 13 | 100.00% | OK |
| Consommation → IRIS | Évry-Courcouronnes | 8 / 12 | 66.67% | WARN |
| Population → Consommation | Paris | 12 / 12 | 100.00% | OK |
| Population → Consommation | Évry-Courcouronnes | 7 / 12 | 58.33% | WARN |
| Population → CSP | Paris | 10 / 12 | 83.33% | WARN |
| Population → CSP | Évry-Courcouronnes | 12 / 12 | 100.00% | OK |

The four Évry consumption-to-IRIS rejections are the three Voltaire records and
one Pierre et Marie Curie record. The Évry population-to-consumption result
contains four `ADRESSE_MANQUANTE` rows and one unmatched `2bis rue Voltaire`;
the suffix is not collapsed to house number 2. The source includes both
distinct BROCA IRIS records, and the current data supports `Val de Grace 1` for
postal code `75005`. No presentation deck with an alternate survivorship
decision was present in the repository.

### Running and testing

Trigger the DAG from the Airflow container:

```bash
docker compose exec airflow-webserver airflow dags trigger dq_coherence_inter_sources
```

Run the CSV-backed unit/integration checks from the repository root:

```bash
PYTHONPATH=dags python3 -m unittest discover -s tests -p 'test_coherence_relationships.py' -v
```

The tests verify expected results against the actual source CSVs, BROCA
disambiguation, suffix and missing-address statuses, shared-address
allocations, idempotent outputs, and that raw file contents are unchanged.
