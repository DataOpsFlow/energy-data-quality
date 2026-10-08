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
└── data/                 # data files                         TODO: VERIFY contents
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

## Environment variables

| Variable | Where | Meaning |
|---|---|---|
| `AIRFLOW_UID` | `.env` | Host uid used for `user:` in compose. Get it with `id -u`. |
| `AIRFLOW__CORE__LOAD_EXAMPLES=False` | compose | Do not load example DAGs |
| `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=admin:admin` | compose | Username `admin` with role `admin` |
| `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE` | compose | `/opt/airflow/auth/passwords.json` |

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
