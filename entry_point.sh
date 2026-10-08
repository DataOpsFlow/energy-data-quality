#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

# 1. Dependencies
command -v docker >/dev/null || { echo "ERROR: docker not found"; exit 1; }
docker compose version >/dev/null 2>&1 || { echo "ERROR: docker compose plugin not found"; exit 1; }

# 2. Config: create .env with the current uid if missing
if [ ! -f .env ]; then
  echo "AIRFLOW_UID=$(id -u)" > .env
fi

# 3. Folders mounted into the container (must be writable by AIRFLOW_UID)
mkdir -p auth dags seeds data
chmod -R a+rwX auth

# 4. Start
docker compose up -d

# 5. Wait for the API server (max ~3 min; first start runs DB migrations)
for _ in $(seq 1 36); do
  if curl -sf -o /dev/null http://localhost:8080/; then
    echo "Airflow is up: http://localhost:8080"
    echo "Login: admin / password stored in ./auth/passwords.json"
    exit 0
  fi
  sleep 5
done

echo "ERROR: Airflow did not answer on :8080. Run: docker compose logs airflow-webserver | grep api-server | tail -12"
exit 1
