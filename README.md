# Airflow 3 Local Development Project

A lightweight, containerized local development environment for **Apache Airflow 3.3.2** powered by Docker Compose, PostgreSQL, and Redis.

---

## 🛠️ Project Architecture

This setup uses the **CeleryExecutor** architecture, making it production-like and robust for scaling workers locally. The stack consists of:

* **`postgres`**: The metadata database for Airflow (PostgreSQL 16).
* **`redis`**: The message broker used by Celery.
* **`airflow-apiserver`**: The API server and web UI interface.
* **`airflow-scheduler`**: Manages and triggers scheduled workflows.
* **`airflow-worker`**: Executes the actual task workloads.
* **`airflow-triggerer`**: Handles deferred/asynchronous tasks.

---

## 🚀 Getting Started

### Prerequisites

* [Docker](https://www.docker.com/) & [Docker Compose](https://docs.docker.com/compose/) installed on your machine.
* At least **4GB of RAM** allocated to Docker.

### 1. Project Initialization & Folders

Ensure you have the required directory structure in your project root:

```bash
mkdir -p ./dags ./logs ./config ./plugins

```

### 2. Configure Environment Variables

Create a `.env` file in the root directory to handle user permissions correctly:

* **Linux / macOS:**
```bash
echo "AIRFLOW_UID=$(id -u)" > .env

```


* **Windows (PowerShell):**
```powershell
echo "AIRFLOW_UID=50000" > .env

```



### 3. Initialize the Database

Run the initialization container to set up the database schemas:

```bash
docker compose up airflow-init

```

### 4. Start the Environment

Launch all services in the background:

```bash
docker compose up -d

```

### 5. Create an Admin User

If you haven't already, create your administrator account via the command line:

```bash
docker compose exec airflow-apiserver airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin

```

---

## 🌐 Accessing the Airflow UI

1. Open your browser and go to: **`http://localhost:8080`**
2. Log in using your credentials:
* **Username:** `admin`
* **Password:** `admin`



---

## 📁 Adding Custom DAGs

Drop your Python pipeline definition files into the **`./dags/`** folder. Airflow will automatically detect and list them on the web interface.

### Example DAG (`./dags/sample_dag.py`)

```python
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

with DAG(
    dag_id='sample_welcome_dag',
    description='A simple test pipeline',
    schedule=timedelta(days=1),
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:
    
    hello_task = BashOperator(
        task_id='say_hello',
        bash_command='echo "Hello from Airflow 3!"',
    )

```



