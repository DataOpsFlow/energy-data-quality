"""Filesystem paths shared by Airflow DAGs."""

from pathlib import Path

DATA_DIR = Path("/opt/airflow/data")
RAW_DIR = DATA_DIR / "raw"
STAGING_DIR = DATA_DIR / "staging"
