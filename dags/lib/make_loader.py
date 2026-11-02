import os

import duckdb
from lib.log import get_logger, step

from airflow.sdk import task

RAW_DIR = '/opt/airflow/data/raw'
STAGING_DIR = '/opt/airflow/data/staging'


def make_loader(table: str):
    @task(task_id=f"load_{table}")
    def _load():
        log = get_logger()
        src = f"{RAW_DIR}/{table}.csv"
        dst = f"{STAGING_DIR}/{table}.duckdb"
        log.info("Loader '%s' | source=%s | target=%s", table, src, dst)

        with step(log, "check source file"):
            if not os.path.isfile(src):
                raise FileNotFoundError(f"CSV introuvable : {src}")
            log.info("source size = %d bytes", os.path.getsize(src))

        with step(log, "prepare staging directory", path=STAGING_DIR):
            os.makedirs(STAGING_DIR, exist_ok=True)

        conn = None
        try:
            with step(log, "open DuckDB file", path=dst):
                conn = duckdb.connect(dst)

            with step(log, "CREATE OR REPLACE TABLE from CSV", table=table):
                conn.execute(
                    f"CREATE OR REPLACE TABLE {table} AS "
                    f"SELECT * FROM read_csv_auto('{src}')"
                )

            with step(log, "post-load checks"):
                rows = conn.execute(
                    f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                log.info("rows loaded = %d", rows)
                if rows == 0:
                    log.warning("table '%s' is EMPTY after load", table)
                for col in conn.execute(f"DESCRIBE {table}").fetchall():
                    log.info("  column %-20s %s", col[0], col[1])
        finally:
            if conn is not None:
                conn.close()
                log.info("connection closed")

        log.info("Loader '%s' finished OK", table)
    return _load()
