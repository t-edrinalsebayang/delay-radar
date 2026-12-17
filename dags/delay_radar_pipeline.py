"""Airflow DAG: extract-load, then dbt build.

Two tasks run in order. dbt only starts if extract-load succeeded, so a failed
load never leads to a build on stale raw data.

Each run makes one Aviationstack request per departure airport. Size the
schedule (PIPELINE_CRON, default daily 06:00 Asia/Jakarta) to your plan's
monthly request quota.

Locally (src/delay_radar/airflow.sh) both tasks call `uv run --project ...`,
so the loader and dbt each keep their own dependency set, separate from
Airflow's. In the Workspace Docker Airflow, docker-compose.yml sets
DELAY_RADAR_VENV and the tasks use that venv (it has dbt and the loader's
libraries) instead, since the image has no uv.
"""

import os
import shlex
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task
from dotenv import load_dotenv

ROOT = Path(os.getenv("DELAY_RADAR_ROOT") or Path(__file__).resolve().parents[1])
DBT_DIR = ROOT / "delay_radar_transformation"
VENV = os.getenv("DELAY_RADAR_VENV")  # set in Docker; unset means use uv
load_dotenv(ROOT / ".env")  # lets the DAG processor read PIPELINE_CRON

# Each task loads .env itself, so it works however Airflow was started.
# In Docker, DELAY_RADAR_CLICKHOUSE_* then replace the laptop-only
# CLICKHOUSE_HOST/PORT from .env with the container name and inner port.
PREAMBLE = (
    f"cd {shlex.quote(str(ROOT))} && "
    "if [ -f .env ]; then set -a; . ./.env; set +a; fi && "
    'export CLICKHOUSE_HOST="${DELAY_RADAR_CLICKHOUSE_HOST:-$CLICKHOUSE_HOST}" '
    'CLICKHOUSE_PORT="${DELAY_RADAR_CLICKHOUSE_PORT:-$CLICKHOUSE_PORT}"'
)

if VENV:
    EXTRACT_CMD = f"PYTHONPATH=extract-load/src {VENV}/bin/python -m extract_load.main"
    DBT_CMD = f"{VENV}/bin/dbt build"
else:
    EXTRACT_CMD = "uv run --project extract-load extract-load"
    DBT_CMD = "uv run --project delay_radar_transformation dbt build"


@dag(
    dag_id="delay_radar_pipeline",
    description="Aviationstack -> ClickHouse raw -> dbt silver and gold",
    schedule=os.getenv("PIPELINE_CRON", "0 6 * * *"),
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "delay-radar"},
    tags=["delay-radar", "aviationstack", "clickhouse", "dbt"],
    doc_md=__doc__,
)
def delay_radar_pipeline():
    @task.bash(retries=2, retry_delay=timedelta(seconds=60))
    def extract_load() -> str:
        return f"{PREAMBLE} && {EXTRACT_CMD}"

    @task.bash
    def dbt_build() -> str:
        return (
            f"{PREAMBLE} && {DBT_CMD} "
            f"--project-dir {shlex.quote(str(DBT_DIR))} "
            f"--profiles-dir {shlex.quote(str(DBT_DIR))}"
        )

    extract_load() >> dbt_build()


delay_radar_pipeline()
