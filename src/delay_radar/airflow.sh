#!/usr/bin/env bash
# Run an Airflow command with this project's settings.
#   bash src/delay_radar/airflow.sh                                  # start a local Airflow (standalone)
#   bash src/delay_radar/airflow.sh dags test delay_radar_pipeline   # run the DAG once, no scheduler
#   bash src/delay_radar/airflow.sh dags list-import-errors          # check the DAG parses
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

if [ -f .env ]; then
  set -a; source .env; set +a
fi

export AIRFLOW_HOME="${AIRFLOW_HOME:-$ROOT/airflow_home}"
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

exec uv run airflow "${@:-standalone}"
