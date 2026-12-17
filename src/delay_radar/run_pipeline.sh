#!/usr/bin/env bash
# Run extract-load, then dbt build. Manual alternative to the Airflow DAG.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

if [ -f .env ]; then
  set -a; source .env; set +a
fi

uv run --project extract-load extract-load
uv run --project delay_radar_transformation dbt build \
  --project-dir delay_radar_transformation \
  --profiles-dir delay_radar_transformation
