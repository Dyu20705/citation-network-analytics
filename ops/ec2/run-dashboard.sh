#!/usr/bin/env bash
# Khởi chạy Dashboard (Evolution + SQLite Graph Explorer) từ con trỏ latest_demo.json do Airflow tạo ra.
set -euo pipefail

if [ -f /opt/cna/config/cna-env.sh ]; then
  # shellcheck disable=SC1091
  source /opt/cna/config/cna-env.sh
fi

APP_DIR="${CNA_APP_DIR:-/opt/cna/releases/app/citation-network-analytics}"
DEMO_POINTER="${CNA_DEMO_POINTER:-/opt/cna/shared/dashboard/latest_demo.json}"
HOST="${CNA_DASHBOARD_HOST:-127.0.0.1}"
PORT="${CNA_DASHBOARD_PORT:-8090}"

if [ ! -f "${DEMO_POINTER}" ]; then
  echo "ERROR: Demo pointer not found at ${DEMO_POINTER}." >&2
  echo "Run the Airflow DAG 'cna_citation_pipeline' at least once to generate Evolution + SQLite Graph Explorer outputs." >&2
  exit 1
fi

cd "${APP_DIR}"
exec python -m scripts.evolution.dashboard \
  --demo-pointer "${DEMO_POINTER}" \
  --host "${HOST}" \
  --port "${PORT}"
