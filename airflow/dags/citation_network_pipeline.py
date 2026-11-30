"""Airflow orchestration for the citation-network analytics project.

Airflow is the control plane. Dataset and graph computation run on the remote
EC2 host, where the repository, Hadoop/HDFS and Spark are installed.
"""

from __future__ import annotations

import os
import shlex
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlparse

from airflow.exceptions import AirflowException
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.ssh.operators.ssh import SSHOperator


SSH_CONN_ID = "citation_hadoop_ssh"
CONTRACT_VERSION = "1.0.0"
RUN_ID_TEMPLATE = "{{ run_id | replace(':', '-') | replace('+', '-') | replace('/', '-') }}"


def _setting(name: str) -> str:
    return os.environ.get(name, "").strip()


def _quoted(name: str) -> str:
    return shlex.quote(_setting(name))


def _validate_project_config() -> None:
    required = (
        "CNA_REMOTE_REPO_DIR",
        "CNA_RAW_INPUT_DIR",
        "CNA_LOCAL_STAGE_ROOT",
        "CNA_HDFS_DATA_ROOT",
        "CNA_HDFS_GRAPH_ROOT",
    )
    missing = [name for name in required if not _setting(name)]
    if not _setting("AIRFLOW_CONN_CITATION_HADOOP_SSH"):
        missing.append("AIRFLOW_CONN_CITATION_HADOOP_SSH")
    if missing:
        raise AirflowException(
            "Airflow project configuration is incomplete: "
            + ", ".join(missing)
            + ". Copy airflow/.env.example to airflow/.env and configure it."
        )

    connection_uri = _setting("AIRFLOW_CONN_CITATION_HADOOP_SSH")
    if "REPLACE_WITH" in connection_uri:
        raise AirflowException(
            "Replace the example SSH host in AIRFLOW_CONN_CITATION_HADOOP_SSH."
        )

    parsed_connection = urlparse(connection_uri)
    if parsed_connection.scheme != "ssh" or not parsed_connection.hostname or not parsed_connection.username:
        raise AirflowException(
            "AIRFLOW_CONN_CITATION_HADOOP_SSH must be an ssh:// URI with a username and host."
        )
    if parsed_connection.password:
        raise AirflowException(
            "Use a mounted SSH private key; do not place an SSH password in the connection URI."
        )
    try:
        if parsed_connection.port is not None and not 1 <= parsed_connection.port <= 65535:
            raise AirflowException("The SSH connection port must be between 1 and 65535.")
    except ValueError as exc:
        raise AirflowException("The SSH connection URI contains an invalid port.") from exc

    ssh_options = parse_qs(parsed_connection.query, keep_blank_values=True)
    key_files = ssh_options.get("key_file", [])
    if len(key_files) != 1 or not key_files[0].startswith("/"):
        raise AirflowException(
            "AIRFLOW_CONN_CITATION_HADOOP_SSH must reference one absolute key_file path."
        )

    def option_enabled(name: str) -> bool:
        return any(value.strip().lower() in {"1", "true", "yes", "on"} for value in ssh_options.get(name, []))

    if option_enabled("no_host_key_check"):
        raise AirflowException(
            "SSH host-key verification must remain enabled; do not set no_host_key_check=true."
        )
    if option_enabled("allow_host_key_change"):
        raise AirflowException(
            "SSH host-key changes must be rejected; do not set allow_host_key_change=true."
        )

    for name in ("CNA_REMOTE_REPO_DIR", "CNA_RAW_INPUT_DIR", "CNA_LOCAL_STAGE_ROOT"):
        if not _setting(name).startswith("/"):
            raise AirflowException(f"{name} must be an absolute path on the remote EC2 host.")

    for name in ("CNA_HDFS_DATA_ROOT", "CNA_HDFS_GRAPH_ROOT"):
        value = _setting(name)
        if not (value.startswith("hdfs://") or value.startswith("/")):
            raise AirflowException(f"{name} must be an HDFS URI or an absolute HDFS path.")

    configured_contract = _setting("CNA_DATA_CONTRACT_VERSION") or CONTRACT_VERSION
    if configured_contract != CONTRACT_VERSION:
        raise AirflowException(
            f"This DAG currently supports Data Contract {CONTRACT_VERSION}; "
            f"received {configured_contract}. Update the DAG only with an approved contract change."
        )


def _require_command(env_name: str) -> None:
    if not _setting(env_name):
        raise AirflowException(
            f"{env_name} is not configured. Do not bypass this gate: "
            "the module owner must hand off a tested entrypoint, arguments, "
            "output manifest and exit-code contract first."
        )
    if "\x00" in _setting(env_name):
        raise AirflowException(f"{env_name} contains an invalid NUL character.")


REMOTE_REPO = _quoted("CNA_REMOTE_REPO_DIR")
RAW_INPUT = _quoted("CNA_RAW_INPUT_DIR")
LOCAL_STAGE_ROOT = _quoted("CNA_LOCAL_STAGE_ROOT")
HDFS_DATA_ROOT = _quoted("CNA_HDFS_DATA_ROOT").rstrip("/")
HDFS_GRAPH_ROOT = _quoted("CNA_HDFS_GRAPH_ROOT")
DATA_CONTRACT = shlex.quote(_setting("CNA_DATA_CONTRACT_VERSION") or CONTRACT_VERSION)

GRAPH_ANALYTICS_COMMAND = _setting("CNA_GRAPH_ANALYTICS_COMMAND") or (
    "echo 'CNA_GRAPH_ANALYTICS_COMMAND is not configured; see docs/airflow/pipeline_dag.md' >&2; exit 78"
)
EVOLUTION_COMMAND = _setting("CNA_EVOLUTION_COMMAND") or (
    "echo 'CNA_EVOLUTION_COMMAND is not configured; see docs/airflow/pipeline_dag.md' >&2; exit 78"
)
DASHBOARD_CHECK_COMMAND = _setting("CNA_DASHBOARD_DATA_CHECK_COMMAND") or (
    "echo 'CNA_DASHBOARD_DATA_CHECK_COMMAND is not configured; see docs/airflow/pipeline_dag.md' >&2; exit 78"
)


INPUT_CHECK_COMMAND = f"""
set -Eeuo pipefail
REPO={REMOTE_REPO}
RAW={RAW_INPUT}

test -d "$RAW" || {{ echo "Raw input directory does not exist: $RAW" >&2; exit 2; }}
RAW_FILE="$(find "$RAW" -maxdepth 1 -type f -name 'dblp-ref-*.json' -print -quit)"
test -n "$RAW_FILE" || {{
  echo "No dblp-ref-*.json files found in $RAW" >&2
  exit 2
}}

test -f "$REPO/scripts/prepare_graph_data.py"
test -f "$REPO/scripts/graph/pipeline.py"
command -v python3 >/dev/null
command -v hdfs >/dev/null
command -v spark-submit >/dev/null
hdfs dfs -ls / >/dev/null

echo "Remote readiness check passed."
python3 --version
git -C "$REPO" rev-parse --short HEAD
hadoop version 2>&1
spark-submit --version 2>&1
"""

INGESTION_COMMAND = f"""
set -Eeuo pipefail
REPO={REMOTE_REPO}
RAW={RAW_INPUT}
STAGE_ROOT={LOCAL_STAGE_ROOT}
HDFS_ROOT={HDFS_DATA_ROOT}
CONTRACT={DATA_CONTRACT}
RUN_ID="{RUN_ID_TEMPLATE}"

LOCAL_RUN_DIR="$STAGE_ROOT/data/run_id=$RUN_ID"
HDFS_RUN_DIR="$HDFS_ROOT/runs/run_id=$RUN_ID"
HDFS_STAGING_DIR="$HDFS_ROOT/_staging/run_id=$RUN_ID"

mkdir -p "$STAGE_ROOT/data" "$STAGE_ROOT/sqlite" "$STAGE_ROOT/logs"

# Reuse a complete local run after an SSH disconnect; never overwrite published data.
if [ ! -s "$LOCAL_RUN_DIR/manifest.json" ]; then
  if [ -e "$LOCAL_RUN_DIR" ]; then
    echo "Incomplete local output exists at $LOCAL_RUN_DIR; inspect it before retrying." >&2
    exit 3
  fi
  python3 "$REPO/scripts/prepare_graph_data.py" \
    --input-dir "$RAW" \
    --output-dir "$LOCAL_RUN_DIR" \
    --contract-direction paper_to_ref \
    --data-contract-version "$CONTRACT" \
    --temp-dir "$STAGE_ROOT/sqlite"
fi

python3 - "$LOCAL_RUN_DIR/manifest.json" "$CONTRACT" <<'PY'
import json
import sys
from pathlib import Path

manifest = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
expected = sys.argv[2]
if manifest.get("data_contract_version") != expected:
    raise SystemExit("Data Contract version mismatch in ingestion manifest.")
if manifest.get("processing_status") != "SUCCESS":
    raise SystemExit("Ingestion manifest is not SUCCESS.")
if manifest.get("reference_direction_status") != "RESOLVED":
    raise SystemExit("Citation direction is not RESOLVED.")
if manifest.get("reference_direction_convention") != "citing_paper_id -> cited_paper_id":
    raise SystemExit("Unexpected citation edge direction.")
names = {{entry.get("filename") for entry in manifest.get("output_files", [])}}
required = {{"papers_clean.jsonl", "citation_edges_internal.jsonl", "reference_targets_unresolved.jsonl"}}
missing = required - names
if missing:
    raise SystemExit("Required ingestion outputs missing: " + ", ".join(sorted(missing)))
PY

LOCAL_MANIFEST_SHA="$(sha256sum "$LOCAL_RUN_DIR/manifest.json" | awk '{{print $1}}')"

if hdfs dfs -test -e "$HDFS_RUN_DIR/manifest.json"; then
  echo "Published HDFS data run already exists; validating its manifest checksum." >&2
elif hdfs dfs -test -e "$HDFS_RUN_DIR"; then
  echo "Incomplete HDFS published path exists at $HDFS_RUN_DIR; refusing to overwrite." >&2
  exit 3
else
  # Only the non-published _staging path is removed on retry.
  hdfs dfs -rm -r -f "$HDFS_STAGING_DIR" >/dev/null 2>&1 || true
  hdfs dfs -mkdir -p "$HDFS_STAGING_DIR"
  hdfs dfs -put "$LOCAL_RUN_DIR"/* "$HDFS_STAGING_DIR"/

  REMOTE_STAGED_SHA="$(hdfs dfs -cat "$HDFS_STAGING_DIR/manifest.json" | sha256sum | awk '{{print $1}}')"
  test "$LOCAL_MANIFEST_SHA" = "$REMOTE_STAGED_SHA" || {{
    echo "HDFS staging manifest checksum mismatch." >&2
    exit 4
  }}

  hdfs dfs -test -s "$HDFS_STAGING_DIR/papers_clean.jsonl"
  hdfs dfs -test -s "$HDFS_STAGING_DIR/citation_edges_internal.jsonl"
  hdfs dfs -mkdir -p "$(dirname "$HDFS_RUN_DIR")"
  hdfs dfs -mv "$HDFS_STAGING_DIR" "$HDFS_RUN_DIR"
fi

REMOTE_MANIFEST_SHA="$(hdfs dfs -cat "$HDFS_RUN_DIR/manifest.json" | sha256sum | awk '{{print $1}}')"
test "$LOCAL_MANIFEST_SHA" = "$REMOTE_MANIFEST_SHA" || {{
  echo "Published HDFS manifest checksum differs from local manifest." >&2
  exit 4
}}
hdfs dfs -test -s "$HDFS_RUN_DIR/papers_clean.jsonl"
hdfs dfs -test -s "$HDFS_RUN_DIR/citation_edges_internal.jsonl"

# This small path is the only value returned through XCom.
printf '%s\\n' "$HDFS_RUN_DIR/manifest.json"
"""

GRAPH_CONSTRUCTION_COMMAND = f"""
set -Eeuo pipefail
REPO={REMOTE_REPO}
STAGE_ROOT={LOCAL_STAGE_ROOT}
HDFS_GRAPH_ROOT={HDFS_GRAPH_ROOT}
CONTRACT={DATA_CONTRACT}
RUN_ID="{RUN_ID_TEMPLATE}"
SOURCE_MANIFEST="{{{{ ti.xcom_pull(task_ids='ingestion_cleaning') }}}}"

test -n "$SOURCE_MANIFEST" || {{ echo "Missing ingestion manifest XCom." >&2; exit 2; }}
mkdir -p "$STAGE_ROOT/logs"
RESULT_JSON="$STAGE_ROOT/logs/graph-$RUN_ID-result.json"
SPARK_LOG="$STAGE_ROOT/logs/graph-$RUN_ID-spark.log"

set +e
spark-submit "$REPO/scripts/graph/pipeline.py" \
  --source-manifest "$SOURCE_MANIFEST" \
  --output-root "$HDFS_GRAPH_ROOT" \
  --data-contract-version "$CONTRACT" \
  >"$RESULT_JSON" 2>"$SPARK_LOG"
STATUS=$?
set -e

cat "$SPARK_LOG" >&2
if [ "$STATUS" -ne 0 ]; then
  cat "$RESULT_JSON" >&2 || true
  exit "$STATUS"
fi

python3 - "$RESULT_JSON" <<'PY'
import json
import sys
from pathlib import Path

result = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
status = result.get("validation_status")
if status not in {{"SUCCESS", "PASS_WITH_WARNINGS"}}:
    raise SystemExit(f"Graph validation not publishable: {{status}}")
published_path = result.get("published_path")
if not published_path:
    raise SystemExit("Graph job returned no published_path.")
print(published_path)
PY
"""


with DAG(
    dag_id="citation_network_pipeline",
    description="Orchestrate the HDFS/Spark citation analytics pipeline over SSH.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "project-lead",
        "retries": 0,
    },
    tags=["citation-network", "hadoop", "spark", "orchestration"],
) as dag:
    project_config_check = PythonOperator(
        task_id="project_config_check",
        python_callable=_validate_project_config,
        do_xcom_push=False,
    )

    input_check = SSHOperator(
        task_id="input_check",
        ssh_conn_id=SSH_CONN_ID,
        command=INPUT_CHECK_COMMAND,
        conn_timeout=10,
        cmd_timeout=300,
        execution_timeout=timedelta(minutes=5),
        retries=1,
        retry_delay=timedelta(minutes=2),
        do_xcom_push=False,
    )

    ingestion_cleaning = SSHOperator(
        task_id="ingestion_cleaning",
        ssh_conn_id=SSH_CONN_ID,
        command=INGESTION_COMMAND,
        conn_timeout=10,
        cmd_timeout=4 * 60 * 60,
        execution_timeout=timedelta(hours=4),
        retries=0,
        do_xcom_push=True,
    )

    graph_construction_validation = SSHOperator(
        task_id="graph_construction_validation",
        ssh_conn_id=SSH_CONN_ID,
        command=GRAPH_CONSTRUCTION_COMMAND,
        conn_timeout=10,
        cmd_timeout=6 * 60 * 60,
        execution_timeout=timedelta(hours=6),
        retries=0,
        do_xcom_push=True,
    )

    graph_analytics_config_check = PythonOperator(
        task_id="graph_analytics_config_check",
        python_callable=_require_command,
        op_kwargs={"env_name": "CNA_GRAPH_ANALYTICS_COMMAND"},
        do_xcom_push=False,
    )

    graph_analytics = SSHOperator(
        task_id="graph_analytics",
        ssh_conn_id=SSH_CONN_ID,
        command=GRAPH_ANALYTICS_COMMAND,
        conn_timeout=10,
        cmd_timeout=6 * 60 * 60,
        execution_timeout=timedelta(hours=6),
        retries=0,
        do_xcom_push=True,
    )

    evolution_config_check = PythonOperator(
        task_id="evolution_config_check",
        python_callable=_require_command,
        op_kwargs={"env_name": "CNA_EVOLUTION_COMMAND"},
        do_xcom_push=False,
    )

    evolution_data_generation = SSHOperator(
        task_id="evolution_data_generation",
        ssh_conn_id=SSH_CONN_ID,
        command=EVOLUTION_COMMAND,
        conn_timeout=10,
        cmd_timeout=6 * 60 * 60,
        execution_timeout=timedelta(hours=6),
        retries=0,
        do_xcom_push=True,
    )

    dashboard_config_check = PythonOperator(
        task_id="dashboard_config_check",
        python_callable=_require_command,
        op_kwargs={"env_name": "CNA_DASHBOARD_DATA_CHECK_COMMAND"},
        do_xcom_push=False,
    )

    dashboard_data_check = SSHOperator(
        task_id="dashboard_data_check",
        ssh_conn_id=SSH_CONN_ID,
        command=DASHBOARD_CHECK_COMMAND,
        conn_timeout=10,
        cmd_timeout=900,
        execution_timeout=timedelta(minutes=15),
        retries=1,
        retry_delay=timedelta(minutes=2),
        do_xcom_push=False,
    )

    (
        project_config_check
        >> input_check
        >> ingestion_cleaning
        >> graph_construction_validation
        >> graph_analytics_config_check
        >> graph_analytics
        >> evolution_config_check
        >> evolution_data_generation
        >> dashboard_config_check
        >> dashboard_data_check
    )
