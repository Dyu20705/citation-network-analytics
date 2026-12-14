"""Citation Network Analytics orchestration DAG for Airflow 3.4.0.

- Invokes member CLIs via BashOperator and Spark-on-YARN (control plane only).
- Serializes Spark stages with `spark_pool` (1 slot) and limits runs/tasks to 1.
- Passes immutable manifest paths and run IDs via small JSON XCom payloads.
- Fails fast with `set -euo pipefail` and manifest/contract validation.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import math
import re
from textwrap import dedent
from typing import Any

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

DEFAULT_APP_DIR = "/opt/cna/releases/app/citation-network-analytics"
DEFAULT_RAW_DIR = "/opt/cna/shared/data/raw/aminer-v10-sample"
DEFAULT_SHARED_ROOT = "/opt/cna/shared"
DEFAULT_HDFS_ROOT = "/cna"

PARAM_PATTERNS: dict[str, str] = {
    "raw_dir": r"^/opt/cna/shared/data/raw/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*$",
    "handoff_id": r"^(?:[A-Za-z0-9][A-Za-z0-9._-]{0,127})?$",
    "existing_handoff_manifest": r"^(?:(?:hdfs://[A-Za-z0-9.:-]+)?/cna(?:_[A-Za-z0-9_-]+)?/[A-Za-z0-9_./=-]+)?$",
    "data_contract_version": r"^[0-9]+\.[0-9]+\.[0-9]+$",
    "hdfs_root": r"^/cna(?:_[A-Za-z0-9_-]+|/[A-Za-z0-9_/-]+)?$",
    "driver_memory": r"^[1-9][0-9]*[gmGM]$",
}

_PATH_PARAMS = {"raw_dir", "existing_handoff_manifest", "hdfs_root"}

_INT_PARAM_BOUNDS: dict[str, tuple[int, int | None]] = {
    "shuffle_partitions": (1, 64),
    "target_part_mib": (16, 512),
    "progress_interval": (100, None),
    "pagerank_max_iter": (1, 200),
    "min_term_papers": (1, None),
    "max_terms": (1, 500),
    "top_k_papers": (1, 50),
    "max_bundle_bytes": (16 * 1024 * 1024, 128 * 1024 * 1024),
    "max_disk_pct": (50, 95),
}


def validate_dag_params(params: dict[str, Any]) -> None:
    """Validate DAG runtime parameters against strict allowlist patterns and bounds."""
    for name, pattern in PARAM_PATTERNS.items():
        if name not in params:
            continue
        raw = params[name]
        if not isinstance(raw, str):
            raise ValueError(f"Parameter {name!r} must be a string, got {type(raw).__name__}")
        if name in _PATH_PARAMS and ".." in raw:
            raise ValueError(f"Parameter {name!r} must not contain '..': {raw!r}")
        if not re.fullmatch(pattern, raw):
            raise ValueError(f"Parameter {name!r} failed validation ({pattern}): {raw!r}")

    for name, (min_val, max_val) in _INT_PARAM_BOUNDS.items():
        if name not in params:
            continue
        try:
            val = int(params[name])
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Parameter {name!r} must be an integer: {params[name]!r}") from exc
        if val < min_val or (max_val is not None and val > max_val):
            raise ValueError(f"Parameter {name!r} out of range [{min_val}, {max_val}]: {val}")

    if "pagerank_tol" in params:
        try:
            tol = float(params["pagerank_tol"])
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Parameter 'pagerank_tol' must be numeric: {params['pagerank_tol']!r}") from exc
        if not math.isfinite(tol) or not (0 < tol <= 1):
            raise ValueError(f"Parameter 'pagerank_tol' must be finite and in (0, 1], got {tol}")

    if "pagerank_strict_convergence" in params:
        strict = params["pagerank_strict_convergence"]
        if isinstance(strict, str):
            if strict.lower() not in {"true", "false"}:
                raise ValueError(f"Parameter 'pagerank_strict_convergence' invalid: {strict!r}")
        elif not isinstance(strict, bool):
            raise ValueError(
                f"Parameter 'pagerank_strict_convergence' must be bool, got {type(strict).__name__}"
            )


COMMON_PARAM_ENV: dict[str, str] = {
    "APP_DIR": DEFAULT_APP_DIR,
    "RAW_DIR": "{{ params.raw_dir }}",
    "CUSTOM_HANDOFF_ID": "{{ params.handoff_id }}",
    "EXISTING_MANIFEST": "{{ params.existing_handoff_manifest }}",
    "CONTRACT_VER": "{{ params.data_contract_version }}",
    "HDFS_ROOT": "{{ params.hdfs_root }}",
    "SHARED_ROOT": DEFAULT_SHARED_ROOT,
    "DRIVER_MEMORY": "{{ params.driver_memory }}",
    "SHUFFLE_PARTITIONS": "{{ params.shuffle_partitions }}",
    "TARGET_PART_MIB": "{{ params.target_part_mib }}",
    "PROGRESS_INTERVAL": "{{ params.progress_interval }}",
    "PAGERANK_MAX_ITER": "{{ params.pagerank_max_iter }}",
    "PAGERANK_TOL": "{{ params.pagerank_tol }}",
    "PAGERANK_STRICT": "{{ params.pagerank_strict_convergence }}",
    "MIN_TERM_PAPERS": "{{ params.min_term_papers }}",
    "MAX_TERMS": "{{ params.max_terms }}",
    "TOP_K_PAPERS": "{{ params.top_k_papers }}",
    "MAX_BUNDLE_BYTES": "{{ params.max_bundle_bytes }}",
    "MAX_DISK_PCT": "{{ params.max_disk_pct }}",
}

COMMON_ENV_PREAMBLE = dedent(
    """\
    set -euo pipefail
    source /opt/cna/config/cna-env.sh
    python - <<'PY'
    import os, re, sys

    checks = {
        "APP_DIR": (r"^/opt/cna/releases/app/citation-network-analytics$", False),
        "RAW_DIR": (r"^/opt/cna/shared/data/raw/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*$", True),
        "CUSTOM_HANDOFF_ID": (r"^(?:[A-Za-z0-9][A-Za-z0-9._-]{0,127})?$", False),
        "EXISTING_MANIFEST": (r"^(?:(?:hdfs://[A-Za-z0-9.:-]+)?/cna(?:_[A-Za-z0-9_-]+)?/[A-Za-z0-9_./=-]+)?$", True),
        "CONTRACT_VER": (r"^[0-9]+\.[0-9]+\.[0-9]+$", False),
        "HDFS_ROOT": (r"^/cna(?:_[A-Za-z0-9_-]+|/[A-Za-z0-9_/-]+)?$", True),
        "SHARED_ROOT": (r"^/opt/cna/shared$", False),
        "DRIVER_MEMORY": (r"^[1-9][0-9]*[gmGM]$", False),
    }
    for env_key, (pattern, forbid_dotdot) in checks.items():
        val = os.environ.get(env_key, "")
        if forbid_dotdot and ".." in val:
            print(f"ERROR: Unsafe '..' in {env_key}: {val!r}", file=sys.stderr)
            sys.exit(2)
        if not re.fullmatch(pattern, val):
            print(f"ERROR: Invalid {env_key}: {val!r}", file=sys.stderr)
            sys.exit(2)
    PY
    python - <<'PY'
    import os
    from pathlib import Path
    import sys

    expected = Path("/opt/cna/releases/app/citation-network-analytics")
    candidate = Path(os.environ.get("APP_DIR", ""))
    if os.geteuid() == 0:
        print("ERROR: Airflow tasks must not execute as root.", file=sys.stderr)
        sys.exit(2)
    if candidate != expected:
        print(f"ERROR: APP_DIR is pinned to {expected}; got {candidate}.", file=sys.stderr)
        sys.exit(2)
    try:
        resolved = candidate.resolve(strict=True)
    except OSError as exc:
        print(f"ERROR: Cannot resolve trusted APP_DIR: {exc}", file=sys.stderr)
        sys.exit(2)
    if resolved != expected:
        print(f"ERROR: APP_DIR resolves outside the trusted deployment path: {resolved}", file=sys.stderr)
        sys.exit(2)
    for directory in (candidate, *candidate.parents):
        if directory == Path("/"):
            break
        if directory.is_symlink() or not directory.is_dir() or os.access(directory, os.W_OK):
            print(f"ERROR: Untrusted or writable application path component: {directory}", file=sys.stderr)
            sys.exit(2)
    for code_root in (candidate / "scripts", candidate / "airflow" / "dags"):
        if not code_root.is_dir() or os.access(code_root, os.W_OK):
            print(f"ERROR: Executable code directory is missing or writable: {code_root}", file=sys.stderr)
            sys.exit(2)
        for item in code_root.rglob("*"):
            if item.is_symlink() or os.access(item, os.W_OK):
                print(f"ERROR: Executable code contains a symlink or writable path: {item}", file=sys.stderr)
                sys.exit(2)
    raw_root = Path("/opt/cna/shared/data/raw").resolve(strict=True)
    raw_candidate = Path(os.environ.get("RAW_DIR", ""))
    try:
        raw_resolved = raw_candidate.resolve(strict=True)
    except OSError as exc:
        print(f"ERROR: Cannot resolve RAW_DIR: {exc}", file=sys.stderr)
        sys.exit(2)
    if raw_candidate.is_symlink() or (raw_resolved != raw_root and raw_root not in raw_resolved.parents):
        print(f"ERROR: RAW_DIR escapes the approved raw-data root: {raw_candidate}", file=sys.stderr)
        sys.exit(2)
    if not raw_resolved.is_dir():
        print(f"ERROR: RAW_DIR is not a directory: {raw_candidate}", file=sys.stderr)
        sys.exit(2)
    PY
    if [ ! -d "${APP_DIR}" ]; then
      echo "ERROR: Application directory not found: ${APP_DIR}" >&2
      exit 1
    fi
    cd "${APP_DIR}"
    export GIT_CONFIG_COUNT=1
    export GIT_CONFIG_KEY_0=safe.directory
    export GIT_CONFIG_VALUE_0="${APP_DIR}"
    """
)

DEFAULT_ARGS = {
    "owner": "duy",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="cna_citation_pipeline",
    description=(
        "End-to-end Citation Network Analytics pipeline on shared EC2: "
        "preflight -> canonical data (Bao) -> HDFS handoff -> citation graph (Hieu) "
        "-> graph analytics (Tuan) -> evolution trends & dashboard check (Phong)"
    ),
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=DEFAULT_ARGS,
    tags=["cna", "citation-network", "orchestration", "or-01"],
    params={
        "raw_dir": Param(
            DEFAULT_RAW_DIR,
            type="string",
            pattern=PARAM_PATTERNS["raw_dir"],
            description=(
                "Bounded raw sample input directory on EC2 (used when "
                "existing_handoff_manifest is empty)."
            ),
        ),
        "handoff_id": Param(
            "",
            type="string",
            pattern=PARAM_PATTERNS["handoff_id"],
            description=(
                "Optional immutable HANDOFF_ID. Leave empty to auto-generate "
                "a unique ID from the Airflow run_id."
            ),
        ),
        "existing_handoff_manifest": Param(
            "",
            type="string",
            pattern=PARAM_PATTERNS["existing_handoff_manifest"],
            description=(
                "Optional pinned HDFS manifest.json URI from an already published "
                "DE handoff (skips local ingestion/upload when provided)."
            ),
        ),
        "data_contract_version": Param(
            "1.0.0",
            type="string",
            pattern=PARAM_PATTERNS["data_contract_version"],
            description="Approved Data Contract version enforced across all stages.",
        ),
        "hdfs_root": Param(
            DEFAULT_HDFS_ROOT,
            type="string",
            pattern=PARAM_PATTERNS["hdfs_root"],
            description="Provisioned HDFS namespace root on shared EC2.",
        ),
        "driver_memory": Param(
            "1g",
            type="string",
            pattern=PARAM_PATTERNS["driver_memory"],
            description="Conservative Spark driver memory for single-node EC2.",
        ),
        "shuffle_partitions": Param(
            4,
            type="integer",
            minimum=1,
            maximum=64,
            description="Spark SQL shuffle partitions for single-node sample runs.",
        ),
        "target_part_mib": Param(
            128,
            type="integer",
            minimum=16,
            maximum=512,
            description="Target Parquet partition size in MiB for graph construction.",
        ),
        "progress_interval": Param(
            10000,
            type="integer",
            minimum=100,
            description="Progress logging interval for scripts/prepare_graph_data.py.",
        ),
        "pagerank_max_iter": Param(
            100,
            type="integer",
            minimum=1,
            maximum=200,
            description="Maximum PageRank iterations for Stage C (Tuan); 100 ensures full V10 convergence.",
        ),
        "pagerank_tol": Param(
            1e-6,
            type="number",
            exclusiveMinimum=0,
            maximum=1,
            description="Finite PageRank L1 convergence tolerance in (0, 1] for Stage C (Tuan).",
        ),
        "pagerank_strict_convergence": Param(
            True,
            type="boolean",
            description="Enforce --strict-convergence in Stage C so unconverged PageRank fails fast.",
        ),
        "min_term_papers": Param(
            20,
            type="integer",
            minimum=1,
            description="Minimum supporting papers per term for Stage D (Phong).",
        ),
        "max_terms": Param(
            20,
            type="integer",
            minimum=1,
            maximum=500,
            description="Maximum ranked terms included in Stage D dashboard bundle (keeps bundle under 16 MiB).",
        ),
        "top_k_papers": Param(
            5,
            type="integer",
            minimum=1,
            maximum=50,
            description="Top-K representative papers per scope/year in Stage D dashboard bundle.",
        ),
        "max_bundle_bytes": Param(
            33554432,
            type="integer",
            minimum=16777216,
            maximum=134217728,
            description="Maximum Stage D dashboard_bundle.json size in bytes (32 MiB default supports full 3.08M corpus).",
        ),
        "max_disk_pct": Param(
            80,
            type="integer",
            minimum=50,
            maximum=95,
            description="Root filesystem utilization percentage gate (fail-closed).",
        ),
    },
) as dag:
    t_preflight = BashOperator(
        task_id="preflight_check",
        retries=0,
        execution_timeout=timedelta(minutes=5),
        do_xcom_push=True,
        env={
            **COMMON_PARAM_ENV,
            "AIRFLOW_RUN_ID": "{{ run_id }}",
        },
        bash_command=COMMON_ENV_PREAMBLE
        + dedent(
            """\
            /opt/cna/scripts/cna-healthcheck >&2

            DISK_PCT="$(df -P / | awk 'NR==2 {gsub(/%/, "", $5); print $5}')"
            if [ -z "${DISK_PCT}" ] || [ "${DISK_PCT}" -ge "${MAX_DISK_PCT}" ]; then
              echo "ERROR: Root disk usage ${DISK_PCT}% reached gate ${MAX_DISK_PCT}%." >&2
              exit 1
            fi

            ACTIVE_APPS="$(yarn application -list -appStates ACCEPTED,RUNNING 2>/dev/null | awk '/^application_/ {c++} END {print c+0}')"
            if [ "${ACTIVE_APPS}" -gt 0 ]; then
              echo "ERROR: Found ${ACTIVE_APPS} active YARN application(s); refusing concurrent Spark run." >&2
              exit 1
            fi

            HDFS_URI="$(hdfs getconf -confKey fs.defaultFS)"

            hdfs dfs -test -d "${HDFS_ROOT}"

            SAFE_RUN_ID="$(printf '%s' "${AIRFLOW_RUN_ID}" | tr -c 'A-Za-z0-9_-' '_' | sed 's/__*/_/g; s/^_//; s/_$//')"
            if [ -n "${CUSTOM_HANDOFF_ID}" ]; then
              HANDOFF_ID="${CUSTOM_HANDOFF_ID}"
            else
              HANDOFF_ID="cna-${SAFE_RUN_ID}"
            fi

            if [ -n "${EXISTING_MANIFEST}" ]; then
              hdfs dfs -test -e "${EXISTING_MANIFEST}"
              INGEST_MODE="reuse_existing_manifest"
            else
              if [ ! -d "${RAW_DIR}" ]; then
                echo "ERROR: Raw sample input directory does not exist: ${RAW_DIR}" >&2
                exit 1
              fi
              RAW_FILES="$(find "${RAW_DIR}" -maxdepth 2 -type f \\( -name '*.json' -o -name '*.jsonl' \\) | wc -l)"
              if [ "${RAW_FILES}" -lt 1 ]; then
                echo "ERROR: No .json/.jsonl files found in raw_dir: ${RAW_DIR}" >&2
                exit 1
              fi
              INGEST_MODE="prepare_from_raw"
            fi

            FULL_SHA="$(git rev-parse HEAD 2>/dev/null || echo '')"
            if [ -z "${FULL_SHA}" ]; then
              echo "ERROR: Could not resolve full git SHA in ${APP_DIR}" >&2
              exit 1
            fi
            CODE_REV="${FULL_SHA:0:7}"
            eval "$(python - <<'PY' "${FULL_SHA}"
            from datetime import datetime, timezone
            import shlex, sys, uuid
            sha = sys.argv[1]
            ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            print(f"GRAPH_RUN_ID={shlex.quote(f'{ts}-{sha}-{uuid.uuid4()}')}")
            print(f"ANALYTICS_RUN_ID={shlex.quote(f'{ts}-{sha[:12]}-{uuid.uuid4()}')}")
            print(f"EVOLUTION_RUN_ID={shlex.quote(f'{ts}-{sha}-{uuid.uuid4()}')}")
            PY
            )"

            mkdir -p "${SHARED_ROOT}/reports/orchestration/${SAFE_RUN_ID}"

            python - <<'PY' "${SAFE_RUN_ID}" "${HANDOFF_ID}" "${GRAPH_RUN_ID}" "${ANALYTICS_RUN_ID}" "${EVOLUTION_RUN_ID}" "${HDFS_URI}" "${CODE_REV}" "${INGEST_MODE}" "${DISK_PCT}"
            import json, sys
            payload = {
                "safe_run_id": sys.argv[1],
                "handoff_id": sys.argv[2],
                "graph_run_id": sys.argv[3],
                "analytics_run_id": sys.argv[4],
                "evolution_run_id": sys.argv[5],
                "hdfs_uri": sys.argv[6],
                "code_revision": sys.argv[7],
                "ingest_mode": sys.argv[8],
                "disk_pct": int(sys.argv[9]),
            }
            print(json.dumps(payload))
            PY
            """
        ),
    )

    t_prepare_data = BashOperator(
        task_id="prepare_canonical_data",
        retries=1,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=90),
        do_xcom_push=True,
        env={
            **COMMON_PARAM_ENV,
            "PREFLIGHT_JSON": '{{ ti.xcom_pull(task_ids="preflight_check") }}',
        },
        bash_command=COMMON_ENV_PREAMBLE
        + dedent(
            """\
            eval "$(python - <<'PY' "${PREFLIGHT_JSON}"
            import json, shlex, sys
            d = json.loads(sys.argv[1])
            for k in ("safe_run_id", "handoff_id", "ingest_mode"):
                print(f"{k.upper()}={shlex.quote(str(d[k]))}")
            PY
            )"

            LOCAL_HANDOFF="${SHARED_ROOT}/data/processed/${HANDOFF_ID}"

            if [ "${INGEST_MODE}" = "reuse_existing_manifest" ]; then
              echo "Skipping local canonical processing; using existing_handoff_manifest." >&2
              python - <<'PY' "${HANDOFF_ID}"
            import json, sys
            print(json.dumps({"handoff_id": sys.argv[1], "local_handoff": None, "skipped": True}))
            PY
              exit 0
            fi

            if [ -e "${LOCAL_HANDOFF}" ]; then
              echo "ERROR: Local handoff path already exists (immutability enforced): ${LOCAL_HANDOFF}" >&2
              exit 1
            fi

            mkdir -p "${SHARED_ROOT}/data/processed" "${SHARED_ROOT}/reports/ingestion"
            LOG_FILE="${SHARED_ROOT}/reports/ingestion/${HANDOFF_ID}.log"

            python scripts/prepare_graph_data.py \
              --input-dir "${RAW_DIR}" \
              --output-dir "${LOCAL_HANDOFF}" \
              --contract-direction paper_to_ref \
              --data-contract-version "${CONTRACT_VER}" \
              --progress-interval "${PROGRESS_INTERVAL}" \
              2>&1 | tee "${LOG_FILE}" >&2

            python - <<'PY' "${HANDOFF_ID}" "${LOCAL_HANDOFF}" "${LOG_FILE}"
            import json, sys
            print(json.dumps({
                "handoff_id": sys.argv[1],
                "local_handoff": sys.argv[2],
                "log_file": sys.argv[3],
                "skipped": False,
            }))
            PY
            """
        ),
    )

    t_verify_publish_handoff = BashOperator(
        task_id="verify_and_publish_handoff",
        retries=0,
        execution_timeout=timedelta(minutes=20),
        do_xcom_push=True,
        env={
            **COMMON_PARAM_ENV,
            "PREFLIGHT_JSON": '{{ ti.xcom_pull(task_ids="preflight_check") }}',
            "PREPARE_JSON": '{{ ti.xcom_pull(task_ids="prepare_canonical_data") }}',
        },
        bash_command=COMMON_ENV_PREAMBLE
        + dedent(
            """\
            eval "$(python - <<'PY' "${PREFLIGHT_JSON}" "${PREPARE_JSON}"
            import json, shlex, sys
            pf = json.loads(sys.argv[1])
            pr = json.loads(sys.argv[2])
            print(f"HDFS_URI={shlex.quote(pf['hdfs_uri'])}")
            print(f"HANDOFF_ID={shlex.quote(pf['handoff_id'])}")
            print(f"INGEST_MODE={shlex.quote(pf['ingest_mode'])}")
            print(f"LOCAL_HANDOFF={shlex.quote(pr.get('local_handoff') or '')}")
            PY
            )"

            if [ "${INGEST_MODE}" = "reuse_existing_manifest" ]; then
              HANDOFF_MANIFEST="${EXISTING_MANIFEST}"
              MANIFEST_CONTENT="$(hdfs dfs -cat "${HANDOFF_MANIFEST}")"
            else
              LOCAL_MANIFEST="${LOCAL_HANDOFF}/manifest.json"
              if [ ! -f "${LOCAL_MANIFEST}" ]; then
                echo "ERROR: Missing local manifest: ${LOCAL_MANIFEST}" >&2
                exit 1
              fi
              MANIFEST_CONTENT="$(cat "${LOCAL_MANIFEST}")"
            fi

            SUMMARY_JSON="$(python - <<'PY' "${MANIFEST_CONTENT}" "${CONTRACT_VER}"
            import json, sys
            m = json.loads(sys.argv[1])
            expected_ver = sys.argv[2]

            status = m.get("processing_status")
            ver = m.get("data_contract_version")
            dir_status = m.get("reference_direction_status")
            dir_conv = m.get("reference_direction_convention")

            errors = []
            if status != "SUCCESS":
                errors.append(f"processing_status={status!r} != 'SUCCESS'")
            if ver != expected_ver:
                errors.append(f"data_contract_version={ver!r} != {expected_ver!r}")
            if dir_status != "RESOLVED":
                errors.append(f"reference_direction_status={dir_status!r} != 'RESOLVED'")
            if dir_conv != "citing_paper_id -> cited_paper_id":
                errors.append(f"reference_direction_convention={dir_conv!r} unexpected")

            files = m.get("output_files") or m.get("files") or m.get("outputs") or []
            if not files:
                errors.append("manifest missing output_files/files/outputs metadata")

            if errors:
                print("ERROR: Canonical handoff gate failed: " + "; ".join(errors), file=sys.stderr)
                sys.exit(2)

            print(json.dumps({
                "processing_status": status,
                "data_contract_version": ver,
                "reference_direction_status": dir_status,
                "counts": m.get("counts", {}),
            }))
            PY
            )"

            if [ "${INGEST_MODE}" != "reuse_existing_manifest" ]; then
              HANDOFF_PARENT="${HDFS_ROOT}/processed"
              HDFS_HANDOFF_DIR="${HANDOFF_PARENT}/${HANDOFF_ID}"
              hdfs dfs -mkdir -p "${HANDOFF_PARENT}"
              if hdfs dfs -test -e "${HDFS_HANDOFF_DIR}"; then
                echo "ERROR: HDFS handoff already exists (immutability enforced): ${HDFS_HANDOFF_DIR}" >&2
                exit 1
              fi
              hdfs dfs -put -p "${LOCAL_HANDOFF}" "${HANDOFF_PARENT}/" >&2
              HANDOFF_MANIFEST="${HDFS_URI}${HDFS_HANDOFF_DIR}/manifest.json"
            fi

            hdfs dfs -test -e "${HANDOFF_MANIFEST}"

            if [ "${INGEST_MODE}" != "reuse_existing_manifest" ] && [ -n "${LOCAL_HANDOFF}" ] && [ -d "${LOCAL_HANDOFF}" ]; then
              rm -rf "${LOCAL_HANDOFF}"
            fi

            python - <<'PY' "${HANDOFF_ID}" "${HANDOFF_MANIFEST}" "${SUMMARY_JSON}"
            import json, sys
            out = json.loads(sys.argv[3])
            out["handoff_id"] = sys.argv[1]
            out["handoff_manifest"] = sys.argv[2]
            print(json.dumps(out))
            PY
            """
        ),
    )

    t_build_graph = BashOperator(
        task_id="build_and_validate_graph",
        pool="spark_pool",
        retries=1,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=90),
        do_xcom_push=True,
        env={
            **COMMON_PARAM_ENV,
            "PREFLIGHT_JSON": '{{ ti.xcom_pull(task_ids="preflight_check") }}',
            "HANDOFF_JSON": '{{ ti.xcom_pull(task_ids="verify_and_publish_handoff") }}',
        },
        bash_command=COMMON_ENV_PREAMBLE
        + dedent(
            """\
            eval "$(python - <<'PY' "${PREFLIGHT_JSON}" "${HANDOFF_JSON}"
            import json, shlex, sys
            pf = json.loads(sys.argv[1])
            ho = json.loads(sys.argv[2])
            print(f"HDFS_URI={shlex.quote(pf['hdfs_uri'])}")
            print(f"GRAPH_RUN_ID={shlex.quote(pf['graph_run_id'])}")
            print(f"HANDOFF_MANIFEST={shlex.quote(ho['handoff_manifest'])}")
            PY
            )"

            GRAPH_ROOT="${HDFS_URI}${HDFS_ROOT}/graph/v1"

            mkdir -p "${SHARED_ROOT}/reports/graph"
            LOG_FILE="${SHARED_ROOT}/reports/graph/${GRAPH_RUN_ID}.log"

            python -m scripts.graph.pipeline \
              --source-manifest "${HANDOFF_MANIFEST}" \
              --output-root "${GRAPH_ROOT}" \
              --run-id "${GRAPH_RUN_ID}" \
              --data-contract-version "${CONTRACT_VER}" \
              --target-part-mib "${TARGET_PART_MIB}" \
              2>&1 | tee "${LOG_FILE}" >&2

            GRAPH_MANIFEST="${GRAPH_ROOT}/runs/run_id=${GRAPH_RUN_ID}/manifest/graph_manifest.json"
            hdfs dfs -test -e "${GRAPH_MANIFEST}"
            GRAPH_MANIFEST_CONTENT="$(hdfs dfs -cat "${GRAPH_MANIFEST}")"

            python - <<'PY' "${GRAPH_MANIFEST_CONTENT}" "${GRAPH_RUN_ID}" "${GRAPH_MANIFEST}" "${CONTRACT_VER}" "${LOG_FILE}"
            import json, sys
            m = json.loads(sys.argv[1])
            expected_run_id, manifest_path, expected_ver, log_file = sys.argv[2:6]

            status = m.get("validation_status") or m.get("status")
            allowed = {"SUCCESS", "PASS_WITH_WARNINGS"}
            if status not in allowed:
                print(f"ERROR: Graph manifest status {status!r} not in {sorted(allowed)}", file=sys.stderr)
                sys.exit(2)

            ver = m.get("data_contract_version")
            if ver and ver != expected_ver:
                print(f"ERROR: Graph manifest contract version {ver!r} != {expected_ver!r}", file=sys.stderr)
                sys.exit(2)

            run_id = m.get("run_id") or expected_run_id
            counts = m.get("counts") or {}
            node_count = m.get("node_count", counts.get("node_count", counts.get("nodes")))
            edge_count = m.get("edge_count", counts.get("edge_count", counts.get("edges")))

            print(json.dumps({
                "graph_run_id": run_id,
                "graph_manifest": manifest_path,
                "validation_status": status,
                "node_count": node_count,
                "edge_count": edge_count,
                "log_file": log_file,
            }))
            PY
            """
        ),
    )

    t_graph_analytics = BashOperator(
        task_id="compute_graph_metrics",
        pool="spark_pool",
        retries=1,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=90),
        do_xcom_push=True,
        env={
            **COMMON_PARAM_ENV,
            "PREFLIGHT_JSON": '{{ ti.xcom_pull(task_ids="preflight_check") }}',
            "GRAPH_JSON": '{{ ti.xcom_pull(task_ids="build_and_validate_graph") }}',
        },
        bash_command=COMMON_ENV_PREAMBLE
        + dedent(
            """\
            eval "$(python - <<'PY' "${PREFLIGHT_JSON}" "${GRAPH_JSON}"
            import json, shlex, sys
            pf = json.loads(sys.argv[1])
            gr = json.loads(sys.argv[2])
            print(f"HDFS_URI={shlex.quote(pf['hdfs_uri'])}")
            print(f"ANALYTICS_RUN_ID={shlex.quote(pf['analytics_run_id'])}")
            print(f"GRAPH_RUN_ID={shlex.quote(gr['graph_run_id'])}")
            print(f"GRAPH_MANIFEST={shlex.quote(gr['graph_manifest'])}")
            print(f"GRAPH_NODE_COUNT={shlex.quote('' if gr.get('node_count') is None else str(gr['node_count']))}")
            PY
            )"

            ANALYTICS_ROOT="${HDFS_URI}${HDFS_ROOT}/analytics"
            ANALYTICS_REPORTS="${SHARED_ROOT}/reports/analytics/${GRAPH_RUN_ID}"
            mkdir -p "${ANALYTICS_REPORTS}"
            LOG_FILE="${ANALYTICS_REPORTS}/${ANALYTICS_RUN_ID}.log"

            STRICT_FLAG=()
            if [ "${PAGERANK_STRICT}" = "True" ] || [ "${PAGERANK_STRICT}" = "true" ]; then
              STRICT_FLAG+=(--strict-convergence)
            fi

            python -m scripts.analytics.pipeline \
              --master yarn \
              --manifest "${GRAPH_MANIFEST}" \
              --output-root "${ANALYTICS_ROOT}" \
              --reports-dir "${ANALYTICS_REPORTS}" \
              --output-format parquet \
              --export-json \
              --driver-memory "${DRIVER_MEMORY}" \
              --shuffle-partitions "${SHUFFLE_PARTITIONS}" \
              --max-iter "${PAGERANK_MAX_ITER}" \
              --tol "${PAGERANK_TOL}" \
              "${STRICT_FLAG[@]}" \
              --run-id "${ANALYTICS_RUN_ID}" \
              2>&1 | tee "${LOG_FILE}" >&2

            ANALYTICS_LATEST="${ANALYTICS_ROOT}/latest.json"
            hdfs dfs -test -e "${ANALYTICS_LATEST}"
            LATEST_CONTENT="$(hdfs dfs -cat "${ANALYTICS_LATEST}")"

            python - <<'PY' "${LATEST_CONTENT}" "${GRAPH_RUN_ID}" "${ANALYTICS_LATEST}" "${GRAPH_NODE_COUNT}" "${LOG_FILE}"
            import json, sys
            ptr = json.loads(sys.argv[1])
            expected_graph_run, latest_path, expected_nodes, log_file = sys.argv[2:6]

            if ptr.get("source_run_id") != expected_graph_run:
                print(
                    f"ERROR: Analytics latest.json source_run_id={ptr.get('source_run_id')!r} "
                    f"!= graph_run_id={expected_graph_run!r}",
                    file=sys.stderr,
                )
                sys.exit(2)

            if expected_nodes and ptr.get("node_count") is not None:
                if int(ptr["node_count"]) != int(expected_nodes):
                    print(
                        f"ERROR: Analytics node_count={ptr['node_count']} != graph node_count={expected_nodes}",
                        file=sys.stderr,
                    )
                    sys.exit(2)

            print(json.dumps({
                "analytics_run_id": ptr.get("run_id"),
                "analytics_latest": latest_path,
                "paper_metrics_path": ptr.get("paper_metrics_path"),
                "paper_metrics_json_path": ptr.get("paper_metrics_json_path"),
                "status": ptr.get("status"),
                "pagerank_convergence_status": ptr.get("pagerank_convergence_status"),
                "node_count": ptr.get("node_count"),
                "edge_count": ptr.get("edge_count"),
                "source_run_id": ptr.get("source_run_id"),
                "log_file": log_file,
            }))
            PY
            """
        ),
    )

    t_evolution = BashOperator(
        task_id="build_evolution_outputs",
        pool="spark_pool",
        retries=1,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=150),
        do_xcom_push=True,
        env={
            **COMMON_PARAM_ENV,
            "PREFLIGHT_JSON": '{{ ti.xcom_pull(task_ids="preflight_check") }}',
            "GRAPH_JSON": '{{ ti.xcom_pull(task_ids="build_and_validate_graph") }}',
            "ANALYTICS_JSON": '{{ ti.xcom_pull(task_ids="compute_graph_metrics") }}',
        },
        bash_command=COMMON_ENV_PREAMBLE
        + dedent(
            """\
            eval "$(python - <<'PY' "${PREFLIGHT_JSON}" "${GRAPH_JSON}" "${ANALYTICS_JSON}"
            import json, shlex, sys
            pf = json.loads(sys.argv[1])
            gr = json.loads(sys.argv[2])
            an = json.loads(sys.argv[3])
            print(f"HDFS_URI={shlex.quote(pf['hdfs_uri'])}")
            print(f"EVOLUTION_RUN_ID={shlex.quote(pf['evolution_run_id'])}")
            print(f"GRAPH_RUN_ID={shlex.quote(gr['graph_run_id'])}")
            print(f"GRAPH_MANIFEST={shlex.quote(gr['graph_manifest'])}")
            print(f"ANALYTICS_RUN_ID={shlex.quote(an['analytics_run_id'])}")
            print(f"ANALYTICS_LATEST={shlex.quote(an['analytics_latest'])}")
            PY
            )"

            EVOLUTION_ROOT="${HDFS_URI}${HDFS_ROOT}/evolution"
            EVOLUTION_REPORTS="${SHARED_ROOT}/reports/evolution/${GRAPH_RUN_ID}"
            mkdir -p "${EVOLUTION_REPORTS}"
            LOG_FILE="${EVOLUTION_REPORTS}/${EVOLUTION_RUN_ID}.log"

            EVOLUTION_MANIFEST="$(
              python -m scripts.evolution.pipeline \
                --graph-manifest "${GRAPH_MANIFEST}" \
                --analytics-latest "${ANALYTICS_LATEST}" \
                --output-root "${EVOLUTION_ROOT}" \
                --reports-dir "${EVOLUTION_REPORTS}" \
                --output-format parquet \
              --export-json \
                --master yarn \
                --driver-memory "${DRIVER_MEMORY}" \
                --shuffle-partitions "${SHUFFLE_PARTITIONS}" \
                --min-term-papers "${MIN_TERM_PAPERS}" \
                --max-terms "${MAX_TERMS}" \
                --top-k-papers "${TOP_K_PAPERS}" \
                --max-bundle-bytes "${MAX_BUNDLE_BYTES}" \
                --run-id "${EVOLUTION_RUN_ID}" \
                2> "${LOG_FILE}"
            )"

            if [ -z "${EVOLUTION_MANIFEST}" ]; then
              echo "ERROR: Evolution CLI returned empty manifest path. Check ${LOG_FILE}" >&2
              tail -n 40 "${LOG_FILE}" >&2 || true
              exit 1
            fi

            hdfs dfs -test -e "${EVOLUTION_MANIFEST}"
            EVO_CONTENT="$(hdfs dfs -cat "${EVOLUTION_MANIFEST}")"

            python - <<'PY' "${EVO_CONTENT}" "${EVOLUTION_MANIFEST}" "${GRAPH_RUN_ID}" "${ANALYTICS_RUN_ID}" "${LOG_FILE}"
            import json, sys
            m = json.loads(sys.argv[1])
            manifest_path, expected_graph_run, expected_analytics_run, log_file = sys.argv[2:6]

            allowed = {"SUCCESS", "SUCCESS_WITH_WARNINGS"}
            if m.get("status") not in allowed:
                print(f"ERROR: Evolution manifest status {m.get('status')!r} not in {sorted(allowed)}", file=sys.stderr)
                sys.exit(2)
            if m.get("graph_run_id") != expected_graph_run:
                print(
                    f"ERROR: Evolution graph_run_id={m.get('graph_run_id')!r} != {expected_graph_run!r}",
                    file=sys.stderr,
                )
                sys.exit(2)
            if m.get("analytics_run_id") != expected_analytics_run:
                print(
                    f"ERROR: Evolution analytics_run_id={m.get('analytics_run_id')!r} != {expected_analytics_run!r}",
                    file=sys.stderr,
                )
                sys.exit(2)

            print(json.dumps({
                "evolution_run_id": m.get("run_id"),
                "evolution_manifest": manifest_path,
                "status": m.get("status"),
                "graph_run_id": m.get("graph_run_id"),
                "analytics_run_id": m.get("analytics_run_id"),
                "counts": m.get("counts", {}),
                "year_min": m.get("year_min"),
                "year_max": m.get("year_max"),
                "log_file": log_file,
            }))
            PY
            """
        ),
    )

    t_build_graph_index = BashOperator(
        task_id="build_graph_explorer_index",
        retries=1,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=90),
        do_xcom_push=True,
        env={
            **COMMON_PARAM_ENV,
            "PREFLIGHT_JSON": '{{ ti.xcom_pull(task_ids="preflight_check") }}',
            "GRAPH_JSON": '{{ ti.xcom_pull(task_ids="build_and_validate_graph") }}',
            "ANALYTICS_JSON": '{{ ti.xcom_pull(task_ids="compute_graph_metrics") }}',
        },
        bash_command=COMMON_ENV_PREAMBLE
        + dedent(
            """\
            eval "$(python - <<'PY' "${GRAPH_JSON}" "${ANALYTICS_JSON}"
            import json, shlex, sys
            gr = json.loads(sys.argv[1])
            an = json.loads(sys.argv[2])
            print(f"GRAPH_RUN_ID={shlex.quote(gr['graph_run_id'])}")
            print(f"GRAPH_MANIFEST={shlex.quote(gr['graph_manifest'])}")
            print(f"ANALYTICS_RUN_ID={shlex.quote(an['analytics_run_id'])}")
            print(f"ANALYTICS_LATEST={shlex.quote(an['analytics_latest'])}")
            PY
            )"

            DASHBOARD_DIR="${SHARED_ROOT}/dashboard"
            RUN_INDEX_DIR="${DASHBOARD_DIR}/runs/${GRAPH_RUN_ID}/${ANALYTICS_RUN_ID}"
            GRAPH_INDEX_PATH="${RUN_INDEX_DIR}/explorer_index.sqlite"
            LATEST_INDEX_PATH="${DASHBOARD_DIR}/explorer_index.sqlite"
            LOG_FILE="${RUN_INDEX_DIR}/explorer_index.log"
            mkdir -p "${RUN_INDEX_DIR}"

            if [ ! -f "${GRAPH_INDEX_PATH}" ]; then
              python -m scripts.graph.explorer_index \
                --graph-manifest "${GRAPH_MANIFEST}" \
                --analytics-latest "${ANALYTICS_LATEST}" \
                --output "${GRAPH_INDEX_PATH}" \
                2>&1 | tee "${LOG_FILE}" >&2
            else
              echo "Reusing existing immutable SQLite index: ${GRAPH_INDEX_PATH}" | tee "${LOG_FILE}" >&2
            fi

            CHECK_JSON="$(python -m scripts.graph.explorer_index --check "${GRAPH_INDEX_PATH}")"

            ln -sfn "${GRAPH_INDEX_PATH}" "${LATEST_INDEX_PATH}.tmp"
            mv -Tf "${LATEST_INDEX_PATH}.tmp" "${LATEST_INDEX_PATH}"

            python - <<'PY' "${CHECK_JSON}" "${GRAPH_INDEX_PATH}" "${LATEST_INDEX_PATH}" "${GRAPH_RUN_ID}" "${ANALYTICS_RUN_ID}" "${LOG_FILE}"
            import json, sys
            meta = json.loads(sys.argv[1])
            index_path, latest_path, expected_graph, expected_analytics, log_file = sys.argv[2:7]
            if not meta.get("available"):
                print("ERROR: Graph Explorer SQLite index is not available after build.", file=sys.stderr)
                sys.exit(2)
            if meta.get("graph_run_id") != expected_graph:
                print(f"ERROR: SQLite graph_run_id={meta.get('graph_run_id')!r} != {expected_graph!r}", file=sys.stderr)
                sys.exit(2)
            if meta.get("analytics_run_id") != expected_analytics:
                print(f"ERROR: SQLite analytics_run_id={meta.get('analytics_run_id')!r} != {expected_analytics!r}", file=sys.stderr)
                sys.exit(2)
            print(json.dumps({
                "graph_index_path": index_path,
                "latest_graph_index_path": latest_path,
                "graph_run_id": meta.get("graph_run_id"),
                "analytics_run_id": meta.get("analytics_run_id"),
                "node_count": meta.get("node_count"),
                "edge_count": meta.get("edge_count"),
                "log_file": log_file,
            }))
            PY
            """
        ),
    )

    t_dashboard_check = BashOperator(
        task_id="dashboard_readiness_check",
        retries=0,
        execution_timeout=timedelta(minutes=5),
        do_xcom_push=True,
        env={
            **COMMON_PARAM_ENV,
            "PREFLIGHT_JSON": '{{ ti.xcom_pull(task_ids="preflight_check") }}',
            "EVOLUTION_JSON": '{{ ti.xcom_pull(task_ids="build_evolution_outputs") }}',
            "GRAPH_INDEX_JSON": '{{ ti.xcom_pull(task_ids="build_graph_explorer_index") }}',
        },
        bash_command=COMMON_ENV_PREAMBLE
        + dedent(
            """\
            eval "$(python - <<'PY' "${PREFLIGHT_JSON}" "${EVOLUTION_JSON}" "${GRAPH_INDEX_JSON}"
            import json, shlex, sys
            pf = json.loads(sys.argv[1])
            ev = json.loads(sys.argv[2])
            gi = json.loads(sys.argv[3])
            print(f"HDFS_URI={shlex.quote(pf['hdfs_uri'])}")
            print(f"EVOLUTION_RUN_ID={shlex.quote(ev['evolution_run_id'])}")
            print(f"EVOLUTION_MANIFEST={shlex.quote(ev['evolution_manifest'])}")
            print(f"GRAPH_RUN_ID={shlex.quote(gi['graph_run_id'])}")
            print(f"ANALYTICS_RUN_ID={shlex.quote(gi['analytics_run_id'])}")
            print(f"GRAPH_INDEX_PATH={shlex.quote(gi['graph_index_path'])}")
            print(f"LATEST_GRAPH_INDEX_PATH={shlex.quote(gi['latest_graph_index_path'])}")
            PY
            )"

            python -m scripts.evolution.dashboard \
              --check \
              --manifest "${EVOLUTION_MANIFEST}" \
              --graph-index "${GRAPH_INDEX_PATH}" >&2

            DASHBOARD_DIR="${SHARED_ROOT}/dashboard"
            LATEST_DEMO_POINTER="${DASHBOARD_DIR}/latest_demo.json"
            TMP_DEMO_POINTER="${DASHBOARD_DIR}/.latest_demo.json.tmp"
            mkdir -p "${DASHBOARD_DIR}"

            python - <<'PY' "${TMP_DEMO_POINTER}" "${HDFS_URI}${HDFS_ROOT}/evolution/latest.json" "${EVOLUTION_MANIFEST}" "${GRAPH_INDEX_PATH}" "${LATEST_GRAPH_INDEX_PATH}" "${GRAPH_RUN_ID}" "${ANALYTICS_RUN_ID}" "${EVOLUTION_RUN_ID}"
            import json, sys
            from datetime import datetime, timezone

            tmp_path, evo_latest, evo_manifest, graph_idx, latest_idx, graph_id, analytics_id, evo_id = sys.argv[1:9]
            payload = {
                "updated_at_utc": datetime.now(timezone.utc).isoformat(),
                "graph_run_id": graph_id,
                "analytics_run_id": analytics_id,
                "evolution_run_id": evo_id,
                "evolution_latest": evo_latest,
                "evolution_manifest": evo_manifest,
                "graph_index": graph_idx,
                "latest_graph_index": latest_idx,
            }
            with open(tmp_path, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, indent=2, ensure_ascii=False)
            PY

            mv -f "${TMP_DEMO_POINTER}" "${LATEST_DEMO_POINTER}"

            python -m scripts.evolution.dashboard \
              --check \
              --demo-pointer "${LATEST_DEMO_POINTER}" >&2

            python - <<'PY' "${EVOLUTION_MANIFEST}" "${GRAPH_INDEX_PATH}" "${LATEST_GRAPH_INDEX_PATH}" "${LATEST_DEMO_POINTER}"
            import json, sys
            print(json.dumps({
                "dashboard_check": "PASS",
                "evolution_manifest": sys.argv[1],
                "graph_index_path": sys.argv[2],
                "latest_graph_index_path": sys.argv[3],
                "latest_demo_pointer": sys.argv[4],
            }))
            PY
            """
        ),
    )

    t_lineage_summary = BashOperator(
        task_id="publish_run_lineage_summary",
        retries=0,
        execution_timeout=timedelta(minutes=5),
        do_xcom_push=True,
        env={
            **COMMON_PARAM_ENV,
            "AIRFLOW_DAG_ID": "{{ dag.dag_id }}",
            "AIRFLOW_RUN_ID": "{{ run_id }}",
            "PREFLIGHT_JSON": '{{ ti.xcom_pull(task_ids="preflight_check") }}',
            "HANDOFF_JSON": '{{ ti.xcom_pull(task_ids="verify_and_publish_handoff") }}',
            "GRAPH_JSON": '{{ ti.xcom_pull(task_ids="build_and_validate_graph") }}',
            "ANALYTICS_JSON": '{{ ti.xcom_pull(task_ids="compute_graph_metrics") }}',
            "EVOLUTION_JSON": '{{ ti.xcom_pull(task_ids="build_evolution_outputs") }}',
            "DASHBOARD_JSON": '{{ ti.xcom_pull(task_ids="dashboard_readiness_check") }}',
        },
        bash_command=COMMON_ENV_PREAMBLE
        + dedent(
            """\
            python - <<'PY' "${SHARED_ROOT}" "${AIRFLOW_DAG_ID}" "${AIRFLOW_RUN_ID}" \
              "${PREFLIGHT_JSON}" "${HANDOFF_JSON}" "${GRAPH_JSON}" \
              "${ANALYTICS_JSON}" "${EVOLUTION_JSON}" "${DASHBOARD_JSON}"
            import json, os, sys
            from datetime import datetime, timezone

            shared_root, dag_id, dag_run_id = sys.argv[1:4]
            preflight, handoff, graph, analytics, evolution, dashboard = [
                json.loads(x) for x in sys.argv[4:10]
            ]

            summary = {
                "dag_id": dag_id,
                "dag_run_id": dag_run_id,
                "completed_at_utc": datetime.now(timezone.utc).isoformat(),
                "code_revision": preflight.get("code_revision"),
                "preflight": preflight,
                "handoff": handoff,
                "graph": graph,
                "analytics": analytics,
                "evolution": evolution,
                "dashboard": dashboard,
            }

            out_dir = os.path.join(shared_root, "reports", "orchestration", preflight["safe_run_id"])
            os.makedirs(out_dir, exist_ok=True)
            out_path = os.path.join(out_dir, "lineage_summary.json")
            with open(out_path, "w", encoding="utf-8") as fh:
                json.dump(summary, fh, indent=2, ensure_ascii=False)

            print(json.dumps({"lineage_summary_path": out_path, "status": "SUCCESS"}))
            PY
            """
        ),
    )

    (
        t_preflight
        >> t_prepare_data
        >> t_verify_publish_handoff
        >> t_build_graph
        >> t_graph_analytics
        >> t_evolution
        >> t_build_graph_index
        >> t_dashboard_check
        >> t_lineage_summary
    )
