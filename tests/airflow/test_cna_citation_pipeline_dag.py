"""Structural and contract tests for airflow/dags/cna_citation_pipeline.py.

Works both locally (without Apache Airflow installed, using lightweight stubs)
and on the shared EC2 host where Airflow 3.4.0 is installed.
"""

from __future__ import annotations

import ast
import importlib.util
import re
import sys
import types
from pathlib import Path

DAG_FILE = Path(__file__).resolve().parents[2] / "airflow" / "dags" / "cna_citation_pipeline.py"


def _load_dag_module():
    """Load the DAG module, stubbing Airflow SDK classes when Airflow is absent."""
    inserted_stubs: list[str] = []
    if "airflow.sdk" not in sys.modules:
        try:
            import airflow.sdk  # noqa: F401
        except ImportError:
            class _StubParam:
                def __init__(self, default, **kwargs):
                    self.default = default
                    self.kwargs = kwargs

            class _StubDAG:
                _current = None

                def __init__(self, dag_id, **kwargs):
                    self.dag_id = dag_id
                    self.kwargs = kwargs
                    self.tasks = {}
                    self.edges = []

                def __enter__(self):
                    _StubDAG._current = self
                    return self

                def __exit__(self, exc_type, exc, tb):
                    _StubDAG._current = None

            class _StubBashOperator:
                def __init__(self, task_id, bash_command, **kwargs):
                    self.task_id = task_id
                    self.bash_command = bash_command
                    self.pool = kwargs.get("pool", "default_pool")
                    self.retries = kwargs.get("retries", 0)
                    self.execution_timeout = kwargs.get("execution_timeout")
                    self.kwargs = kwargs
                    if _StubDAG._current is not None:
                        _StubDAG._current.tasks[task_id] = self

                def __rshift__(self, other):
                    if _StubDAG._current is not None:
                        _StubDAG._current.edges.append((self.task_id, other.task_id))
                    return other

            airflow_mod = types.ModuleType("airflow")
            sdk_mod = types.ModuleType("airflow.sdk")
            sdk_mod.DAG = _StubDAG
            sdk_mod.Param = _StubParam

            providers_mod = types.ModuleType("airflow.providers")
            standard_mod = types.ModuleType("airflow.providers.standard")
            operators_mod = types.ModuleType("airflow.providers.standard.operators")
            bash_mod = types.ModuleType("airflow.providers.standard.operators.bash")
            bash_mod.BashOperator = _StubBashOperator

            stub_map = {
                "airflow": airflow_mod,
                "airflow.sdk": sdk_mod,
                "airflow.providers": providers_mod,
                "airflow.providers.standard": standard_mod,
                "airflow.providers.standard.operators": operators_mod,
                "airflow.providers.standard.operators.bash": bash_mod,
            }
            for name, mod in stub_map.items():
                sys.modules[name] = mod
                inserted_stubs.append(name)

    try:
        spec = importlib.util.spec_from_file_location("cna_citation_pipeline_test_mod", DAG_FILE)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        for name in reversed(inserted_stubs):
            sys.modules.pop(name, None)


def test_dag_file_parses_cleanly_and_uses_airflow_3_imports() -> None:
    source = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    imports = [
        (node.module, [alias.name for alias in node.names])
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
    ]
    assert ("airflow.sdk", ["DAG", "Param"]) in imports
    assert ("airflow.providers.standard.operators.bash", ["BashOperator"]) in imports
    assert "schedule_interval" not in source


def test_dag_topology_concurrency_and_spark_pool() -> None:
    mod = _load_dag_module()
    dag = mod.dag

    assert dag.dag_id == "cna_citation_pipeline"

    expected_order = [
        "preflight_check",
        "prepare_canonical_data",
        "verify_and_publish_handoff",
        "build_and_validate_graph",
        "compute_graph_metrics",
        "build_evolution_outputs",
        "build_graph_explorer_index",
        "dashboard_readiness_check",
        "publish_run_lineage_summary",
    ]

    if hasattr(dag, "task_dict"):
        tasks = dag.task_dict
        assert set(tasks.keys()) == set(expected_order)
        assert dag.max_active_runs == 1
        assert dag.max_active_tasks == 1
        for upstream, downstream in zip(expected_order, expected_order[1:]):
            assert downstream in tasks[upstream].downstream_task_ids
    else:
        tasks = dag.tasks
        assert list(tasks.keys()) == expected_order
        assert dag.kwargs["max_active_runs"] == 1
        assert dag.kwargs["max_active_tasks"] == 1
        assert dag.edges == list(zip(expected_order, expected_order[1:]))

    spark_tasks = {
        "build_and_validate_graph",
        "compute_graph_metrics",
        "build_evolution_outputs",
    }
    for task_id in spark_tasks:
        assert tasks[task_id].pool == "spark_pool"

    for task_id, task in tasks.items():
        cmd = task.bash_command
        assert "set -euo pipefail" in cmd, f"{task_id} must enforce set -euo pipefail"
        assert "source /opt/cna/config/cna-env.sh" in cmd, f"{task_id} must source cna-env.sh"


def test_dag_contains_no_hardcoded_secrets_or_blocking_server() -> None:
    source = DAG_FILE.read_text(encoding="utf-8")
    assert not re.search(r"AKIA[0-9A-Z]{16}", source)
    assert not re.search(r"\bi-[0-9a-f]{17}\b", source)
    assert "--port 8090" not in source
    assert "--overwrite" not in source
    assert "scripts.evolution.dashboard" in source
    assert "--check" in source


def test_dag_enforces_stage_c_convergence_and_stage_d_bundle_bounds() -> None:
    mod = _load_dag_module()
    dag = mod.dag
    params = dag.params if hasattr(dag, "params") else dag.kwargs["params"]
    tasks = dag.task_dict if hasattr(dag, "task_dict") else dag.tasks

    def _param_default(name: str):
        p = params[name]
        return p.value if hasattr(p, "value") else p.default

    assert _param_default("pagerank_max_iter") == 100
    assert _param_default("pagerank_strict_convergence") is True
    assert _param_default("max_terms") == 20
    assert _param_default("top_k_papers") == 5

    analytics_cmd = tasks["compute_graph_metrics"].bash_command
    assert "--strict-convergence" in analytics_cmd
    assert "--export-json" in analytics_cmd

    index_cmd = tasks["build_graph_explorer_index"].bash_command
    assert "scripts.graph.explorer_index" in index_cmd
    assert "explorer_index.sqlite" in index_cmd

    dash_cmd = tasks["dashboard_readiness_check"].bash_command
    assert "--demo-pointer" in dash_cmd

    evolution_cmd = tasks["build_evolution_outputs"].bash_command
    assert "--export-json" not in evolution_cmd
    assert '--max-terms "${MAX_TERMS}"' in evolution_cmd
    assert '--top-k-papers "${TOP_K_PAPERS}"' in evolution_cmd


def test_airflow_config_files_have_no_raw_ec2_identifiers() -> None:
    config_root = DAG_FILE.parents[1] / "config"
    for path in config_root.rglob("*"):
        if path.is_file():
            text = path.read_text(encoding="utf-8", errors="ignore")
            assert not re.search(r"\bi-[0-9a-f]{17}\b", text), f"Raw EC2 ID in {path}"
            assert not re.search(r"\bip-172-31-\d+-\d+\b", text), f"Raw private hostname in {path}"


def test_dag_tasks_pass_templates_via_env_not_bash_command() -> None:
    mod = _load_dag_module()
    dag = mod.dag
    tasks = dag.task_dict if hasattr(dag, "task_dict") else dag.tasks

    for task_id, task in tasks.items():
        cmd = task.bash_command
        assert "{{" not in cmd and "}}" not in cmd, (
            f"{task_id} must not interpolate Jinja templates directly into bash_command"
        )
        env = task.env if hasattr(task, "env") else task.kwargs.get("env", {})
        assert isinstance(env, dict) and env.get("APP_DIR") == mod.DEFAULT_APP_DIR, (
            f"{task_id} must use the pinned deployment path via env="
        )


def test_validate_dag_params_accepts_defaults_and_rejects_injection() -> None:
    mod = _load_dag_module()
    dag = mod.dag
    params = dag.params if hasattr(dag, "params") else dag.kwargs["params"]
    defaults = {k: (v.value if hasattr(v, "value") else v.default) for k, v in params.items()}

    mod.validate_dag_params(defaults)

    assert "app_dir" not in params
    assert "shared_root" not in params
    assert mod.COMMON_PARAM_ENV["APP_DIR"] == mod.DEFAULT_APP_DIR
    assert mod.COMMON_PARAM_ENV["SHARED_ROOT"] == mod.DEFAULT_SHARED_ROOT

    malicious_cases = [
        {"raw_dir": "/opt/cna/shared/data/raw/$(whoami)"},
        {"raw_dir": "/opt/cna/shared/data/raw/../../etc"},
        {"hdfs_root": "/tmp/evil"},
        {"handoff_id": "bad id; echo pwn"},
        {"existing_handoff_manifest": "hdfs://namenode:9000/cna/../../etc/passwd"},
        {"data_contract_version": "1.0.0;id"},
        {"driver_memory": "1g && id"},
        {"max_terms": 9999},
        {"pagerank_tol": 0},
        {"pagerank_tol": float("nan")},
        {"pagerank_tol": float("inf")},
        {"pagerank_tol": 1.1},
    ]
    for override in malicious_cases:
        bad = {**defaults, **override}
        try:
            mod.validate_dag_params(bad)
        except ValueError:
            continue
        raise AssertionError(f"Expected ValueError for malicious params: {override!r}")



def test_deployed_source_is_pinned_and_runtime_checks_writability() -> None:
    mod = _load_dag_module()
    params = mod.dag.params if hasattr(mod.dag, "params") else mod.dag.kwargs["params"]
    assert "app_dir" not in params
    assert mod.COMMON_PARAM_ENV["APP_DIR"] == "/opt/cna/releases/app/citation-network-analytics"
    assert "os.access(directory, os.W_OK)" in mod.COMMON_ENV_PREAMBLE
    assert "code_root.rglob" in mod.COMMON_ENV_PREAMBLE
    assert "RAW_DIR escapes the approved raw-data root" in mod.COMMON_ENV_PREAMBLE
    assert "{{ params.app_dir }}" not in mod.COMMON_ENV_PREAMBLE


def test_runtime_contract_regex_accepts_default_contract_version() -> None:
    mod = _load_dag_module()
    runtime_pattern = re.search(r'"CONTRACT_VER": \(r"([^"]+)"', mod.COMMON_ENV_PREAMBLE)
    assert runtime_pattern is not None
    assert re.fullmatch(runtime_pattern.group(1), "1.0.0")
    assert not re.fullmatch(runtime_pattern.group(1), "1x0x0")
