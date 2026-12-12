"""Kiểm thử cổng kiểm định chốt dự án (fail-closed) và dựng trang lưu trữ tĩnh."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from scripts.release import build_closure_site, check_closure_readiness, finalize_project

REPO_ROOT = Path(__file__).resolve().parents[2]
MINIMAL_PNG_HEADER = b"\x89PNG\r\n\x1a\n" + (b"\x00" * 2048)


def _complete_lineage_payload() -> dict:
    return {
        "snapshot_id": "cloud-snapshot-final-test",
        "captured_at_utc": "2026-12-12T10:00:00Z",
        "stages": {
            "stage_a_data_engineering": {
                "status": "COMPLETED",
                "handoff_id": "aminer-dblp-v10-v1.0.0-20261207",
                "citation_direction": "citing_paper_id -> cited_paper_id",
                "papers_count": 3079007,
                "internal_edges_count": 25166994,
                "quarantined_records_count": 0,
            },
            "stage_b_graph_construction": {
                "status": "COMPLETED",
                "run_id": "graph-run-001",
                "validation_status": "SUCCESS",
                "integrity_status": "PASS",
                "node_count": 3079007,
                "valid_edge_count": 25166994,
            },
            "stage_c_pyspark_analytics": {
                "status": "SUCCESS",
                "run_id": "analytics-run-001",
                "source_graph_run_id": "graph-run-001",
                "node_count": 3079007,
                "edge_count": 25166994,
                "pagerank_convergence_status": "CONVERGED",
                "pagerank_iterations_run": 50,
                "pagerank_final_l1_diff": 8.84e-7,
                "warnings": [],
            },
            "stage_d_evolution": {
                "status": "SUCCESS",
                "run_id": "evolution-run-001",
                "source_graph_run_id": "graph-run-001",
                "source_analytics_run_id": "analytics-run-001",
                "hdfs_manifest_uri": "hdfs://localhost:9000/cna/evolution/runs/evolution-run-001/evolution_manifest.json",
                "dashboard_check": "PASS",
            },
            "airflow_orchestration": {
                "status": "SUCCESS",
                "dag_id": "cna_citation_pipeline",
                "dag_run_id": "manual__2026-12-12T08:00:00+00:00",
                "dag_run_state": "success",
                "failed_tasks": 0,
                "airflow_health_status": "HEALTHY",
            },
        },
    }


def _create_fake_repo(tmp_path: Path, lineage_payload: dict, *, with_screenshot: bool = True) -> Path:
    repo = tmp_path / "repo"
    (repo / "results" / "cloud_snapshot_20261212").mkdir(parents=True)
    (repo / "docs" / "assets").mkdir(parents=True)
    (repo / "LICENSE").write_text("MIT License\n" + ("Permission is hereby granted. " * 10), encoding="utf-8")
    (repo / "README.md").write_text(
        "# Citation Network Analytics\n\n![Dashboard](docs/assets/dashboard-overview.png)\n",
        encoding="utf-8",
    )
    if with_screenshot:
        (repo / "docs" / "assets" / "dashboard-overview.png").write_bytes(MINIMAL_PNG_HEADER)
    lineage_path = repo / "results" / "cloud_snapshot_20261212" / "cloud_run_lineage.json"
    lineage_path.write_text(json.dumps(lineage_payload, indent=2), encoding="utf-8")
    return repo


def test_current_repo_snapshot_is_blocked_until_stage_d_and_airflow_complete() -> None:
    """Snapshot 2026-12-10 hiện chưa chạy Stage D và Airflow nên cổng phải BLOCK (fail-closed)."""
    report = check_closure_readiness.evaluate_closure_readiness(
        REPO_ROOT,
        lineage_path=REPO_ROOT / "results" / "cloud_snapshot_20261210" / "cloud_run_lineage.json",
        require_dashboard_image=False,
        check_git=False,
    )
    assert report["ready_for_closure"] is False
    assert report["status"] == "BLOCKED"
    by_id = {c["gate_id"]: c for c in report["checks"]}
    assert by_id["pipeline.stage_a"]["passed"] is True
    assert by_id["pipeline.stage_b"]["passed"] is True
    assert by_id["pipeline.stage_c"]["passed"] is True
    assert by_id["pipeline.stage_d"]["passed"] is False
    assert by_id["orchestration.airflow"]["passed"] is False
    assert by_id["repo.license"]["passed"] is True
    assert by_id["docs.readme_dashboard_slot"]["passed"] is True


def test_complete_lineage_with_stage_d_and_airflow_passes_all_gates(tmp_path: Path) -> None:
    repo = _create_fake_repo(tmp_path, _complete_lineage_payload(), with_screenshot=True)
    report = check_closure_readiness.evaluate_closure_readiness(repo, require_dashboard_image=True, check_git=False)
    assert report["ready_for_closure"] is True
    assert report["status"] == "PASS"
    assert report["summary"]["failed"] == 0


def test_stage_d_mismatch_or_airflow_error_blocks_closure(tmp_path: Path) -> None:
    payload = _complete_lineage_payload()
    payload["stages"]["stage_d_evolution"]["dashboard_check"] = "FAIL"
    payload["stages"]["airflow_orchestration"]["failed_tasks"] = 1
    repo = _create_fake_repo(tmp_path, payload, with_screenshot=True)

    report = check_closure_readiness.evaluate_closure_readiness(repo, require_dashboard_image=True, check_git=False)
    assert report["ready_for_closure"] is False
    by_id = {c["gate_id"]: c for c in report["checks"]}
    assert by_id["pipeline.stage_d"]["passed"] is False
    assert by_id["orchestration.airflow"]["passed"] is False


def test_redaction_gate_blocks_leaked_ec2_instance_id(tmp_path: Path) -> None:
    payload = _complete_lineage_payload()
    payload["note"] = "leaked i-0123456789abcdef0"
    repo = _create_fake_repo(tmp_path, payload, with_screenshot=True)

    report = check_closure_readiness.evaluate_closure_readiness(repo, require_dashboard_image=True, check_git=False)
    by_id = {c["gate_id"]: c for c in report["checks"]}
    assert by_id["security.redaction"]["passed"] is False
    assert report["ready_for_closure"] is False


def test_missing_dashboard_screenshot_blocks_unless_explicitly_allowed(tmp_path: Path) -> None:
    repo = _create_fake_repo(tmp_path, _complete_lineage_payload(), with_screenshot=False)

    blocked = check_closure_readiness.evaluate_closure_readiness(repo, require_dashboard_image=True)
    assert blocked["ready_for_closure"] is False

    allowed = check_closure_readiness.evaluate_closure_readiness(repo, require_dashboard_image=False)
    assert allowed["ready_for_closure"] is True


def test_finalize_project_dry_run_on_clean_git_repo_does_not_create_tags(tmp_path: Path) -> None:
    repo = _create_fake_repo(tmp_path, _complete_lineage_payload(), with_screenshot=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test Owner"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "owner@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "chore: final snapshot"], cwd=repo, check=True, capture_output=True)

    exit_code = finalize_project.main(
        ["--repo-root", str(repo), "--tag", "v1.0.0", "--final-tag", "project-final", "--skip-tests"]
    )
    assert exit_code == 0

    tags = subprocess.run(["git", "tag", "-l"], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()
    assert tags == ""


def test_finalize_project_rejects_execute_without_confirmation(tmp_path: Path) -> None:
    repo = _create_fake_repo(tmp_path, _complete_lineage_payload(), with_screenshot=True)
    exit_code = finalize_project.main(["--repo-root", str(repo), "--tag", "v1.0.0", "--execute"])
    assert exit_code == 2


def test_build_closure_site_outputs_html_and_release_notes(tmp_path: Path) -> None:
    repo = _create_fake_repo(tmp_path, _complete_lineage_payload(), with_screenshot=True)
    lineage_path = repo / "results" / "cloud_snapshot_20261212" / "cloud_run_lineage.json"
    out_site = tmp_path / "site"
    out_notes = tmp_path / "RELEASE_NOTES.md"

    result = build_closure_site.build_static_site(
        repo_root=repo,
        lineage_path=lineage_path,
        output_dir=out_site,
        tag="v1.0.0",
        release_notes_out=out_notes,
        mark_as_final=True,
    )
    assert result["has_dashboard_image"] is True
    assert (out_site / "index.html").is_file()
    assert (out_site / "assets" / "dashboard-overview.png").is_file()
    assert "3,079,007" in (out_site / "index.html").read_text(encoding="utf-8")
    assert "FINAL ARCHIVAL RELEASE" in out_notes.read_text(encoding="utf-8")


def test_redaction_gate_blocks_leaked_ec2_id_in_docs_reports_and_results(tmp_path: Path) -> None:
    for idx, rel_path in enumerate(["docs/notes.md", "reports/audit.md", "results/summary.json"]):
        repo = _create_fake_repo(tmp_path / f"case_{idx}", _complete_lineage_payload(), with_screenshot=True)
        target = repo / rel_path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("leaked i-0123456789abcdef0", encoding="utf-8")

        report = check_closure_readiness.evaluate_closure_readiness(
            repo, require_dashboard_image=True, check_git=False
        )
        by_id = {c["gate_id"]: c for c in report["checks"]}
        assert by_id["security.redaction"]["passed"] is False, f"Failed to catch leak in {rel_path}"
        assert report["ready_for_closure"] is False
