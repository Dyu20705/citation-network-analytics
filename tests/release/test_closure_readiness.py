"""Kiểm thử cổng kiểm định chốt dự án (fail-closed) và dựng trang lưu trữ tĩnh."""

from __future__ import annotations

import json
import subprocess
import zipfile
from pathlib import Path

import pytest

from scripts.release import build_closure_site, check_closure_readiness, finalize_project, validate_release_context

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



@pytest.fixture(autouse=True)
def _stub_ocr_for_unit_tests(monkeypatch):
    """Unit tests are deterministic; CI separately runs the real OCR engine."""
    monkeypatch.setattr(check_closure_readiness, "_ocr_image_bytes", lambda image_bytes, source: "")


def test_redaction_detects_text_in_image_ocr(tmp_path: Path, monkeypatch) -> None:
    image = tmp_path / "capture.png"
    image.write_bytes(MINIMAL_PNG_HEADER)
    monkeypatch.setattr(
        check_closure_readiness,
        "_ocr_image_bytes",
        lambda image_bytes, source: "EC2 i-0123456789abcdef0",
    )
    result = check_closure_readiness._check_sensitive_patterns([image])
    assert result.passed is False
    assert "ec2_instance_id" in result.message


def test_redaction_scans_docx_xml_parts_and_embedded_image(tmp_path: Path) -> None:
    docx = tmp_path / "evidence.docx"
    with zipfile.ZipFile(docx, "w") as archive:
        archive.writestr("word/document.xml", "<doc><t>body</t></doc>")
        archive.writestr("word/header1.xml", "<header><t>i-0123456789abcdef0</t></header>")
        archive.writestr("word/footer1.xml", "<footer><t>safe footer</t></header>")
        archive.writestr("word/comments.xml", "<comments><t>safe</t></comments>")
        archive.writestr("word/media/image1.png", MINIMAL_PNG_HEADER)
    result = check_closure_readiness._check_sensitive_patterns([docx])
    assert result.passed is False
    assert "ec2_instance_id" in result.message


def test_redaction_fails_closed_on_corrupt_docx_or_invalid_utf8(tmp_path: Path) -> None:
    corrupt = tmp_path / "corrupt.docx"
    corrupt.write_bytes(b"not a valid docx")
    invalid = tmp_path / "invalid.json"
    invalid.write_bytes(b"\\xff\\xfe\\xfa")
    result = check_closure_readiness._check_sensitive_patterns([corrupt, invalid])
    assert result.passed is False
    assert "scan_error" in result.message


def test_redaction_detects_private_ipv4_and_token_patterns(tmp_path: Path) -> None:
    note = tmp_path / "security.txt"
    note.write_text("internal=10.20.30.40 token=ghp_" + ("A" * 40), encoding="utf-8")
    result = check_closure_readiness._check_sensitive_patterns([note])
    assert result.passed is False
    assert "private_ipv4" in result.message
    assert "github_token" in result.message


def test_redaction_target_collection_includes_bundle_images_and_jsonl(tmp_path: Path) -> None:
    repo = _create_fake_repo(tmp_path, _complete_lineage_payload(), with_screenshot=True)
    (repo / "results" / "data.jsonl").write_text('{"safe": true}\\n', encoding="utf-8")
    targets = check_closure_readiness._collect_redaction_targets(repo, None)
    relative = {path.relative_to(repo).as_posix() for path in targets}
    assert "README.md" in relative
    assert "docs/assets/dashboard-overview.png" in relative
    assert "results/data.jsonl" in relative


def _init_release_context_repo(repo: Path) -> tuple[Path, str]:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Release Test"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "release-test@example.com"], cwd=repo, check=True, capture_output=True)
    (repo / "README.md").write_text("# release test\\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "initial"], cwd=repo, check=True, capture_output=True)
    sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()
    return repo, sha


def test_release_context_accepts_tag_only_when_tag_points_at_main_commit(tmp_path: Path) -> None:
    repo, sha = _init_release_context_repo(tmp_path / "repo")
    subprocess.run(["git", "tag", "v1.0.0"], cwd=repo, check=True, capture_output=True)
    result = validate_release_context.validate_release_context(
        event_name="push", github_ref="refs/tags/v1.0.0", github_sha=sha,
        tag_name="v1.0.0", repo_root=repo, main_ref="main",
    )
    assert result["tag_commit"] == sha


def test_release_context_rejects_tag_sha_mismatch(tmp_path: Path) -> None:
    repo, _ = _init_release_context_repo(tmp_path / "repo")
    subprocess.run(["git", "tag", "v1.0.0"], cwd=repo, check=True, capture_output=True)
    (repo / "README.md").write_text("# second commit\\n", encoding="utf-8")
    subprocess.run(["git", "commit", "-am", "second"], cwd=repo, check=True, capture_output=True)
    sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()
    with pytest.raises(ValueError, match="does not match"):
        validate_release_context.validate_release_context(
            event_name="push", github_ref="refs/tags/v1.0.0", github_sha=sha,
            tag_name="v1.0.0", repo_root=repo, main_ref="main",
        )


def test_release_context_rejects_tag_not_merged_to_main(tmp_path: Path) -> None:
    repo, _ = _init_release_context_repo(tmp_path / "repo")
    subprocess.run(["git", "switch", "-c", "release/off-main"], cwd=repo, check=True, capture_output=True)
    (repo / "side.txt").write_text("release-only\\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "off-main"], cwd=repo, check=True, capture_output=True)
    side_sha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()
    subprocess.run(["git", "tag", "v1.0.0"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "switch", "main"], cwd=repo, check=True, capture_output=True)
    with pytest.raises(ValueError, match="not reachable from main"):
        validate_release_context.validate_release_context(
            event_name="push", github_ref="refs/tags/v1.0.0", github_sha=side_sha,
            tag_name="v1.0.0", repo_root=repo, main_ref="main",
        )


def test_manual_release_requires_latest_main_and_unused_tag(tmp_path: Path) -> None:
    repo, sha = _init_release_context_repo(tmp_path / "repo")
    result = validate_release_context.validate_release_context(
        event_name="workflow_dispatch", github_ref="refs/heads/main", github_sha=sha,
        tag_name="v1.0.0", repo_root=repo, main_ref="main",
    )
    assert result["release_target_sha"] == sha
    subprocess.run(["git", "tag", "v1.0.0"], cwd=repo, check=True, capture_output=True)
    with pytest.raises(ValueError, match="already exists"):
        validate_release_context.validate_release_context(
            event_name="workflow_dispatch", github_ref="refs/heads/main", github_sha=sha,
            tag_name="v1.0.0", repo_root=repo, main_ref="main",
        )


def test_manual_release_rejects_non_main_or_stale_checkout(tmp_path: Path) -> None:
    repo, sha = _init_release_context_repo(tmp_path / "repo")
    with pytest.raises(ValueError, match="refs/heads/main"):
        validate_release_context.validate_release_context(
            event_name="workflow_dispatch", github_ref="refs/heads/feature/old", github_sha=sha,
            tag_name="v1.0.0", repo_root=repo, main_ref="main",
        )
    (repo / "README.md").write_text("# newer main\\n", encoding="utf-8")
    subprocess.run(["git", "commit", "-am", "advance main"], cwd=repo, check=True, capture_output=True)
    with pytest.raises(ValueError, match="not the current main commit"):
        validate_release_context.validate_release_context(
            event_name="workflow_dispatch", github_ref="refs/heads/main", github_sha=sha,
            tag_name="v1.0.0", repo_root=repo, main_ref="main",
        )



def _git_test_command(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.strip()


def test_stage_d_source_revision_gate_blocks_evolution_code_drift(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    (repo / "scripts" / "evolution").mkdir(parents=True)
    (repo / "scripts" / "graph").mkdir(parents=True)
    (repo / "scripts" / "evolution" / "pipeline.py").write_text("VERSION = 1\n", encoding="utf-8")
    (repo / "scripts" / "graph" / "run_manager.py").write_text("VERSION = 1\n", encoding="utf-8")
    (repo / "scripts" / "graph" / "schemas.py").write_text("VERSION = 1\n", encoding="utf-8")
    subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Release Test"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "release-test@example.com"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "Stage D source"], cwd=repo, check=True, capture_output=True)
    stage_revision = _git_test_command(repo, "rev-parse", "HEAD")
    stage = {"run_id": f"20261212T090000Z-{stage_revision}-job-id"}

    passed = check_closure_readiness._check_stage_d_source_revision(repo, stage)
    assert passed.passed is True

    (repo / "scripts" / "evolution" / "pipeline.py").write_text("VERSION = 2\n", encoding="utf-8")
    subprocess.run(["git", "commit", "-am", "change evolution pipeline"], cwd=repo, check=True, capture_output=True)
    blocked = check_closure_readiness._check_stage_d_source_revision(repo, stage)
    assert blocked.passed is False
    assert "Phải chạy lại Stage D" in blocked.message


def test_stage_d_source_revision_gate_rejects_missing_full_sha_in_project_repo(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    (repo / "scripts" / "evolution").mkdir(parents=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Release Test"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "release-test@example.com"], cwd=repo, check=True, capture_output=True)
    (repo / "scripts" / "evolution" / "pipeline.py").write_text("VERSION = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "initial"], cwd=repo, check=True, capture_output=True)
    blocked = check_closure_readiness._check_stage_d_source_revision(repo, {"run_id": "evolution-run-001"})
    assert blocked.passed is False
    assert "full 40-character Git revision" in blocked.message



def test_ipv4_scanner_ignores_cidr_and_dotted_versions_but_detects_hosts() -> None:
    text_value = (
        "CIDRs 10.0.0.0/8 172.16.0.0/12 192.168.0.0/16 169.254.0.0/16; "
        "jar derby-10.14.2.0.jar; executorHost=10.14.2.10"
    )
    assert check_closure_readiness._private_ip_literals(text_value) == {"10.14.2.10"}


def test_redacted_credential_url_is_allowed_but_real_password_is_blocked(tmp_path: Path) -> None:
    template = tmp_path / "airflow.env.example"
    template.write_text(
        "DB_URL=postgresql+psycopg2://airflow:<REDACTED_POSTGRES_PASSWORD>@127.0.0.1:5432/airflow",
        encoding="utf-8",
    )
    assert check_closure_readiness._check_sensitive_patterns([template]).passed is True
    template.write_text(
        "DB_URL=postgresql+psycopg2://airflow:actual-password-value@127.0.0.1:5432/airflow",
        encoding="utf-8",
    )
    result = check_closure_readiness._check_sensitive_patterns([template])
    assert result.passed is False
    assert "credential_url" in result.message


def test_docx_findings_identify_part_without_logging_sensitive_hostname(tmp_path: Path) -> None:
    docx = tmp_path / "parts.docx"
    with zipfile.ZipFile(docx, "w") as archive:
        archive.writestr("word/document.xml", "<document><p>safe</p></document>")
        archive.writestr("word/header1.xml", "<header><p>ip-172-31-44-55</p></header>")
    result = check_closure_readiness._check_sensitive_patterns([docx])
    assert result.passed is False
    assert "word/header1.xml" in result.message
    assert "172-31-44-55" not in result.message
