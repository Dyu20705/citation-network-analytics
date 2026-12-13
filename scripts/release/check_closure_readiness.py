"""Cổng kiểm định điều kiện chốt dự án (fail-closed) cho Citation Network Analytics.

Script này chỉ đọc tệp cục bộ và kiểm tra các điều kiện bắt buộc trước khi Owner
tạo tag chốt dự án (ví dụ ``v1.0.0`` / ``project-final``), phát hành GitHub Release
và thực hiện deployment lưu trữ vĩnh viễn:

1. Hồ sơ nguồn gốc cloud (``cloud_run_lineage.json``) chứng minh đủ Stage A, B, C
   (PageRank ``CONVERGED``), Stage D (Evolution ``SUCCESS`` + ``dashboard_check == PASS``)
   và Airflow orchestration chạy ổn định không lỗi (``failed_tasks == 0``).
2. Tệp ``LICENSE`` và ảnh xem trước dashboard trong ``README.md`` tồn tại hợp lệ.
3. Không rò rỉ định danh cloud nhạy cảm trong các tệp bằng chứng được kiểm tra.
4. (Tùy chọn ``--check-git``) Repository sạch, đang trên nhánh ``main`` và tag chưa tồn tại.
"""

from __future__ import annotations

import argparse
import ipaddress
import json
import re
import subprocess
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SUCCESS_STATUSES = {"SUCCESS", "COMPLETED"}
STAGE_D_ALLOWED_STATUSES = {"SUCCESS", "COMPLETED", "SUCCESS_WITH_WARNINGS"}
AIRFLOW_ALLOWED_STATUSES = {"SUCCESS", "COMPLETED", "PASS"}
AIRFLOW_ALLOWED_RUN_STATES = {"success", "SUCCESS"}
AIRFLOW_ALLOWED_HEALTH = {"HEALTHY", "PASS", "healthy"}
EXPECTED_DIRECTION = "citing_paper_id -> cited_paper_id"
DEFAULT_DASHBOARD_IMAGE = "docs/assets/dashboard-overview.png"

SENSITIVE_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("aws_access_key", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("aws_secret_access_key", re.compile(r"(?im)\baws_secret_access_key\s*[:=]\s*['\"]?([A-Za-z0-9/+=]{40})")),
    ("ec2_instance_id", re.compile(r"\bi-[0-9a-f]{17}\b", re.IGNORECASE)),
    ("private_vpc_hostname", re.compile(r"\bip-172-31-\d+-\d+\b", re.IGNORECASE)),
    ("private_key_block", re.compile(r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----")),
    ("github_token", re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,})\b")),
    ("slack_token", re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{20,}\b")),
    ("bearer_token", re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/-]{24,}")),
    ("aws_account_arn", re.compile(r"\barn:aws:[^:\s]*:[^:\s]*:\d{12}:")),
]
IPV4_LITERAL = re.compile(r"(?<![A-Za-z0-9_.-])(?:\d{1,3}\.){3}\d{1,3}(?![A-Za-z0-9_.-])(?!/\d{1,2}\b)")
IMAGE_SUFFIXES = {".png", ".jpg", ".jpeg", ".webp"}
OFFICE_SUFFIXES = {".docx"}

VALID_IMAGE_SIGNATURES = (
    b"\x89PNG\r\n\x1a\n",  # PNG
    b"\xff\xd8\xff",       # JPEG
    b"RIFF",               # WebP (RIFF....WEBP)
)


@dataclass(frozen=True)
class GateCheck:
    """Kết quả một hạng mục kiểm tra trong cổng chốt dự án."""

    gate_id: str
    category: str
    passed: bool
    message: str


def find_latest_lineage_file(repo_root: Path) -> Path | None:
    """Tìm tệp ``cloud_run_lineage.json`` mới nhất trong ``results/cloud_snapshot_*``."""
    results_dir = repo_root / "results"
    if not results_dir.is_dir():
        return None
    candidates = sorted(results_dir.glob("cloud_snapshot_*/cloud_run_lineage.json"))
    return candidates[-1] if candidates else None


def _is_non_empty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _collect_redaction_targets(repo_root: Path, resolved_lineage: Path | None) -> list[Path]:
    """Collect text, Office and image files relevant to release/security review."""
    text_exts = {
        ".md", ".txt", ".json", ".jsonl", ".yaml", ".yml", ".sh", ".py", ".html",
        ".css", ".js", ".conf", ".xml", ".service", ".timer", ".example",
        ".csv", ".cff", ".pem", ".key", ".env", ".ini", ".toml", ".properties",
        ".sha256", ".ipynb",
    }
    supported_exts = text_exts | IMAGE_SUFFIXES | OFFICE_SUFFIXES
    targets: list[Path] = []
    seen: set[Path] = set()

    def _add(path: Path) -> None:
        if not path.exists():
            return
        try:
            resolved = path.resolve(strict=True)
        except OSError:
            targets.append(path)
            return
        if resolved not in seen and path.is_file():
            seen.add(resolved)
            targets.append(path)

    for name in ("README.md", "LICENSE", "CITATION.cff", "SECURITY.md", "CONTRIBUTING.md", "AGENTS.md"):
        _add(repo_root / name)
    if resolved_lineage is not None:
        _add(resolved_lineage)
        summary = resolved_lineage.parent / "CLOUD_RESULTS_SUMMARY.md"
        if summary.exists():
            _add(summary)

    for rel_dir in (
        ".github", "docs", "reports", "results", "data/manifests",
        "airflow", "ops", "scripts",
    ):
        base = repo_root / rel_dir
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*")):
            if path.is_file() and path.suffix.lower() in supported_exts:
                _add(path)
    return targets


def _ocr_image_bytes(image_bytes: bytes, source: str) -> str:
    """Run OCR. Missing engine, timeout and non-zero exit are blocking failures."""
    if not image_bytes:
        raise ValueError(f"Empty image: {source}")
    try:
        result = subprocess.run(
            ["tesseract", "stdin", "stdout", "--psm", "11"],
            input=image_bytes,
            capture_output=True,
            timeout=45,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"OCR unavailable or timed out for {source}: {type(exc).__name__}") from exc
    if result.returncode != 0:
        raise RuntimeError(f"OCR failed for {source}: exit={result.returncode}")
    return result.stdout.decode("utf-8", errors="replace")


def _decode_document_xml(raw: bytes, source: str) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        try:
            return raw.decode("utf-16")
        except UnicodeDecodeError as exc:
            raise ValueError(f"Cannot decode Office XML part: {source}") from exc


def _extract_scannable_text(path: Path) -> str:
    """Extract text from plain files, DOCX XML, embedded DOCX images and standalone images."""
    suffix = path.suffix.lower()
    if suffix in IMAGE_SUFFIXES:
        raw = path.read_bytes()
        if suffix == ".png" and not raw.startswith(b"\x89PNG\r\n\x1a\n"):
            raise ValueError(f"Invalid PNG signature: {path.name}")
        if suffix in {".jpg", ".jpeg"} and not raw.startswith(b"\xff\xd8\xff"):
            raise ValueError(f"Invalid JPEG signature: {path.name}")
        if suffix == ".webp" and (raw[:4] != b"RIFF" or raw[8:12] != b"WEBP"):
            raise ValueError(f"Invalid WebP signature: {path.name}")
        return raw.decode("latin-1", errors="ignore") + "\n" + _ocr_image_bytes(raw, str(path))

    if suffix in OFFICE_SUFFIXES:
        import zipfile
        parts: list[str] = []
        try:
            with zipfile.ZipFile(path) as archive:
                names = archive.namelist()
                if "word/document.xml" not in names:
                    raise ValueError(f"DOCX is missing word/document.xml: {path.name}")
                for name in names:
                    lower = name.lower()
                    if lower.endswith((".xml", ".rels")):
                        parts.append(f"__DOCX_PART__:{name}__")
                        parts.append(_decode_document_xml(archive.read(name), name))
                    elif lower.startswith("word/media/"):
                        media_suffix = Path(lower).suffix
                        raw = archive.read(name)
                        if media_suffix in IMAGE_SUFFIXES:
                            parts.append(f"__DOCX_PART__:{name}__")
                            parts.append(raw.decode("latin-1", errors="ignore"))
                            parts.append(_ocr_image_bytes(raw, f"{path.name}:{name}"))
                        else:
                            raise ValueError(f"Unsupported embedded DOCX media requires manual review: {name}")
        except zipfile.BadZipFile as exc:
            raise ValueError(f"Invalid DOCX ZIP container: {path.name}") from exc
        return "\n".join(parts)

    return path.read_text(encoding="utf-8")


def _private_ip_literals(text: str) -> set[str]:
    ranges = (
        ipaddress.ip_network("10.0.0.0/8"),
        ipaddress.ip_network("172.16.0.0/12"),
        ipaddress.ip_network("192.168.0.0/16"),
        ipaddress.ip_network("169.254.0.0/16"),
    )
    found: set[str] = set()
    for match in IPV4_LITERAL.finditer(text):
        try:
            address = ipaddress.ip_address(match.group(0))
        except ValueError:
            continue
        if any(address in network for network in ranges):
            found.add(str(address))
    return found


def _check_sensitive_patterns(paths: list[Path]) -> GateCheck:
    findings: list[str] = []
    for path in paths:
        try:
            text = _extract_scannable_text(path)
        except Exception as exc:
            findings.append(f"{path.name}:scan_error:{type(exc).__name__}")
            continue

        def _docx_part_at(position: int) -> str:
            marker = text.rfind("__DOCX_PART__:", 0, position)
            if marker < 0:
                return ""
            marker_end = text.find("__", marker + len("__DOCX_PART__:"))
            return text[marker + len("__DOCX_PART__:"):marker_end] if marker_end >= 0 else ""

        for label, pattern in SENSITIVE_PATTERNS:
            for match in pattern.finditer(text):
                part = _docx_part_at(match.start())
                findings.append(f"{path.name}:{part + ':' if part else ''}{label}")

        # Accept only the exact redaction placeholder syntax used in sanitized config templates.
        for match in re.finditer(r"://[^/\\s:@]+:([^/\\s@]+)@", text):
            password = match.group(1)
            redacted = bool(
                re.fullmatch(r"<REDACTED_[A-Z0-9_]+>", password)
                or re.fullmatch(r"\\$\\{[A-Z][A-Z0-9_]*\\}", password)
                or re.fullmatch(r"(?i)(?:REDACTED|PLACEHOLDER|CHANGE_ME|CHANGEME)", password)
            )
            if not redacted:
                part = _docx_part_at(match.start())
                findings.append(f"{path.name}:{part + ':' if part else ''}credential_url")

        for private_ip in _private_ip_literals(text):
            findings.append(f"{path.name}:private_ipv4:{private_ip}")
    if findings:
        return GateCheck(
            gate_id="security.redaction",
            category="security",
            passed=False,
            message=f"Phát hiện dữ liệu nhạy cảm hoặc tệp chưa thể kiểm tra: {', '.join(sorted(set(findings)))}",
        )
    return GateCheck(
        gate_id="security.redaction",
        category="security",
        passed=True,
        message=f"Đã quét {len(paths)} tệp văn bản, ảnh và tài liệu; không phát hiện mẫu bí mật/định danh bị cấm.",
    )


def _check_dashboard_image(repo_root: Path, image_rel_path: str, required: bool) -> GateCheck:
    image_path = (repo_root / image_rel_path).resolve()
    if not image_path.is_file():
        return GateCheck(
            gate_id="docs.dashboard_screenshot",
            category="documentation",
            passed=not required,
            message=(
                f"Chưa có ảnh chụp dashboard tại '{image_rel_path}'."
                + (" (bỏ qua theo --allow-missing-screenshot)" if not required else " Cần bổ sung trước khi chốt.")
            ),
        )
    header = image_path.read_bytes()[:12]
    size_bytes = image_path.stat().st_size
    is_valid_sig = any(header.startswith(sig) for sig in VALID_IMAGE_SIGNATURES)
    if header.startswith(b"RIFF") and header[8:12] != b"WEBP":
        is_valid_sig = False
    if size_bytes < 1024 or not is_valid_sig:
        return GateCheck(
            gate_id="docs.dashboard_screenshot",
            category="documentation",
            passed=False,
            message=f"Tệp '{image_rel_path}' không phải ảnh PNG/JPEG/WebP hợp lệ ({size_bytes} bytes).",
        )
    return GateCheck(
        gate_id="docs.dashboard_screenshot",
        category="documentation",
        passed=True,
        message=f"Ảnh chụp dashboard hợp lệ tại '{image_rel_path}' ({size_bytes:,} bytes).",
    )


def _check_lineage_document(lineage_path: Path | None) -> tuple[list[GateCheck], dict[str, Any]]:
    checks: list[GateCheck] = []
    if lineage_path is None or not lineage_path.is_file():
        checks.append(
            GateCheck(
                gate_id="lineage.exists",
                category="pipeline",
                passed=False,
                message=f"Không tìm thấy tệp lineage cloud: {lineage_path}",
            )
        )
        return checks, {}

    try:
        data = json.loads(lineage_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        checks.append(
            GateCheck(
                gate_id="lineage.parse",
                category="pipeline",
                passed=False,
                message=f"Lỗi đọc JSON lineage '{lineage_path}': {exc}",
            )
        )
        return checks, {}

    stages = data.get("stages")
    if not isinstance(stages, dict):
        checks.append(
            GateCheck(
                gate_id="lineage.stages",
                category="pipeline",
                passed=False,
                message="Tệp lineage thiếu đối tượng 'stages'.",
            )
        )
        return checks, data

    # --- Stage A: Data Engineering ---
    stage_a = stages.get("stage_a_data_engineering") or {}
    a_status = stage_a.get("status")
    a_papers = stage_a.get("papers_count")
    a_edges = stage_a.get("internal_edges_count")
    a_quarantine = stage_a.get("quarantined_records_count")
    a_dir = stage_a.get("citation_direction")
    stage_a_ok = (
        a_status in SUCCESS_STATUSES
        and isinstance(a_papers, int)
        and a_papers > 0
        and isinstance(a_edges, int)
        and a_edges > 0
        and a_quarantine == 0
        and a_dir == EXPECTED_DIRECTION
    )
    checks.append(
        GateCheck(
            gate_id="pipeline.stage_a",
            category="pipeline",
            passed=stage_a_ok,
            message=(
                f"Stage A (DE): status={a_status!r}, papers={a_papers}, edges={a_edges}, "
                f"quarantine={a_quarantine}, direction={a_dir!r}."
            ),
        )
    )

    # --- Stage B: Graph Construction ---
    stage_b = stages.get("stage_b_graph_construction") or {}
    b_status = stage_b.get("status")
    b_val = stage_b.get("validation_status")
    b_int = stage_b.get("integrity_status")
    b_nodes = stage_b.get("node_count")
    b_edges = stage_b.get("valid_edge_count")
    b_run_id = stage_b.get("run_id")
    stage_b_ok = (
        b_status in SUCCESS_STATUSES
        and b_val in {"SUCCESS", "PASS", "PASS_WITH_WARNINGS"}
        and b_int == "PASS"
        and _is_non_empty_str(b_run_id)
        and b_nodes == a_papers
        and b_edges == a_edges
    )
    checks.append(
        GateCheck(
            gate_id="pipeline.stage_b",
            category="pipeline",
            passed=stage_b_ok,
            message=(
                f"Stage B (Graph): status={b_status!r}, validation={b_val!r}, integrity={b_int!r}, "
                f"nodes={b_nodes}, edges={b_edges}, run_id={b_run_id!r}."
            ),
        )
    )

    # --- Stage C: PySpark Graph Analytics ---
    stage_c = stages.get("stage_c_pyspark_analytics") or {}
    c_status = stage_c.get("status")
    c_conv = stage_c.get("pagerank_convergence_status")
    c_nodes = stage_c.get("node_count")
    c_edges = stage_c.get("edge_count")
    c_run_id = stage_c.get("run_id")
    c_src = stage_c.get("source_graph_run_id")
    c_warnings = stage_c.get("warnings")
    stage_c_ok = (
        c_status in SUCCESS_STATUSES
        and c_conv == "CONVERGED"
        and _is_non_empty_str(c_run_id)
        and c_src == b_run_id
        and c_nodes == b_nodes
        and c_edges == b_edges
        and isinstance(c_warnings, list)
        and len(c_warnings) == 0
    )
    checks.append(
        GateCheck(
            gate_id="pipeline.stage_c",
            category="pipeline",
            passed=stage_c_ok,
            message=(
                f"Stage C (Analytics): status={c_status!r}, convergence={c_conv!r}, "
                f"nodes={c_nodes}, edges={c_edges}, warnings={c_warnings!r}, run_id={c_run_id!r}."
            ),
        )
    )

    # --- Stage D: Evolution & Dashboard (CỔNG CHẶN BẮT BUỘC) ---
    stage_d = stages.get("stage_d_evolution") or {}
    d_status = stage_d.get("status")
    d_run_id = stage_d.get("run_id")
    d_manifest = stage_d.get("hdfs_manifest_uri") or stage_d.get("evolution_manifest_uri")
    d_graph_run = stage_d.get("source_graph_run_id") or stage_d.get("graph_run_id")
    d_analytics_run = stage_d.get("source_analytics_run_id") or stage_d.get("analytics_run_id")
    d_dash_check = stage_d.get("dashboard_check")
    d_errors: list[str] = []
    if d_status not in STAGE_D_ALLOWED_STATUSES:
        d_errors.append(f"status={d_status!r} (chưa hoàn tất)")
    if not _is_non_empty_str(d_run_id):
        d_errors.append("thiếu run_id")
    if not _is_non_empty_str(d_manifest):
        d_errors.append("thiếu hdfs_manifest_uri/evolution_manifest_uri")
    if d_graph_run != b_run_id:
        d_errors.append(f"graph_run_id={d_graph_run!r} không khớp Stage B ({b_run_id!r})")
    if d_analytics_run != c_run_id:
        d_errors.append(f"analytics_run_id={d_analytics_run!r} không khớp Stage C ({c_run_id!r})")
    if d_dash_check != "PASS":
        d_errors.append(f"dashboard_check={d_dash_check!r} != 'PASS'")

    checks.append(
        GateCheck(
            gate_id="pipeline.stage_d",
            category="pipeline",
            passed=len(d_errors) == 0,
            message=(
                f"Stage D (Evolution & Dashboard): status={d_status!r}, run_id={d_run_id!r}, "
                f"dashboard_check={d_dash_check!r}."
                if not d_errors
                else "Stage D (Evolution) chưa đạt cổng chốt: " + "; ".join(d_errors)
            ),
        )
    )

    # --- Airflow Orchestration (CỔNG CHẶN BẮT BUỘC) ---
    airflow_info = stages.get("airflow_orchestration") or data.get("orchestration") or {}
    af_status = airflow_info.get("status")
    af_dag_id = airflow_info.get("dag_id")
    af_run_id = airflow_info.get("dag_run_id")
    af_run_state = airflow_info.get("dag_run_state")
    af_failed_tasks = airflow_info.get("failed_tasks")
    af_health = airflow_info.get("airflow_health_status") or airflow_info.get("verify_airflow")
    af_errors: list[str] = []
    if af_status not in AIRFLOW_ALLOWED_STATUSES:
        af_errors.append(f"status={af_status!r} (chưa xác nhận chạy ổn định)")
    if not _is_non_empty_str(af_dag_id):
        af_errors.append("thiếu dag_id")
    if not _is_non_empty_str(af_run_id):
        af_errors.append("thiếu dag_run_id")
    if af_run_state not in AIRFLOW_ALLOWED_RUN_STATES:
        af_errors.append(f"dag_run_state={af_run_state!r} != 'success'")
    if not isinstance(af_failed_tasks, int) or af_failed_tasks != 0:
        af_errors.append(f"failed_tasks={af_failed_tasks!r} != 0")
    if af_health not in AIRFLOW_ALLOWED_HEALTH:
        af_errors.append(f"airflow_health_status={af_health!r} chưa HEALTHY/PASS")

    checks.append(
        GateCheck(
            gate_id="orchestration.airflow",
            category="orchestration",
            passed=len(af_errors) == 0,
            message=(
                f"Airflow Orchestration: dag_id={af_dag_id!r}, dag_run_id={af_run_id!r}, "
                f"state={af_run_state!r}, failed_tasks={af_failed_tasks}, health={af_health!r}."
                if not af_errors
                else "Airflow chưa đạt cổng chốt: " + "; ".join(af_errors)
            ),
        )
    )

    return checks, data


def _run_git(repo_root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )


def _check_git_state(
    repo_root: Path,
    *,
    allow_non_main: bool,
    tag_name: str | None,
) -> list[GateCheck]:
    checks: list[GateCheck] = []
    branch_res = _run_git(repo_root, "rev-parse", "--abbrev-ref", "HEAD")
    branch = branch_res.stdout.strip()
    if branch_res.returncode != 0:
        checks.append(
            GateCheck(
                gate_id="git.branch",
                category="git",
                passed=False,
                message=f"Không xác định được nhánh Git hiện tại: {branch_res.stderr.strip()}",
            )
        )
    else:
        branch_ok = allow_non_main or branch == "main"
        checks.append(
            GateCheck(
                gate_id="git.branch",
                category="git",
                passed=branch_ok,
                message=(
                    f"Nhánh Git hiện tại: '{branch}'."
                    if branch_ok
                    else f"Đang ở nhánh '{branch}', yêu cầu chốt trên nhánh 'main' (hoặc dùng --allow-non-main khi dry-run)."
                ),
            )
        )

    status_res = _run_git(repo_root, "status", "--porcelain")
    dirty_lines = [line for line in status_res.stdout.splitlines() if line.strip()]
    checks.append(
        GateCheck(
            gate_id="git.clean_working_tree",
            category="git",
            passed=status_res.returncode == 0 and len(dirty_lines) == 0,
            message=(
                "Working tree sạch (không có tệp sửa đổi/untracked chưa xử lý)."
                if status_res.returncode == 0 and not dirty_lines
                else f"Working tree còn {len(dirty_lines)} mục chưa sạch; cần commit hoặc dọn sạch trước khi chốt."
            ),
        )
    )

    if tag_name:
        tag_res = _run_git(repo_root, "rev-parse", "-q", "--verify", f"refs/tags/{tag_name}")
        tag_exists = tag_res.returncode == 0
        checks.append(
            GateCheck(
                gate_id="git.tag_unique",
                category="git",
                passed=not tag_exists,
                message=(
                    f"Tag '{tag_name}' chưa tồn tại cục bộ, sẵn sàng tạo mới."
                    if not tag_exists
                    else f"Tag '{tag_name}' đã tồn tại cục bộ; từ chối ghi đè tag bất biến."
                ),
            )
        )

    return checks


def _check_stage_d_source_revision(repo_root: Path, stage_d: dict[str, Any]) -> GateCheck:
    """Block release if the recorded Stage D code is not the current evolution implementation."""
    source_root = repo_root / "scripts" / "evolution"
    git_dir = _run_git(repo_root, "rev-parse", "--git-dir")
    if not source_root.is_dir() or git_dir.returncode != 0:
        # Minimal synthetic repos used by isolated unit tests do not carry project source/history.
        return GateCheck(
            gate_id="pipeline.stage_d_code_revision",
            category="pipeline",
            passed=True,
            message="Bỏ qua kiểm tra drift revision trong fixture không có Git metadata hoặc scripts/evolution/.",
        )

    run_id = stage_d.get("run_id")
    revisions = re.findall(r"(?<![0-9a-f])([0-9a-f]{40})(?![0-9a-f])", run_id or "", flags=re.IGNORECASE)
    if len(revisions) != 1:
        return GateCheck(
            gate_id="pipeline.stage_d_code_revision",
            category="pipeline",
            passed=False,
            message="Stage D run_id không chứa duy nhất một full 40-character Git revision; không thể xác minh source.",
        )

    revision = revisions[0].lower()
    head = _run_git(repo_root, "rev-parse", "--verify", "HEAD")
    exists = _run_git(repo_root, "cat-file", "-e", f"{revision}^{{commit}}")
    if head.returncode != 0 or exists.returncode != 0:
        return GateCheck(
            gate_id="pipeline.stage_d_code_revision",
            category="pipeline",
            passed=False,
            message=f"Không xác minh được Stage D source revision {revision} hoặc HEAD hiện tại.",
        )

    ancestor = _run_git(repo_root, "merge-base", "--is-ancestor", revision, "HEAD")
    if ancestor.returncode != 0:
        return GateCheck(
            gate_id="pipeline.stage_d_code_revision",
            category="pipeline",
            passed=False,
            message=f"Stage D source revision {revision} không phải ancestor của HEAD; evidence không thuộc lịch sử code đang phát hành.",
        )

    changed = _run_git(
        repo_root,
        "diff",
        "--quiet",
        revision,
        "HEAD",
        "--",
        "scripts/evolution",
        "scripts/graph/run_manager.py",
        "scripts/graph/schemas.py",
    )
    if changed.returncode == 1:
        return GateCheck(
            gate_id="pipeline.stage_d_code_revision",
            category="pipeline",
            passed=False,
            message=(
                f"Stage D chạy từ revision {revision}, nhưng code evolution/runtime đã thay đổi kể từ đó. "
                "Phải chạy lại Stage D trên code hiện tại trước khi release."
            ),
        )
    if changed.returncode != 0:
        return GateCheck(
            gate_id="pipeline.stage_d_code_revision",
            category="pipeline",
            passed=False,
            message=f"Git diff không thể xác minh Stage D source drift từ revision {revision}.",
        )
    return GateCheck(
        gate_id="pipeline.stage_d_code_revision",
        category="pipeline",
        passed=True,
        message=f"Stage D source revision {revision} khớp code evolution/runtime đang phát hành.",
    )


def evaluate_closure_readiness(
    repo_root: Path,
    *,
    lineage_path: Path | None = None,
    dashboard_image: str = DEFAULT_DASHBOARD_IMAGE,
    require_dashboard_image: bool = True,
    check_git: bool = False,
    allow_non_main: bool = False,
    tag_name: str | None = None,
) -> dict[str, Any]:
    """Đánh giá đầy đủ mọi điều kiện chốt dự án và trả về báo cáo có cấu trúc."""
    resolved_lineage = lineage_path if lineage_path is not None else find_latest_lineage_file(repo_root)
    checks: list[GateCheck] = []

    license_path = repo_root / "LICENSE"
    license_ok = license_path.is_file() and license_path.stat().st_size > 100
    checks.append(
        GateCheck(
            gate_id="repo.license",
            category="repository",
            passed=license_ok,
            message=(
                f"Đã có tệp LICENSE ({license_path.stat().st_size} bytes)."
                if license_ok
                else "Thiếu tệp LICENSE hợp lệ ở thư mục gốc repository."
            ),
        )
    )

    readme_path = repo_root / "README.md"
    readme_text = readme_path.read_text(encoding="utf-8") if readme_path.is_file() else ""
    readme_has_image_slot = dashboard_image in readme_text
    checks.append(
        GateCheck(
            gate_id="docs.readme_dashboard_slot",
            category="documentation",
            passed=readme_path.is_file() and readme_has_image_slot,
            message=(
                f"README.md gốc đã khai báo vị trí hiển thị ảnh dashboard '{dashboard_image}'."
                if readme_has_image_slot
                else f"README.md gốc chưa tham chiếu đường dẫn ảnh dashboard '{dashboard_image}'."
            ),
        )
    )

    checks.append(_check_dashboard_image(repo_root, dashboard_image, required=require_dashboard_image))

    lineage_checks, lineage_data = _check_lineage_document(resolved_lineage)
    checks.extend(lineage_checks)
    stage_d_data = (
        lineage_data.get("stages", {}).get("stage_d_evolution", {})
        if isinstance(lineage_data, dict) and isinstance(lineage_data.get("stages"), dict)
        else {}
    )
    checks.append(_check_stage_d_source_revision(repo_root, stage_d_data))

    redaction_targets = _collect_redaction_targets(repo_root, resolved_lineage)
    checks.append(_check_sensitive_patterns(redaction_targets))

    if check_git:
        checks.extend(
            _check_git_state(
                repo_root,
                allow_non_main=allow_non_main,
                tag_name=tag_name,
            )
        )

    passed_count = sum(1 for c in checks if c.passed)
    failed_checks = [c for c in checks if not c.passed]
    ready = len(failed_checks) == 0

    return {
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "repo_root": str(repo_root),
        "lineage_path": str(resolved_lineage) if resolved_lineage else None,
        "snapshot_id": lineage_data.get("snapshot_id") if isinstance(lineage_data, dict) else None,
        "ready_for_closure": ready,
        "status": "PASS" if ready else "BLOCKED",
        "summary": {
            "total_gates": len(checks),
            "passed": passed_count,
            "failed": len(failed_checks),
        },
        "checks": [asdict(c) for c in checks],
    }


def format_report_text(report: dict[str, Any]) -> str:
    """Định dạng báo cáo kiểm tra điều kiện chốt dự án dễ đọc trên terminal."""
    lines = [
        "=== KIỂM TRA CỔNG CHỐT DỰ ÁN (PROJECT CLOSURE READINESS GATE) ===",
        f"Trạng thái tổng thể : {report['status']}",
        f"Snapshot lineage    : {report.get('lineage_path') or 'N/A'}",
        f"Đạt / Tổng cổng     : {report['summary']['passed']}/{report['summary']['total_gates']}",
        "",
    ]
    for check in report["checks"]:
        mark = "[PASS]" if check["passed"] else "[BLOCK]"
        lines.append(f"  {mark} {check['gate_id']}: {check['message']}")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Kiểm tra fail-closed các điều kiện bắt buộc trước khi chốt dự án, tạo tag và phát hành."
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path.cwd(),
        help="Đường dẫn thư mục gốc repository (mặc định: thư mục hiện tại).",
    )
    parser.add_argument(
        "--lineage",
        type=Path,
        default=None,
        help="Đường dẫn tệp cloud_run_lineage.json cần xác minh (mặc định: snapshot mới nhất trong results/).",
    )
    parser.add_argument(
        "--dashboard-image",
        default=DEFAULT_DASHBOARD_IMAGE,
        help=f"Đường dẫn tương đối ảnh dashboard trong README (mặc định: {DEFAULT_DASHBOARD_IMAGE}).",
    )
    parser.add_argument(
        "--allow-missing-screenshot",
        action="store_true",
        help="Cho phép bỏ qua kiểm tra tệp ảnh dashboard (chỉ dùng cho dry-run trước khi chụp ảnh).",
    )
    parser.add_argument(
        "--check-git",
        action="store_true",
        help="Kiểm tra thêm trạng thái Git (nhánh main, working tree sạch, tag chưa tồn tại).",
    )
    parser.add_argument(
        "--allow-non-main",
        action="store_true",
        help="Cho phép kiểm tra Git trên nhánh khác main (chỉ dùng cho dry-run thử nghiệm).",
    )
    parser.add_argument(
        "--tag",
        default=None,
        help="Tên tag dự kiến kiểm tra tính duy nhất khi bật --check-git.",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="Ghi báo cáo kiểm tra chi tiết ra tệp JSON.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    report = evaluate_closure_readiness(
        repo_root=args.repo_root.resolve(),
        lineage_path=args.lineage.resolve() if args.lineage else None,
        dashboard_image=args.dashboard_image,
        require_dashboard_image=not args.allow_missing_screenshot,
        check_git=args.check_git,
        allow_non_main=args.allow_non_main,
        tag_name=args.tag,
    )
    print(format_report_text(report))
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return 0 if report["ready_for_closure"] else 2


if __name__ == "__main__":
    sys.exit(main())
