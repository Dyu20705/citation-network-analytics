"""Script chốt dự án dành riêng cho Repository Owner (Tag -> Release -> Deployment).

Thiết kế an toàn mặc định (dry-run):
- Mặc định chỉ chạy kiểm tra (``--dry-run``), KHÔNG tạo tag, KHÔNG push.
- Khi Owner truyền ``--execute --confirm-project-closure``:
  1. Bắt buộc vượt qua toàn bộ cổng fail-closed của ``check_closure_readiness.py``
     (Stage A/B/C/D hoàn tất, PageRank ``CONVERGED``, Airflow ``SUCCESS`` không lỗi,
     có ``LICENSE`` và ảnh dashboard, working tree sạch trên ``main``).
  2. Chạy bộ kiểm thử Python thuần (trừ khi truyền ``--skip-tests``).
  3. Tạo annotated tag phát hành (ví dụ ``v1.0.0``) và tùy chọn tag đánh dấu dừng dự án
     vĩnh viễn (ví dụ ``project-final``).
  4. Tùy chọn đẩy tag lên ``origin`` (``--push``) để kích hoạt GitHub Actions workflow
     ``.github/workflows/release-closure.yml`` tạo GitHub Release + Deployment.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

from scripts.release.check_closure_readiness import (
    DEFAULT_DASHBOARD_IMAGE,
    evaluate_closure_readiness,
    format_report_text,
)

SEMVER_TAG_RE = re.compile(r"^v\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$")
FINAL_TAG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,62}$")

PURE_PYTHON_TESTS = [
    "tests/test_prepare_graph_data.py",
    "tests/graph/test_run_manager.py",
    "tests/graph/test_preview.py",
    "tests/evolution/test_dashboard.py",
    "tests/evolution/test_repository_reports.py",
    "tests/release/test_closure_readiness.py",
]


def _run_cmd(repo_root: Path, cmd: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )


def _build_tag_message(tag: str, lineage_path: Path, is_final_marker: bool) -> str:
    data = json.loads(lineage_path.read_text(encoding="utf-8"))
    stages = data.get("stages") or {}
    sa = stages.get("stage_a_data_engineering") or {}
    sb = stages.get("stage_b_graph_construction") or {}
    sc = stages.get("stage_c_pyspark_analytics") or {}
    sd = stages.get("stage_d_evolution") or {}
    af = stages.get("airflow_orchestration") or data.get("orchestration") or {}

    header = (
        f"Project Closure Permanent Tag ({tag}) — Citation Network Analytics"
        if is_final_marker
        else f"Release {tag} — Citation Network Analytics (Project Closure)"
    )
    lines = [
        header,
        "",
        "Xác nhận hoàn tất toàn bộ pipeline và dừng phát triển dự án (Project Frozen / Final):",
        f"- Snapshot ID : {data.get('snapshot_id', 'N/A')}",
        f"- Stage A (DE): {sa.get('handoff_id', 'N/A')} ({sa.get('papers_count')} papers, {sa.get('internal_edges_count')} edges)",
        f"- Stage B (CG): {sb.get('run_id', 'N/A')} ({sb.get('validation_status')})",
        f"- Stage C (GA): {sc.get('run_id', 'N/A')} ({sc.get('pagerank_convergence_status')})",
        f"- Stage D (TE): {sd.get('run_id', 'N/A')} ({sd.get('status')}, dashboard={sd.get('dashboard_check')})",
        f"- Airflow DAG : {af.get('dag_id', 'N/A')} / {af.get('dag_run_id', 'N/A')} ({af.get('dag_run_state')}, failed_tasks={af.get('failed_tasks')})",
        "- Citation direction: citing_paper_id -> cited_paper_id",
        "- License: MIT",
    ]
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Quy trình chốt dự án do Owner tự chạy: kiểm tra cổng -> tạo tag -> đẩy lên GitHub Release & Deployment."
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path.cwd(),
        help="Thư mục gốc repository (mặc định: thư mục hiện tại).",
    )
    parser.add_argument(
        "--tag",
        default="v1.0.0",
        help="SemVer tag phát hành chính thức (mặc định: v1.0.0).",
    )
    parser.add_argument(
        "--final-tag",
        default="project-final",
        help="Tag đánh dấu dừng dự án vĩnh viễn (truyền chuỗi rỗng '' để chỉ tạo --tag).",
    )
    parser.add_argument(
        "--lineage",
        type=Path,
        default=None,
        help="Đường dẫn tới cloud_run_lineage.json đã bao gồm bằng chứng Stage D & Airflow.",
    )
    parser.add_argument(
        "--dashboard-image",
        default=DEFAULT_DASHBOARD_IMAGE,
        help=f"Ảnh dashboard trong README (mặc định: {DEFAULT_DASHBOARD_IMAGE}).",
    )
    parser.add_argument(
        "--allow-missing-screenshot",
        action="store_true",
        help="Bỏ qua kiểm tra ảnh dashboard (chỉ nên dùng khi --dry-run).",
    )
    parser.add_argument(
        "--allow-non-main",
        action="store_true",
        help="Cho phép dry-run trên nhánh khác main (bị từ chối nếu dùng cùng --execute).",
    )
    parser.add_argument(
        "--skip-tests",
        action="store_true",
        help="Bỏ qua bước chạy pytest cục bộ trước khi gắn tag.",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Thực thi tạo tag thật (nếu không truyền cờ này, script chỉ chạy --dry-run).",
    )
    parser.add_argument(
        "--confirm-project-closure",
        action="store_true",
        help="Xác nhận tường minh của Owner rằng dự án đã hoàn tất hoàn toàn để chốt vĩnh viễn.",
    )
    parser.add_argument(
        "--push",
        action="store_true",
        help="Đẩy các tag vừa tạo lên remote 'origin' để kích hoạt GitHub Actions Release & Deployment.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    repo_root = args.repo_root.resolve()

    if not SEMVER_TAG_RE.match(args.tag):
        print(f"[ERROR] --tag '{args.tag}' không đúng định dạng SemVer (ví dụ: v1.0.0).", file=sys.stderr)
        return 2

    final_tag = args.final_tag.strip() if args.final_tag else ""
    if final_tag and not FINAL_TAG_RE.match(final_tag):
        print(f"[ERROR] --final-tag '{final_tag}' chứa ký tự không hợp lệ.", file=sys.stderr)
        return 2

    if args.execute and not args.confirm_project_closure:
        print(
            "[ERROR] Chế độ --execute yêu cầu cờ --confirm-project-closure để xác nhận Owner chốt dự án vĩnh viễn.",
            file=sys.stderr,
        )
        return 2

    if args.execute and args.allow_non_main:
        print("[ERROR] Không cho phép --allow-non-main khi chạy --execute; hãy merge về 'main' trước.", file=sys.stderr)
        return 2

    mode_label = "EXECUTE (OWNER CLOSURE)" if args.execute else "DRY-RUN (READ-ONLY)"
    print(f"Chế độ thực thi: {mode_label}")

    report = evaluate_closure_readiness(
        repo_root=repo_root,
        lineage_path=args.lineage.resolve() if args.lineage else None,
        dashboard_image=args.dashboard_image,
        require_dashboard_image=not args.allow_missing_screenshot,
        check_git=True,
        allow_non_main=args.allow_non_main,
        tag_name=args.tag,
    )
    print(format_report_text(report))

    if final_tag:
        check_final = _run_cmd(repo_root, ["git", "rev-parse", "-q", "--verify", f"refs/tags/{final_tag}"])
        if check_final.returncode == 0:
            print(f"[BLOCK] Final tag '{final_tag}' đã tồn tại cục bộ; từ chối ghi đè.", file=sys.stderr)
            return 2

    if not report["ready_for_closure"]:
        print(
            "\n[CHẶN CHỐT DỰ ÁN] Chưa đạt đủ điều kiện chốt (Stage D / Airflow / bằng chứng / Git). "
            "Không có tag nào được tạo.",
            file=sys.stderr,
        )
        return 2

    if not args.skip_tests:
        print("\nĐang chạy kiểm thử Python thuần trước khi chốt...")
        test_res = _run_cmd(repo_root, [sys.executable, "-m", "pytest", "-q", *PURE_PYTHON_TESTS])
        print(test_res.stdout.strip())
        if test_res.returncode != 0:
            print(test_res.stderr.strip(), file=sys.stderr)
            print("[CHẶN CHỐT DỰ ÁN] Kiểm thử thất bại. Không có tag nào được tạo.", file=sys.stderr)
            return 2

    lineage_path = Path(report["lineage_path"])
    tags_to_create = [(args.tag, False)]
    if final_tag and final_tag != args.tag:
        tags_to_create.append((final_tag, True))

    if not args.execute:
        print("\n[DRY-RUN HOÀN TẤT] Tất cả cổng đều ĐẠT. Khi sẵn sàng chốt thật, Owner chạy lại với:")
        cmd_preview = (
            f"python -m scripts.release.finalize_project --tag {args.tag}"
            + (f" --final-tag {final_tag}" if final_tag else " --final-tag ''")
            + " --execute --confirm-project-closure --push"
        )
        print(f"  {cmd_preview}")
        return 0

    for tag, is_final in tags_to_create:
        msg = _build_tag_message(tag, lineage_path, is_final_marker=is_final)
        tag_res = _run_cmd(repo_root, ["git", "tag", "-a", tag, "-m", msg])
        if tag_res.returncode != 0:
            print(f"[ERROR] Tạo tag '{tag}' thất bại: {tag_res.stderr.strip()}", file=sys.stderr)
            return 1
        print(f"[OK] Đã tạo annotated tag: {tag}")

    if args.push:
        for tag, _ in tags_to_create:
            push_res = _run_cmd(repo_root, ["git", "push", "origin", f"refs/tags/{tag}"])
            if push_res.returncode != 0:
                print(f"[ERROR] Push tag '{tag}' thất bại: {push_res.stderr.strip()}", file=sys.stderr)
                return 1
            print(f"[OK] Đã đẩy tag '{tag}' lên origin (kích hoạt workflow Release & Deployment).")
    else:
        tag_names = " ".join(tag for tag, _ in tags_to_create)
        print(f"\n[LƯU Ý] Tag đã tạo cục bộ nhưng CHƯA đẩy lên remote. Khi sẵn sàng kích hoạt Release/Deployment, chạy:")
        print(f"  git push origin {tag_names}")

    print(
        "\n=== BƯỚC CHỐT DỪNG DỰ ÁN VĨNH VIỄN SAU KHI WORKFLOW XANH ===\n"
        "1. Kiểm tra GitHub Actions 'Release & Project Closure' và GitHub Release đã phát hành đủ asset + SHA256SUMS.\n"
        "2. Đóng toàn bộ GitHub Issues & Milestones còn mở.\n"
        "3. Khóa nhánh 'main' & đặt Tag Protection cho 'v*' và 'project-final'.\n"
        "4. (Tùy chọn chốt vĩnh viễn) Vào Settings -> Danger Zone -> Archive this repository (chế độ chỉ đọc).\n"
        "5. Tắt / hủy AWS EC2 sau khi xác nhận mọi bằng chứng cần thiết đã được lưu trữ an toàn."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
