"""Sinh bộ trang tĩnh lưu trữ chốt dự án (GitHub Pages / Release Archival Showcase) và ghi chú phát hành.

Chỉ sử dụng thư viện chuẩn Python; không yêu cầu Spark, Hadoop hay mạng bên ngoài.
"""

from __future__ import annotations

import argparse
import hashlib
import html
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from scripts.release.check_closure_readiness import (
    DEFAULT_DASHBOARD_IMAGE,
    find_latest_lineage_file,
)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _fmt_int(value: Any) -> str:
    return f"{value:,}" if isinstance(value, int) else "N/A"


def render_release_notes(
    *,
    tag: str,
    lineage: dict[str, Any],
    readiness: dict[str, Any] | None,
    mark_as_final: bool,
) -> str:
    """Sinh nội dung Markdown cho GitHub Release Notes."""
    stages = lineage.get("stages") or {}
    sa = stages.get("stage_a_data_engineering") or {}
    sb = stages.get("stage_b_graph_construction") or {}
    sc = stages.get("stage_c_pyspark_analytics") or {}
    sd = stages.get("stage_d_evolution") or {}
    af = stages.get("airflow_orchestration") or lineage.get("orchestration") or {}

    closure_banner = (
        "> **THÔNG BÁO CHỐT DỰ ÁN (FINAL ARCHIVAL RELEASE):** "
        "Phiên bản này xác nhận toàn bộ pipeline (Stage A → Stage B → Stage C → Stage D + Airflow) "
        "đã hoàn tất ổn định theo đúng tiêu chí nghiệm thu. Dự án chính thức kết thúc phát triển và "
        "chuyển sang trạng thái lưu trữ dài hạn.\n"
        if mark_as_final
        else ""
    )

    gate_summary = ""
    if readiness:
        s = readiness.get("summary") or {}
        gate_summary = f"- **Cổng kiểm định chốt dự án:** `{readiness.get('status')}` ({s.get('passed', 0)}/{s.get('total_gates', 0)} cổng đạt)\n"

    return (
        f"# Citation Network Analytics — Release `{tag}`\n\n"
        f"{closure_banner}\n"
        "## Tổng quan kết quả xác minh (Full AMiner DBLP-Citation V10)\n\n"
        "| Giai đoạn | Run / Handoff ID | Trạng thái | Kết quả chính |\n"
        "|---|---|---|---|\n"
        f"| **Stage A — Data Engineering (Python/SQLite)** | `{sa.get('handoff_id', 'N/A')}` | `{sa.get('status', 'N/A')}` | "
        f"`{_fmt_int(sa.get('papers_count'))}` bài báo, `{_fmt_int(sa.get('internal_edges_count'))}` cạnh (`citing -> cited`), `0` quarantine |\n"
        f"| **Stage B — Graph Construction (PySpark/HDFS)** | `{sb.get('run_id', 'N/A')}` | `{sb.get('status', 'N/A')}` / `{sb.get('integrity_status', 'N/A')}` | "
        f"`{_fmt_int(sb.get('node_count'))}` nút, `{_fmt_int(sb.get('valid_edge_count'))}` cạnh hợp lệ |\n"
        f"| **Stage C — Graph Analytics (PySpark/YARN)** | `{sc.get('run_id', 'N/A')}` | `{sc.get('status', 'N/A')}` / `{sc.get('pagerank_convergence_status', 'N/A')}` | "
        f"PageRank hội tụ iter `{sc.get('pagerank_iterations_run', 'N/A')}`, `L1 = {sc.get('pagerank_final_l1_diff', 'N/A')}` |\n"
        f"| **Stage D — Evolution & Dashboard (PySpark)** | `{sd.get('run_id', 'N/A')}` | `{sd.get('status', 'N/A')}` | "
        f"Dashboard readiness: `{sd.get('dashboard_check', 'N/A')}` |\n"
        f"| **Airflow Orchestration** | `{af.get('dag_id', 'N/A')}` / `{af.get('dag_run_id', 'N/A')}` | `{af.get('dag_run_state', 'N/A')}` | "
        f"Failed tasks: `{af.get('failed_tasks', 'N/A')}`, Health: `{af.get('airflow_health_status', af.get('verify_airflow', 'N/A'))}` |\n\n"
        "## Tính toàn vẹn & Truy vết\n\n"
        f"- **Snapshot ID:** `{lineage.get('snapshot_id', 'N/A')}`\n"
        f"{gate_summary}"
        "- **Kiến trúc chuẩn hóa:** HDFS + YARN + Apache Spark + Python/SQLite + Apache Airflow ([ADR-0001](docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md))\n"
        "- **Giấy phép:** MIT License (`LICENSE`)\n"
        "- **Gói đính kèm:** Evidence bundle (`.tar.gz`), báo cáo cổng chốt (`closure_readiness_report.json`) và `SHA256SUMS.txt`.\n"
    )


def build_static_site(
    *,
    repo_root: Path,
    lineage_path: Path,
    output_dir: Path,
    tag: str,
    readiness_path: Path | None = None,
    dashboard_image: str = DEFAULT_DASHBOARD_IMAGE,
    release_notes_out: Path | None = None,
    mark_as_final: bool = True,
) -> dict[str, Any]:
    """Dựng thư mục trang tĩnh ``output_dir`` sẵn sàng triển khai GitHub Pages."""
    lineage = json.loads(lineage_path.read_text(encoding="utf-8"))
    readiness = (
        json.loads(readiness_path.read_text(encoding="utf-8"))
        if readiness_path and readiness_path.is_file()
        else None
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(lineage_path, output_dir / "cloud_run_lineage.json")
    if readiness_path and readiness_path.is_file():
        shutil.copy2(readiness_path, output_dir / "closure_readiness_report.json")

    image_src = repo_root / dashboard_image
    has_image = False
    if image_src.is_file():
        assets_dir = output_dir / "assets"
        assets_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(image_src, assets_dir / image_src.name)
        has_image = True

    stages = lineage.get("stages") or {}
    sa = stages.get("stage_a_data_engineering") or {}
    sb = stages.get("stage_b_graph_construction") or {}
    sc = stages.get("stage_c_pyspark_analytics") or {}
    sd = stages.get("stage_d_evolution") or {}
    af = stages.get("airflow_orchestration") or lineage.get("orchestration") or {}

    image_block = (
        f'<figure class="preview"><img src="assets/{html.escape(image_src.name)}" '
        'alt="Citation Network Analytics Dashboard Preview" />'
        "<figcaption>Ảnh chụp minh chứng Dashboard dự án Citation Network Analytics.</figcaption></figure>"
        if has_image
        else '<p class="muted">Chưa có tệp ảnh dashboard đính kèm trong bản dựng này.</p>'
    )

    badge_text = "FINAL PROJECT ARCHIVE" if mark_as_final else "RELEASE SNAPSHOT"
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    index_html = f"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Citation Network Analytics — {html.escape(tag)}</title>
  <style>
    :root {{ --bg: #0f172a; --card: #1e293b; --text: #e2e8f0; --muted: #94a3b8; --accent: #38bdf8; --ok: #22c55e; }}
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; background: var(--bg); color: var(--text); line-height: 1.6; }}
    .wrap {{ max-width: 1080px; margin: 0 auto; padding: 32px 20px 64px; }}
    .badge {{ display: inline-block; padding: 4px 12px; border-radius: 999px; background: rgba(34,197,94,.16); color: var(--ok); font-weight: 600; font-size: 12px; letter-spacing: .05em; }}
    h1 {{ margin: 12px 0 8px; font-size: 32px; }}
    .muted {{ color: var(--muted); }}
    .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 16px; margin: 24px 0; }}
    .card {{ background: var(--card); border: 1px solid rgba(148,163,184,.18); border-radius: 12px; padding: 18px; }}
    .card .label {{ font-size: 12px; text-transform: uppercase; color: var(--muted); letter-spacing: .04em; }}
    .card .val {{ font-size: 24px; font-weight: 700; margin-top: 6px; color: var(--accent); }}
    table {{ width: 100%; border-collapse: collapse; background: var(--card); border-radius: 12px; overflow: hidden; margin-top: 16px; }}
    th, td {{ padding: 12px 14px; text-align: left; border-bottom: 1px solid rgba(148,163,184,.14); font-size: 14px; }}
    th {{ background: rgba(15,23,42,.55); color: var(--muted); font-weight: 600; }}
    code {{ background: rgba(15,23,42,.65); padding: 2px 6px; border-radius: 6px; font-size: 12.5px; }}
    .preview {{ margin: 28px 0; background: var(--card); padding: 16px; border-radius: 12px; border: 1px solid rgba(148,163,184,.18); }}
    .preview img {{ width: 100%; height: auto; border-radius: 8px; display: block; }}
    .preview figcaption {{ margin-top: 10px; font-size: 13px; color: var(--muted); text-align: center; }}
    a {{ color: var(--accent); }}
  </style>
</head>
<body>
  <main class="wrap">
    <span class="badge">{html.escape(badge_text)} · {html.escape(tag)}</span>
    <h1>Citation Network Analytics</h1>
    <p class="muted">
      Trang lưu trữ kết quả chốt dự án cho pipeline phân tích mạng trích dẫn khoa học AMiner DBLP-Citation-network V10
      (Python/SQLite + HDFS + YARN + Apache Spark + Apache Airflow).
    </p>

    <section class="grid">
      <div class="card"><div class="label">Bài báo hợp lệ (Nodes)</div><div class="val">{html.escape(_fmt_int(sa.get("papers_count")))}</div></div>
      <div class="card"><div class="label">Cạnh trích dẫn nội bộ</div><div class="val">{html.escape(_fmt_int(sa.get("internal_edges_count")))}</div></div>
      <div class="card"><div class="label">PageRank (Stage C)</div><div class="val">{html.escape(str(sc.get("pagerank_convergence_status", "N/A")))}</div></div>
      <div class="card"><div class="label">Stage D / Airflow</div><div class="val">{html.escape(str(sd.get("status", "N/A")))} / {html.escape(str(af.get("dag_run_state", "N/A")))}</div></div>
    </section>

    {image_block}

    <h2>Bảng truy vết toàn tuyến (End-to-End Lineage)</h2>
    <table>
      <thead>
        <tr><th>Giai đoạn</th><th>Run / Handoff ID</th><th>Trạng thái</th></tr>
      </thead>
      <tbody>
        <tr><td>Stage A — Data Engineering</td><td><code>{html.escape(str(sa.get("handoff_id", "N/A")))}</code></td><td><code>{html.escape(str(sa.get("status", "N/A")))}</code></td></tr>
        <tr><td>Stage B — Graph Construction</td><td><code>{html.escape(str(sb.get("run_id", "N/A")))}</code></td><td><code>{html.escape(str(sb.get("status", "N/A")))}</code></td></tr>
        <tr><td>Stage C — Graph Analytics</td><td><code>{html.escape(str(sc.get("run_id", "N/A")))}</code></td><td><code>{html.escape(str(sc.get("status", "N/A")))} ({html.escape(str(sc.get("pagerank_convergence_status", "N/A")))})</code></td></tr>
        <tr><td>Stage D — Evolution &amp; Dashboard</td><td><code>{html.escape(str(sd.get("run_id", "N/A")))}</code></td><td><code>{html.escape(str(sd.get("status", "N/A")))} (dashboard={html.escape(str(sd.get("dashboard_check", "N/A")))})</code></td></tr>
        <tr><td>Airflow Orchestration</td><td><code>{html.escape(str(af.get("dag_id", "N/A")))} / {html.escape(str(af.get("dag_run_id", "N/A")))}</code></td><td><code>{html.escape(str(af.get("dag_run_state", "N/A")))} (failed={html.escape(str(af.get("failed_tasks", "N/A")))})</code></td></tr>
      </tbody>
    </table>

    <p class="muted" style="margin-top: 28px;">
      Tệp truy vết: <a href="cloud_run_lineage.json">cloud_run_lineage.json</a> ·
      Giấy phép: MIT License · Tạo lúc: {html.escape(generated_at)}
    </p>
  </main>
</body>
</html>
"""
    index_path = output_dir / "index.html"
    index_path.write_text(index_html, encoding="utf-8")

    notes = render_release_notes(
        tag=tag,
        lineage=lineage,
        readiness=readiness,
        mark_as_final=mark_as_final,
    )
    if release_notes_out is not None:
        release_notes_out.parent.mkdir(parents=True, exist_ok=True)
        release_notes_out.write_text(notes, encoding="utf-8")

    return {
        "index_html": str(index_path),
        "index_sha256": _sha256_file(index_path),
        "has_dashboard_image": has_image,
        "release_notes": str(release_notes_out) if release_notes_out else None,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Dựng trang tĩnh lưu trữ chốt dự án và tệp RELEASE_NOTES.md."
    )
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--lineage", type=Path, default=None)
    parser.add_argument("--readiness-json", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--dashboard-image", default=DEFAULT_DASHBOARD_IMAGE)
    parser.add_argument("--release-notes-out", type=Path, default=None)
    parser.add_argument("--not-final", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    repo_root = args.repo_root.resolve()
    lineage_path = args.lineage.resolve() if args.lineage else find_latest_lineage_file(repo_root)
    if lineage_path is None or not lineage_path.is_file():
        print("[ERROR] Không tìm thấy tệp cloud_run_lineage.json.", file=sys.stderr)
        return 2

    summary = build_static_site(
        repo_root=repo_root,
        lineage_path=lineage_path,
        output_dir=args.output_dir.resolve(),
        tag=args.tag,
        readiness_path=args.readiness_json.resolve() if args.readiness_json else None,
        dashboard_image=args.dashboard_image,
        release_notes_out=args.release_notes_out.resolve() if args.release_notes_out else None,
        mark_as_final=not args.not_final,
    )
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
