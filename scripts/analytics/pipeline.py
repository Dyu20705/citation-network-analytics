"""Pipeline CLI phân tích đồ thị trên Spark (Issue #31: GA-01)."""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

from scripts.analytics.community import compute_label_propagation
from scripts.analytics.comparison import (
    compare_influence_metrics,
    render_comparison_markdown,
)
from scripts.analytics.degree import (
    compute_degree_distribution,
    compute_degree_metrics,
)
from scripts.analytics.pagerank import compute_pagerank
from scripts.graph.run_manager import (
    filesystem_for_path,
    get_execution_environment,
    get_git_revision,
)
from scripts.graph.schemas import EDGE_SCHEMA, NODE_SCHEMA

VALID_GRAPH_STATUSES = {"SUCCESS", "PASS", "PASS_WITH_WARNINGS"}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run Spark Graph Analytics (degree metrics, PageRank, comparison, optional P1 LPA)."
    )
    parser.add_argument("--manifest", default=None, help="Path to graph_manifest.json.")
    parser.add_argument("--nodes", default=None, help="Explicit nodes JSONL path/dir.")
    parser.add_argument("--edges", default=None, help="Explicit internal edges JSONL path/dir.")
    parser.add_argument(
        "--output-root",
        default="gold/graph_metrics",
        help="Output root for paper_metrics (written via _staging/ then published).",
    )
    parser.add_argument(
        "--reports-dir",
        default="reports/analytics",
        help="Directory for degree_distribution.json, ranking_comparison.md, analytics_execution_report.md.",
    )
    parser.add_argument(
        "--output-format",
        choices=("parquet", "json"),
        default="parquet",
        help="Output format for paper_metrics (default: parquet).",
    )
    parser.add_argument(
        "--export-json",
        action="store_true",
        help="Also write JSONL paper_metrics_json alongside parquet for offline SQLite indexing.",
    )
    parser.add_argument("--damping", type=float, default=0.85, help="PageRank damping factor (default: 0.85).")
    parser.add_argument("--max-iter", type=int, default=100, help="PageRank max iterations (default: 100).")
    parser.add_argument("--tol", type=float, default=1e-6, help="PageRank L1 convergence tolerance (default: 1e-6).")
    parser.add_argument("--strict-convergence", action="store_true", help="Fail pipeline if PageRank does not converge within max_iter.")
    parser.add_argument("--allow-synthetic", action="store_true", help="Allow explicit --nodes/--edges without --manifest for synthetic/dev runs.")
    parser.add_argument("--synthetic-output-root", default=".tmp_spark/analytics", help="Isolated local output root used only by synthetic/dev runs.")
    parser.add_argument("--top-k", type=int, default=20, help="Top-K rows per metric in comparison report.")
    parser.add_argument("--run-id", default=None, help="Optional run ID.")
    parser.add_argument("--run-p1-lpa", action="store_true", help="Run optional P1 Label Propagation after P0.")
    parser.add_argument("--lpa-max-iter", type=int, default=5, help="Max iterations for P1 LPA (default: 5).")
    parser.add_argument("--driver-memory", default="4g", help="Spark driver memory (default: 4g).")
    parser.add_argument("--master", default="local[4]", help="Spark master URL (default: local[4]).")
    parser.add_argument("--shuffle-partitions", type=int, default=32, help="spark.sql.shuffle.partitions (default: 32).")
    return parser.parse_args(argv)


def _is_remote_uri(path_str: str) -> bool:
    return "://" in path_str and not path_str.startswith("file:")


def _delete_fs_tree(path_str: str, fs: Any) -> None:
    if fs.exists(path_str):
        if hasattr(fs, "_filesystem") and hasattr(fs, "_path"):
            fs._filesystem(path_str).delete(fs._path(path_str), True)
        elif hasattr(fs, "delete"):
            fs.delete(path_str, recursive=True)


def _write_fs_bytes_atomic(target_path: str, staging_file: str, data: bytes, fs: Any) -> None:
    fs.make_directories(fs.parent(staging_file))
    fs.make_directories(fs.parent(target_path))
    if hasattr(fs, "write_bytes"):
        fs.write_bytes(staging_file, data)
    elif hasattr(fs, "_filesystem") and hasattr(fs, "_path"):
        out = fs._filesystem(staging_file).create(fs._path(staging_file), True)
        try:
            out.write(data)
        finally:
            out.close()
    else:
        Path(staging_file).write_bytes(data)
    if not hasattr(fs, "replace_atomic"):
        raise RuntimeError("Filesystem adapter does not support atomic pointer replacement.")
    if not fs.replace_atomic(staging_file, target_path):
        raise RuntimeError(f"Failed to atomically replace pointer {staging_file} -> {target_path}")


def resolve_inputs(args: argparse.Namespace, spark: SparkSession | None = None) -> dict[str, Any]:
    """Phân giải đường dẫn nút/cạnh và kiểm tra fail-closed trạng thái xác thực từ `graph_manifest.json`."""
    if args.manifest:
        if _is_remote_uri(args.manifest):
            fs = filesystem_for_path(args.manifest, spark)
            if not fs.exists(args.manifest):
                raise FileNotFoundError(f"Manifest not found: {args.manifest}")
            manifest = json.loads(fs.read_bytes(args.manifest).decode("utf-8"))
            parent_dir = fs.parent(args.manifest)
            base_dir = fs.parent(parent_dir) if parent_dir.rstrip("/").endswith("/manifest") else parent_dir
            val_report_path = fs.join(base_dir, "reports", "graph_validation.json")
            validation_status = manifest.get("validation_status")
            if not validation_status and fs.exists(val_report_path):
                val_report = json.loads(fs.read_bytes(val_report_path).decode("utf-8"))
                validation_status = val_report.get("validation_status") or val_report.get("status")
            if not validation_status or validation_status not in VALID_GRAPH_STATUSES:
                raise RuntimeError(
                    f"Upstream graph validation status '{validation_status}' is missing or not publishable."
                )
            outputs = manifest.get("outputs") or {}
            rel_nodes = outputs.get("nodes_path") or "nodes"
            rel_edges = outputs.get("edges_path") or "edges/internal"
            nodes_path = rel_nodes if "://" in rel_nodes else fs.join(base_dir, rel_nodes)
            edges_path = rel_edges if "://" in rel_edges else fs.join(base_dir, rel_edges)
            return {
                "manifest_path": args.manifest,
                "source_run_id": manifest.get("run_id", ""),
                "validation_status": validation_status,
                "is_synthetic": False,
                "nodes_path": nodes_path,
                "edges_path": edges_path,
            }

        manifest_path = Path(args.manifest).resolve()
        if not manifest_path.exists():
            raise FileNotFoundError(f"Manifest not found: {manifest_path}")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        # graph_manifest.json có thể nằm trong thư mục con `<handoff>/manifest/graph_manifest.json`.
        base_dir = manifest_path.parent.parent if manifest_path.parent.name == "manifest" else manifest_path.parent
        val_report_path = base_dir / "reports" / "graph_validation.json"
        validation_status = manifest.get("validation_status")
        if not validation_status and val_report_path.exists():
            val_report = json.loads(val_report_path.read_text(encoding="utf-8"))
            validation_status = val_report.get("validation_status") or val_report.get("status")
        if not validation_status or validation_status not in VALID_GRAPH_STATUSES:
            raise RuntimeError(
                f"Upstream graph validation status '{validation_status}' is missing or not publishable."
            )
        outputs = manifest.get("outputs") or {}
        rel_nodes = outputs.get("nodes_path") or "nodes"
        rel_edges = outputs.get("edges_path") or "edges/internal"
        nodes_path = rel_nodes if _is_remote_uri(rel_nodes) else (str((base_dir / rel_nodes).resolve()) if not Path(rel_nodes).is_absolute() else rel_nodes)
        edges_path = rel_edges if _is_remote_uri(rel_edges) else (str((base_dir / rel_edges).resolve()) if not Path(rel_edges).is_absolute() else rel_edges)
        return {
            "manifest_path": str(manifest_path),
            "source_run_id": manifest.get("run_id", ""),
            "validation_status": validation_status,
            "is_synthetic": False,
            "nodes_path": nodes_path,
            "edges_path": edges_path,
        }

    if not args.nodes or not args.edges:
        raise ValueError("Provide either --manifest or both --nodes and --edges (with --allow-synthetic).")
    if not getattr(args, "allow_synthetic", False):
        raise ValueError(
            "Explicit --nodes/--edges without --manifest is blocked for production runs; pass --allow-synthetic for dev/synthetic fixtures."
        )
    return {
        "manifest_path": None,
        "source_run_id": "",
        "validation_status": "SYNTHETIC_FIXTURE",
        "is_synthetic": True,
        "nodes_path": args.nodes if _is_remote_uri(args.nodes) else str(Path(args.nodes).resolve()),
        "edges_path": args.edges if _is_remote_uri(args.edges) else str(Path(args.edges).resolve()),
    }


def _to_spark_uri(path_str: str, spark: SparkSession) -> str:
    if "://" in path_str:
        return path_str
    fs = filesystem_for_path(path_str, spark)
    if hasattr(fs, "to_uri"):
        uri = fs.to_uri(path_str)
        if uri.startswith("file:/"):
            return Path(path_str).resolve().as_uri()
        return uri
    return Path(path_str).resolve().as_uri()


def _publish_immutable_dir(staging_dir: str, target_dir: str, fs: Any) -> None:
    if fs.exists(target_dir):
        raise FileExistsError(f"Refusing to overwrite existing published output: {target_dir}")
    fs.make_directories(fs.parent(target_dir))
    if not fs.rename(staging_dir, target_dir):
        raise RuntimeError(f"Failed to publish {staging_dir} -> {target_dir}")


def _resolve_output_locations(
    args: argparse.Namespace,
    resolved_inputs: dict[str, Any],
    run_id: str,
) -> tuple[str, Path]:
    """Cô lập toàn bộ đầu ra và báo cáo của lượt chạy tổng hợp (synthetic) khỏi thư mục production."""
    if resolved_inputs["is_synthetic"]:
        synthetic_root = getattr(args, "synthetic_output_root", ".tmp_spark/analytics")
        if _is_remote_uri(synthetic_root):
            raise ValueError(
                "--synthetic-output-root must be local; synthetic runs cannot publish to shared HDFS locations."
            )
        root = str(Path(synthetic_root).resolve())
        return root, Path(root) / "reports" / run_id

    output_root = args.output_root if _is_remote_uri(args.output_root) else str(Path(args.output_root).resolve())
    return output_root, Path(args.reports_dir).resolve()


def run_analytics(args: argparse.Namespace, spark: SparkSession | None = None) -> dict[str, Any]:
    t0 = time.monotonic()
    rev = get_git_revision() or "unknown"
    run_id = args.run_id or f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{rev[:12]}-{uuid.uuid4()}"

    owns_spark = spark is None
    if spark is None:
        builder = (
            SparkSession.builder
            .appName(f"citation-graph-analytics-{run_id}")
            .config("spark.driver.memory", args.driver_memory)
            .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.ui.enabled", "false")
        )
        if getattr(args, "master", None):
            builder = builder.master(args.master)
        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel("WARN")

    resolved = resolve_inputs(args, spark=spark)
    output_root, reports_dir = _resolve_output_locations(args, resolved, run_id)
    output_fs = filesystem_for_path(output_root, spark)
    staging_root = output_fs.join(output_root, "_staging", run_id)
    staging_metrics = output_fs.join(staging_root, "paper_metrics")
    staging_metrics_json = output_fs.join(staging_root, "paper_metrics_json")
    run_root = output_fs.join(output_root, "runs", run_id)
    final_metrics = output_fs.join(run_root, "paper_metrics")
    final_metrics_json = output_fs.join(run_root, "paper_metrics_json")
    final_communities = output_fs.join(run_root, "communities")
    final_communities_json = output_fs.join(run_root, "communities_json")
    latest_pointer_path = output_fs.join(output_root, "latest.json")
    reports_dir.mkdir(parents=True, exist_ok=True)
    degree_df = None
    pr_df = None
    paper_metrics_df = None

    try:
        nodes_uri = _to_spark_uri(resolved["nodes_path"], spark)
        edges_uri = _to_spark_uri(resolved["edges_path"], spark)

        nodes_df = spark.read.schema(NODE_SCHEMA).json(nodes_uri)
        edges_df = spark.read.schema(EDGE_SCHEMA).json(edges_uri)

        node_count = nodes_df.select("paper_id").distinct().count()
        edge_count = edges_df.count()

        # P0.1: Tính chỉ số bậc và phân phối bậc.
        t_deg = time.monotonic()
        degree_df = compute_degree_metrics(nodes_df, edges_df).persist(StorageLevel.MEMORY_AND_DISK)
        degree_dist = compute_degree_distribution(
            degree_df,
            expected_node_count=node_count,
            expected_edge_count=edge_count,
        )
        if not all(degree_dist["invariants"].values()):
            raise RuntimeError(f"Degree invariants failed: {degree_dist['invariants']}")
        deg_elapsed = round(time.monotonic() - t_deg, 3)

        # P0.2: Chạy PageRank lặp trên Spark DataFrame.
        t_pr = time.monotonic()
        pr_df, pr_meta = compute_pagerank(
            nodes_df,
            edges_df,
            damping=args.damping,
            max_iter=args.max_iter,
            tol=args.tol,
        )
        pr_elapsed = round(time.monotonic() - t_pr, 3)

        warnings: list[str] = []
        if not pr_meta["converged"]:
            msg = (
                f"PageRank did not converge within max_iter={pr_meta['max_iter']} "
                f"(final_l1_diff={pr_meta['final_l1_diff']:.6e}, tol={pr_meta['tol']}). "
                "Results are NOT convergence-confirmed."
            )
            if getattr(args, "strict_convergence", False):
                raise RuntimeError(msg)
            warnings.append(msg)

        job_status = "SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS"

        # Tổng hợp bảng chuẩn paper_metrics trước khi ghi xuống vùng staging.
        paper_metrics_df = (
            degree_df.join(pr_df, on="paper_id", how="inner")
            .join(
                nodes_df.select(
                    F.col("paper_id").cast("string").alias("paper_id"),
                    F.col("n_citation_source").cast("long").alias("n_citation_source"),
                ),
                on="paper_id",
                how="left",
            )
            .select(
                "paper_id",
                "in_degree",
                "out_degree",
                "total_degree",
                "is_isolated",
                "pagerank",
                "n_citation_source",
            )
        ).persist(StorageLevel.MEMORY_AND_DISK)

        # Ghi ra vùng staging và đối chiếu số dòng TRƯỚC khi công bố.
        output_fs.make_directories(output_fs.parent(staging_metrics))
        staging_metrics_uri = _to_spark_uri(staging_metrics, spark)
        exported_json = False
        if args.output_format == "parquet":
            paper_metrics_df.write.mode("overwrite").parquet(staging_metrics_uri)
            written_count = spark.read.parquet(staging_metrics_uri).count()
            if getattr(args, "export_json", False):
                paper_metrics_df.write.mode("overwrite").json(_to_spark_uri(staging_metrics_json, spark))
                exported_json = True
        else:
            paper_metrics_df.write.mode("overwrite").json(staging_metrics_uri)
            written_count = spark.read.json(staging_metrics_uri).count()

        if written_count != node_count:
            raise RuntimeError(
                f"Written paper_metrics count ({written_count}) != node_count ({node_count})"
            )
        # Phép ghi ở trên đã hiện thực hóa bảng tổng hợp; giải phóng bộ nhớ đệm bậc và PageRank
        # riêng lẻ để nhường RAM cho bước so sánh và phát hiện cộng đồng.
        if degree_df is not None:
            degree_df.unpersist()
            degree_df = None
        if pr_df is not None:
            pr_df.unpersist()
            pr_df = None

        # P0.3: Báo cáo so sánh xếp hạng (bắt buộc thành công trước khi công bố).
        t_cmp = time.monotonic()
        comparison = compare_influence_metrics(paper_metrics_df, nodes_df, top_k=args.top_k)
        cmp_md = render_comparison_markdown(comparison, run_id=run_id)
        cmp_elapsed = round(time.monotonic() - t_cmp, 3)

        # P1: Phát hiện cộng đồng Label Propagation tùy chọn (không chặn pipeline nếu lỗi).
        p1_status: dict[str, Any] = {"executed": False, "status": "SKIPPED", "reason": "Not requested (--run-p1-lpa not set)"}
        staging_comm: str | None = None
        exported_comm_json = False
        if args.run_p1_lpa:
            t_lpa = time.monotonic()
            try:
                comm_df, comm_meta = compute_label_propagation(
                    nodes_df, edges_df, max_iter=args.lpa_max_iter
                )
                staging_comm = output_fs.join(staging_root, "communities")
                staging_comm_uri = _to_spark_uri(staging_comm, spark)
                if args.output_format == "parquet":
                    comm_df.write.mode("overwrite").parquet(staging_comm_uri)
                    if getattr(args, "export_json", False):
                        staging_comm_json = output_fs.join(staging_root, "communities_json")
                        comm_df.write.mode("overwrite").json(_to_spark_uri(staging_comm_json, spark))
                        exported_comm_json = True
                else:
                    comm_df.write.mode("overwrite").json(staging_comm_uri)
                p1_status = {
                    "executed": True,
                    "status": "SUCCESS",
                    "elapsed_sec": round(time.monotonic() - t_lpa, 3),
                    **comm_meta,
                }
            except Exception as exc:
                staging_comm = None
                p1_status = {
                    "executed": True,
                    "status": "FAILED_NON_BLOCKING",
                    "elapsed_sec": round(time.monotonic() - t_lpa, 3),
                    "error": str(exc),
                }

        # Ghi hoàn tất các báo cáo trước khi công bố lượt chạy cho tầng hạ lưu.
        (reports_dir / "ranking_comparison.md").write_text(cmp_md, encoding="utf-8")
        (reports_dir / "influence_analysis.md").write_text(cmp_md, encoding="utf-8")
        (reports_dir / "degree_distribution.json").write_text(
            json.dumps(degree_dist, indent=2, ensure_ascii=False), encoding="utf-8"
        )

        total_elapsed = round(time.monotonic() - t0, 3)
        env_info = get_execution_environment(spark)
        warning_lines = (
            ["", "## Warnings", "", *[f"- ⚠️ {w}" for w in warnings]]
            if warnings
            else []
        )
        exec_md = "\n".join(
            [
                "# Graph Analytics Execution Report",
                "",
                f"- **Run ID:** `{run_id}`",
                f"- **Status:** `{job_status}`",
                f"- **Code Revision:** `{rev}`",
                f"- **Spark Version:** `{env_info.get('spark_version')}` | **Python:** `{env_info.get('python_version')}` | **Hadoop:** `{env_info.get('hadoop_version')}`",
                f"- **Application ID:** `{env_info.get('application_id')}`",
                f"- **Execution mode:** `{'synthetic/local' if resolved['is_synthetic'] else env_info.get('execution_mode', 'configured Spark master')}`",
                f"- **Manifest:** `{resolved['manifest_path']}` (source run `{resolved['source_run_id']}`, validation `{resolved['validation_status']}`)",
                f"- **Nodes Input:** `{resolved['nodes_path']}` (**{node_count:,}** papers)",
                f"- **Edges Input:** `{resolved['edges_path']}` (**{edge_count:,}** internal edges)",
                f"- **Published Output (`paper_metrics`):** `{final_metrics}` (`{args.output_format}`, **{written_count:,}** rows)",
                f"- **Latest Pointer:** `{latest_pointer_path if not resolved['is_synthetic'] else 'SKIPPED (synthetic fixture)'}`",
                *warning_lines,
                "",
                "## Degree Invariants & Summary",
                "",
                f"- `sum(in_degree)`: **{degree_dist['counts']['sum_in_degree']:,}** (matches `|E|`: `{degree_dist['invariants']['sum_in_degree_matches_edges']}`)",
                f"- `sum(out_degree)`: **{degree_dist['counts']['sum_out_degree']:,}** (matches `|E|`: `{degree_dist['invariants']['sum_out_degree_matches_edges']}`)",
                f"- Isolated nodes (`in=0, out=0`): **{degree_dist['counts']['isolated_count']:,}** ({degree_dist['counts']['isolated_ratio']:.4%})",
                f"- Degree step elapsed: **{deg_elapsed}s**",
                "",
                "## PageRank Configuration & Convergence",
                "",
                f"- Implementation: `{pr_meta['implementation']}` (GraphFrames used: `{pr_meta['graphframes_used']}` — {pr_meta['reason_no_graphframes']})",
                f"- Parameters: `damping={pr_meta['damping']}`, `reset_probability={pr_meta['reset_probability']}`, `max_iter={pr_meta['max_iter']}`, `tol={pr_meta['tol']}`",
                f"- Dangling nodes: **{pr_meta['dangling_node_count']:,}** (mass redistributed uniformly across all N nodes)",
                f"- Iterations run: **{pr_meta['iterations_run']}**, convergence status: `{pr_meta['convergence_status']}` (`converged={pr_meta['converged']}`), final L1 diff: `{pr_meta['final_l1_diff']:.6e}`",
                f"- Rank sum: `{pr_meta['rank_sum']:.8f}` (min `{pr_meta['rank_min']:.6e}`, max `{pr_meta['rank_max']:.6e}`)",
                f"- PageRank step elapsed: **{pr_elapsed}s**",
                "",
                "## Comparison & P1 Community Detection",
                "",
                f"- Influence comparison elapsed: **{cmp_elapsed}s**",
                f"- P1 Label Propagation: `{json.dumps(p1_status, ensure_ascii=False)}`",
                f"- **Elapsed before final publication:** **{total_elapsed}s**",
                "",
            ]
        )
        (reports_dir / "analytics_execution_report.md").write_text(exec_md, encoding="utf-8")
        (reports_dir / "execution_report.md").write_text(exec_md, encoding="utf-8")

        # Công bố nguyên tử toàn bộ lượt chạy (metrics và communities tùy chọn) bằng một lần đổi tên thư mục,
        # bảo đảm lỗi giữa chừng không bao giờ để lộ kết quả dở dang.
        _publish_immutable_dir(staging_root, run_root, output_fs)

        # latest.json là điểm chốt cuối cùng cho tầng hạ lưu. Tệp tạm phải đặt ngoài staging_root
        # vì thư mục lượt chạy đã được đổi tên sang vị trí chính thức ở bước trên.
        if not resolved["is_synthetic"]:
            latest_payload = {
                "run_id": run_id,
                "status": job_status,
                "pagerank_convergence_status": pr_meta["convergence_status"],
                "paper_metrics_path": final_metrics,
                "paper_metrics_json_path": final_metrics_json if exported_json else None,
                "communities_path": final_communities if staging_comm is not None else None,
                "communities_json_path": final_communities_json if exported_comm_json else None,
                "output_format": args.output_format,
                "node_count": node_count,
                "edge_count": edge_count,
                "source_run_id": resolved["source_run_id"],
                "validation_status": resolved["validation_status"],
                "code_revision": rev,
                "warnings": warnings,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            pointer_staging_file = output_fs.join(
                output_root, "_staging_pointers", f"latest-{run_id}.json"
            )
            _write_fs_bytes_atomic(
                latest_pointer_path,
                pointer_staging_file,
                json.dumps(latest_payload, indent=2, ensure_ascii=False).encode("utf-8"),
                output_fs,
            )

        return {
            "status": job_status,
            "warnings": warnings,
            "run_id": run_id,
            "output_path": final_metrics,
            "node_count": node_count,
            "edge_count": edge_count,
            "written_count": written_count,
            "degree_distribution": degree_dist,
            "pagerank": pr_meta,
            "p1_lpa": p1_status,
            "elapsed_sec": total_elapsed,
        }
    finally:
        if paper_metrics_df is not None:
            paper_metrics_df.unpersist()
        if pr_df is not None:
            pr_df.unpersist()
        if degree_df is not None:
            degree_df.unpersist()
        try:
            _delete_fs_tree(staging_root, output_fs)
        except Exception as cleanup_exc:
            print(f"WARNING: unable to clean analytics staging path {staging_root}: {cleanup_exc}", file=sys.stderr)
        if owns_spark:
            spark.stop()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        res = run_analytics(args)
        print(json.dumps({"status": res["status"], "run_id": res["run_id"], "node_count": res["node_count"], "edge_count": res["edge_count"], "elapsed_sec": res["elapsed_sec"]}))
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
