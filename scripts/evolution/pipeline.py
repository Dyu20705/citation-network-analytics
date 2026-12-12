"""Pipeline PySpark TE-01: chuyển đổi dữ liệu bàn giao cố định thành bảng cohort theo năm và gói dashboard."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import re
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F, types as T

from scripts.evolution import SCHEMA_VERSION
from scripts.evolution.handoff import normalize_path, resolve_path
from scripts.evolution.trends import (
    LEXICON_VERSION, STOP_WORDS, TOPICS, build_scoped_papers, classify_term_trends,
    compute_frequency_series, prepare_text, select_vocabulary,
)
from scripts.evolution.yearly import (
    compute_cohort_paper_ranks, compute_data_coverage, compute_top_papers,
    compute_yearly_metrics, join_metadata, valid_year,
)
from scripts.graph.run_manager import filesystem_for_path, get_git_revision
from scripts.graph.schemas import NODE_SCHEMA

METRIC_SCHEMA = T.StructType([
    T.StructField("paper_id", T.StringType(), False),
    T.StructField("in_degree", T.LongType(), False),
    T.StructField("out_degree", T.LongType(), False),
    T.StructField("pagerank", T.DoubleType(), False),
])
COMMUNITY_SCHEMA = T.StructType([
    T.StructField("paper_id", T.StringType(), False),
    T.StructField("community_id", T.StringType(), False),
])


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="TE-01 Spark pipeline: pinned handoffs -> publication-cohort tables + dashboard."
    )
    parser.add_argument("--graph-manifest")
    parser.add_argument("--analytics-latest", help="GA-01 latest.json; read and pinned once")
    parser.add_argument("--allow-synthetic", action="store_true")
    parser.add_argument("--nodes", help="JSONL nodes for explicit synthetic runs only")
    parser.add_argument("--paper-metrics", help="Metrics for explicit synthetic runs only")
    parser.add_argument("--paper-metrics-format", choices=("json", "parquet"), default="parquet")
    parser.add_argument("--communities", help="Optional synthetic community dataset")
    parser.add_argument("--synthetic-output-root", default=".tmp_spark/evolution")
    parser.add_argument("--output-root", default="gold/evolution")
    parser.add_argument("--reports-dir", default="reports/evolution")
    parser.add_argument("--output-format", choices=("json", "parquet"), default="parquet")
    parser.add_argument("--min-term-papers", type=int, default=20)
    parser.add_argument("--min-active-years", type=int, default=1)
    parser.add_argument("--max-terms", type=int, default=100)
    parser.add_argument("--min-late-papers", type=int, default=20)
    parser.add_argument("--split-year", type=int)
    parser.add_argument("--rising-ratio", type=float, default=1.5)
    parser.add_argument("--declining-ratio", type=float, default=2 / 3)
    parser.add_argument("--top-k-papers", type=int, default=10)
    parser.add_argument("--max-bundle-rows", type=int, default=150000)
    parser.add_argument("--max-bundle-bytes", type=int, default=16 * 1024 * 1024)
    parser.add_argument("--quantile-accuracy", type=int, default=10000)
    parser.add_argument("--run-id")
    parser.add_argument("--master", default="local[4]")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--shuffle-partitions", type=int, default=32)
    args = parser.parse_args(argv)
    for name in ("min_term_papers", "min_active_years", "max_terms", "min_late_papers",
                 "top_k_papers", "max_bundle_rows", "max_bundle_bytes", "quantile_accuracy", "shuffle_partitions"):
        if getattr(args, name) <= 0:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    if not (args.rising_ratio > 1 and 0 < args.declining_ratio < 1):
        parser.error("rising ratio must exceed 1 and declining ratio must be between 0 and 1")
    return args


def _fs(path, spark):
    value = normalize_path(path)
    return filesystem_for_path(value if value.startswith("hdfs:") else Path(value).as_uri(), spark)


def _read_document(path, spark):
    path = normalize_path(path)
    fs = _fs(path, spark)
    if fs.size(path) > 2 * 1024 * 1024:
        raise ValueError("Input manifest exceeds 2 MiB")
    data = fs.read_bytes(path)
    value = json.loads(data)
    if not isinstance(value, dict):
        raise ValueError("Input manifest must be a JSON object")
    return value, hashlib.sha256(data).hexdigest()


def resolve_inputs(args, spark):
    if args.allow_synthetic:
        if args.graph_manifest or args.analytics_latest or not (args.nodes and args.paper_metrics):
            raise ValueError("Synthetic mode requires --nodes and --paper-metrics, without production manifests")
        if normalize_path(args.synthetic_output_root).startswith("hdfs:"):
            raise ValueError("Synthetic output root must be local")
        return dict(nodes_path=normalize_path(args.nodes), metrics_path=normalize_path(args.paper_metrics),
                    output_format=args.paper_metrics_format, communities_path=normalize_path(args.communities) if args.communities else None,
                    graph_run_id="SYNTHETIC", analytics_run_id="SYNTHETIC", synthetic=True,
                    pagerank_convergence_status="SYNTHETIC", input_manifests={}, expected_nodes=None)
    if not (args.graph_manifest and args.analytics_latest) or args.nodes or args.paper_metrics or args.communities:
        raise ValueError("Production requires --graph-manifest and --analytics-latest; explicit datasets are synthetic-only")
    graph_path, analytics_path = normalize_path(args.graph_manifest), normalize_path(args.analytics_latest)
    graph, graph_sha = _read_document(graph_path, spark)
    analytics, analytics_sha = _read_document(analytics_path, spark)
    if graph.get("validation_status") not in {"SUCCESS", "PASS_WITH_WARNINGS"}:
        raise ValueError("Graph manifest status is not publishable")
    if graph.get("data_contract_version") != "1.0.0":
        raise ValueError("Graph data_contract_version must be 1.0.0")
    if not graph.get("run_id") or analytics.get("source_run_id") != graph["run_id"]:
        raise ValueError("GA-01 source_run_id does not match graph run_id")
    if (graph.get("reference_direction_status") != "RESOLVED"
            or graph.get("reference_direction_convention") != "citing_paper_id -> cited_paper_id"):
        raise ValueError("Graph citation direction is not the approved resolved convention")
    if analytics.get("status") not in {"SUCCESS", "SUCCESS_WITH_WARNINGS"} or not analytics.get("run_id"):
        raise ValueError("GA-01 pointer status/run_id is not publishable")
    if analytics.get("output_format") not in {"json", "parquet"}:
        raise ValueError("GA-01 pointer must declare output_format")
    if analytics.get("pagerank_convergence_status") not in {"CONVERGED", "NOT_CONVERGED"}:
        raise ValueError("GA-01 pointer must declare PageRank convergence status")
    node_path = graph.get("outputs", {}).get("nodes_path")
    if not node_path or not analytics.get("paper_metrics_path"):
        raise ValueError("Input handoff is missing declared dataset paths")
    if graph.get("outputs", {}).get("nodes_format") != "jsonl":
        raise ValueError("Graph manifest must declare nodes_format=jsonl")
    if not isinstance(graph.get("counts", {}).get("node_count"), int):
        raise ValueError("Graph manifest must declare counts.node_count")
    # Graph manifest di động có thể đặt tại `<handoff>/manifest/graph_manifest.json`.
    graph_base = graph_path
    if graph_path.rsplit("/", 2)[-2] == "manifest":
        graph_base = resolve_path(graph_path, "../graph_manifest.json")
    community = analytics.get("communities_path")
    return dict(nodes_path=resolve_path(graph_base, node_path),
                metrics_path=resolve_path(analytics_path, analytics["paper_metrics_path"]),
                output_format=analytics["output_format"],
                communities_path=resolve_path(analytics_path, community) if community else None,
                graph_run_id=graph["run_id"], analytics_run_id=analytics["run_id"], synthetic=False,
                pagerank_convergence_status=analytics["pagerank_convergence_status"],
                input_manifests={"graph": {"path": graph_path, "sha256": graph_sha},
                                 "analytics": {"path": analytics_path, "sha256": analytics_sha}},
                expected_nodes=graph.get("counts", {}).get("node_count"))


def _read_table(spark, path, fmt, schema):
    # Dùng URI `file://` tường minh cho đường dẫn cục bộ để tránh Hadoop defaultFS diễn giải nhầm thành đường dẫn HDFS.
    uri = path if path.startswith("hdfs:") else Path(path).as_uri()
    if fmt == "json":
        return spark.read.schema(schema).option("mode", "FAILFAST").json(uri)
    frame = spark.read.parquet(uri)
    fields = {field.name: field.dataType for field in frame.schema.fields}
    for field in schema.fields:
        if fields.get(field.name) != field.dataType:
            raise ValueError(f"{path}: wrong or missing type for {field.name}")
    return frame.select(*schema.fieldNames())


def _json_bytes(document):
    return (json.dumps(document, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n").encode("utf-8")


def collect_bounded_tables(tables, max_rows, max_bytes):
    """Đo kích thước tuần tự hóa phân tán và kiểm tra giới hạn dòng/byte trước khi collect kết quả về driver."""
    encoded = {}
    counts = {}
    total_rows, total_bytes = 0, 0
    try:
        for name, frame in tables.items():
            rows = frame.select(F.to_json(F.struct(*[F.col(c) for c in frame.columns]),
                                         {"ignoreNullFields": "false"}).alias("json")).persist(StorageLevel.DISK_ONLY)
            encoded[name] = rows
            stats = rows.agg(F.count("*").alias("rows"),
                             F.sum(F.length(F.encode("json", "UTF-8")) + 1).alias("bytes")).first()
            counts[name] = int(stats.rows)
            total_rows += int(stats.rows)
            total_bytes += int(stats.bytes or 0) + len(name) + 8
        if total_rows > max_rows or total_bytes > max_bytes:
            raise ValueError(f"Dashboard bundle bounds exceeded before collect: {total_rows} rows, {total_bytes} bytes; reduce --max-terms/--top-k-papers or raise explicit limits")
        values = {name: [json.loads(row.json) for row in rows.collect()] for name, rows in encoded.items()}
        return values, counts
    finally:
        for frame in encoded.values():
            frame.unpersist()


def _source_digest():
    digest = hashlib.sha256()
    for path in sorted(Path(__file__).parent.rglob("*")):
        if path.suffix in {".py", ".html"}:
            digest.update(str(path.relative_to(Path(__file__).parent)).encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


def _write_report(directory, manifest, coverage):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "data_coverage.md").write_text(
        f"# Evolution data coverage\n\nRun `{manifest['run_id']}`; synthetic: `{manifest['synthetic']}`.\n\n"
        + "| Measure | Observed count |\n|---|---:|\n"
        + "".join(f"| {name} | {value} |\n" for name, value in coverage.items())
        + "\nPer-year and per-scope metric denominators are in yearly_metrics.\n", encoding="utf-8")
    (directory / "execution_report.md").write_text(
        "# Evolution execution report\n\n"
        + "\n".join(f"- {key}: `{manifest[key]}`" for key in (
            "run_id", "code_revision", "source_sha256", "synthetic", "graph_run_id", "analytics_run_id",
            "pagerank_convergence_status", "elapsed_seconds", "output_root"))
        + "\n\nWarnings: " + json.dumps(manifest["warnings"], ensure_ascii=False)
        + "\n\nThis records this execution only; local execution does not verify HDFS/YARN.\n", encoding="utf-8")


def run_evolution(args, spark=None):
    started = time.monotonic()
    revision = get_git_revision()
    if not revision:
        raise ValueError("A verifiable repository Git revision is required")
    run_id = args.run_id or f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{revision}-{uuid.uuid4()}"
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,199}", run_id):
        raise ValueError("run_id must be a safe single path component (max 200 characters)")
    owns_spark = spark is None
    if owns_spark:
        spark = (SparkSession.builder.master(args.master).appName(f"citation-evolution-{run_id}")
                 .config("spark.driver.memory", args.driver_memory)
                 .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
                 .config("spark.ui.enabled", "false").getOrCreate())
        spark.sparkContext.setLogLevel("WARN")
    # Kế hoạch truy vấn khớp từ vựng/union rộng có thể sinh chuỗi mô tả SQL UI khổng lồ ngay cả
    # với dữ liệu nhỏ; giới hạn độ dài chuỗi kế hoạch độc lập với bộ nhớ dữ liệu.
    previous_plan_limit = spark.conf.get("spark.sql.maxPlanStringLength")
    spark.conf.set("spark.sql.maxPlanStringLength", "16384")
    cached = []
    fs = None
    stage = None
    owns_stage = False
    published = False
    try:
        inputs = resolve_inputs(args, spark)
        root = normalize_path(args.synthetic_output_root if inputs["synthetic"] else args.output_root)
        if inputs["synthetic"]:
            production_root = normalize_path(args.output_root)
            if (root == production_root or root.startswith(production_root.rstrip("/") + "/")
                    or production_root.startswith(root.rstrip("/") + "/")):
                raise ValueError("Synthetic output root overlaps production output root")
        fs = _fs(root, spark)
        # Bảo vệ tính bất biến của dữ liệu đầu vào ngay cả khi người dùng truyền nhầm thư mục đích trùng nguồn.
        for source in (inputs["nodes_path"], inputs["metrics_path"], inputs["communities_path"]):
            if source and (root == source or root.startswith(source.rstrip("/") + "/") or source.startswith(root.rstrip("/") + "/")):
                raise ValueError("Evolution output root overlaps an input dataset")
        run = fs.join(root, "runs", run_id)
        stage = fs.join(root, "_staging", run_id)
        failed = fs.join(root, "failed", run_id)
        if any(fs.exists(path) for path in (run, stage, failed)):
            stage = None
            raise FileExistsError(f"Run already exists: {run_id}")
        fs.make_directories(fs.parent(stage))
        fs.make_directory_exclusive(stage)
        owns_stage = True
        nodes = _read_table(spark, inputs["nodes_path"], "json", NODE_SCHEMA)
        metrics = _read_table(spark, inputs["metrics_path"], inputs["output_format"], METRIC_SCHEMA)
        community = (_read_table(spark, inputs["communities_path"], inputs["output_format"], COMMUNITY_SCHEMA)
                     if inputs["communities_path"] else None)
        joined = join_metadata(nodes, metrics, community).persist(StorageLevel.DISK_ONLY)
        cached.append(joined)
        coverage = compute_data_coverage(joined)
        if inputs["expected_nodes"] is not None and coverage["paper_count"] != inputs["expected_nodes"]:
            raise ValueError("Canonical node count differs from graph manifest")
        if coverage["valid_year_count"] == 0:
            raise ValueError("No valid-year papers; cannot generate a yearly dashboard")
        papers = prepare_text(compute_cohort_paper_ranks(joined.filter(valid_year()))).drop(
            "abstract", "authors", "extra_fields_json", "metadata_quality_flags", "_normalized_text"
        ).persist(StorageLevel.DISK_ONLY)
        cached.append(papers)
        occurrences, supported, vocabulary = select_vocabulary(
            papers, args.min_term_papers, args.min_active_years, args.max_terms)
        vocabulary = vocabulary.persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(vocabulary)
        supported_count = supported.count()
        joined.unpersist()
        scoped = build_scoped_papers(papers, occurrences, vocabulary).persist(StorageLevel.DISK_ONLY)
        cached.append(scoped)
        yearly = compute_yearly_metrics(scoped, args.quantile_accuracy).persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(yearly)
        totals = yearly.filter("scope_kind = 'all'").agg(F.sum("paper_count").alias("n")).first()
        if totals.n != coverage["valid_year_count"]:
            raise ValueError("Yearly paper count reconciliation failed")
        frequency, bounds = compute_frequency_series(scoped, papers, vocabulary)
        split = args.split_year if args.split_year is not None else (bounds[0] + bounds[1]) // 2
        if not bounds[0] <= split <= bounds[1]:
            raise ValueError("split-year must be inside the observed valid-year range")
        frequency = frequency.persist(StorageLevel.MEMORY_AND_DISK)
        cached.append(frequency)
        summary = classify_term_trends(frequency, split, args.min_late_papers, args.rising_ratio, args.declining_ratio)
        top = compute_top_papers(scoped, args.top_k_papers)
        tables = {
            "yearly_metrics": yearly.orderBy("year", "scope_kind", "scope_value"),
            "term_yearly_trends": frequency.filter("scope_kind = 'term'").orderBy("scope_value", "year"),
            "topic_yearly_trends": frequency.filter("scope_kind = 'topic'").orderBy("scope_value", "year"),
            "term_summary": summary.orderBy("term"),
            "top_papers": top.orderBy("scope_kind", "scope_value", "year", "ranking_metric", "rank_in_scope"),
        }
        bundle, counts = collect_bounded_tables(tables, args.max_bundle_rows, args.max_bundle_bytes)
        bundle.update(schema_version=SCHEMA_VERSION, data_coverage=coverage)
        bundle_bytes = _json_bytes(bundle)
        if len(bundle_bytes) > args.max_bundle_bytes:
            raise ValueError("Final dashboard bundle exceeds --max-bundle-bytes")
        outputs, schemas = {}, {}
        for name, frame in tables.items():
            frame.write.mode("errorifexists").format(args.output_format).save(fs.join(stage, name))
            outputs[name] = fs.join(run, name)
            schemas[name] = frame.schema.jsonValue()
        exclusions = {key: coverage[key] for key in ("missing_year_count", "out_of_range_year_count", "missing_metric_count")}
        for name, content in (("data_coverage", _json_bytes(coverage)),
                              ("excluded_summary", _json_bytes(exclusions)), ("dashboard_bundle", bundle_bytes)):
            filename = name + ".json"
            fs.write_bytes_exclusive(fs.join(stage, filename), content)
            outputs[name] = fs.join(run, filename)
        warnings = []
        if inputs["pagerank_convergence_status"] == "NOT_CONVERGED":
            warnings.append("Upstream PageRank is NOT_CONVERGED; rankings are not convergence-confirmed")
        if coverage["missing_metric_count"]:
            warnings.append(f"{coverage['missing_metric_count']} canonical papers have no graph metrics row")
        retained_count = counts["term_summary"]
        if retained_count < supported_count:
            warnings.append(f"Vocabulary capped: retained {retained_count} of {supported_count} supported terms")
        if not retained_count:
            warnings.append("No terms meet support thresholds; lower explicit thresholds to explore smaller corpora")
        dirty = bool(subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True, check=True).stdout.strip())
        manifest = dict(schema_version=SCHEMA_VERSION, data_contract_version="1.0.0", run_id=run_id,
                        code_revision=revision, code_dirty=dirty, source_sha256=_source_digest(),
                        created_at=datetime.now(timezone.utc).isoformat(),
                        status="SUCCESS_WITH_WARNINGS" if warnings else "SUCCESS",
                        synthetic=inputs["synthetic"], graph_run_id=inputs["graph_run_id"],
                        analytics_run_id=inputs["analytics_run_id"],
                        pagerank_convergence_status=inputs["pagerank_convergence_status"],
                        communities_included=community is not None, input_manifests=inputs["input_manifests"],
                        input_datasets={key: inputs[key] for key in ("nodes_path", "metrics_path", "communities_path")},
                        output_root=root, output_format=args.output_format, outputs=outputs, schemas=schemas,
                        counts=counts, exclusions=exclusions, year_min=bounds[0], year_max=bounds[1],
                        bundle_sha256=hashlib.sha256(bundle_bytes).hexdigest(), bundle_bytes=len(bundle_bytes),
                        parameters={**{key: getattr(args, key) for key in (
                            "min_term_papers", "min_active_years", "max_terms", "min_late_papers", "rising_ratio",
                            "declining_ratio", "top_k_papers", "quantile_accuracy", "max_bundle_rows", "max_bundle_bytes")},
                            "split_year": split, "lexicon_version": LEXICON_VERSION,
                            "stop_words": list(STOP_WORDS), "topics": TOPICS,
                            "supported_term_count": supported_count, "retained_term_count": retained_count},
                        warnings=warnings, elapsed_seconds=round(time.monotonic() - started, 3))
        manifest_path = fs.join(run, "evolution_manifest.json")
        fs.write_bytes_exclusive(fs.join(stage, "evolution_manifest.json"), _json_bytes(manifest))
        fs.make_directories(fs.parent(run))
        if fs.exists(run):
            raise FileExistsError(f"Refusing to overwrite published run: {run}")
        if not fs.rename(stage, run):
            raise RuntimeError("Atomic evolution run publication failed")
        published = True
        if not inputs["synthetic"]:
            pointer = dict(schema_version=SCHEMA_VERSION, status=manifest["status"], run_id=run_id, manifest_path=manifest_path)
            temporary = fs.join(root, "_staging_pointers", run_id + ".json")
            fs.write_bytes_exclusive(temporary, _json_bytes(pointer))
            if not fs.replace_atomic(temporary, fs.join(root, "latest.json")):
                raise RuntimeError("Atomic latest pointer replacement failed; immutable run retained")
        reports = fs.join(root, "reports", run_id) if inputs["synthetic"] else args.reports_dir
        _write_report(reports, manifest, coverage)
        return {"manifest_path": manifest_path, "manifest": manifest}
    except Exception as exc:
        if fs is not None and stage and owns_stage and not published and fs.exists(stage):
            fs.write_bytes_exclusive(fs.join(stage, "failure.json"), _json_bytes({"status": "FAILED", "error": str(exc)}))
            fs.make_directories(fs.parent(failed))
            fs.rename(stage, failed)
        raise
    finally:
        for frame in reversed(cached):
            frame.unpersist()
        spark.conf.set("spark.sql.maxPlanStringLength", previous_plan_limit)
        if owns_spark:
            spark.stop()


def main(argv=None):
    args = parse_args(argv)
    try:
        with contextlib.redirect_stdout(sys.stderr):
            result = run_evolution(args)
        print(result["manifest_path"])
        return 0
    except Exception as exc:
        print(f"Evolution failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
