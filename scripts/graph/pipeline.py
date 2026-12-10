"""Pipeline PySpark kiểm định cấu trúc và công bố đồ thị trích dẫn có hướng."""

import argparse
import json
import sys
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import Observation, SparkSession, functions as F

from scripts.graph.run_manager import (
    BLOCKED,
    FAILED,
    PASS_WITH_WARNINGS,
    SUCCESS,
    LocalFileSystem,
    RunConflictError,
    RunManager,
    RunManagerError,
    SourceManifestResult,
    filesystem_for_path as _file_system_for,
    build_graph_manifest,
    get_execution_environment,
    get_git_revision,
    graph_code_sha256,
    new_run_id,
    preflight_source_manifest,
    paths_overlap,
    serialize_graph_manifest,
    utc_timestamp,
    validate_run_id,
)
from scripts.graph.schemas import (
    DATA_CONTRACT_VERSION,
    EDGE_SCHEMA,
    GRAPH_CONTRACT_VERSION,
    NODE_SCHEMA,
    UNRESOLVED_SCHEMA,
)
from scripts.graph.stats import build_graph_stats
from scripts.graph.validation import validate_graph, validate_unresolved_references

DEFAULT_GRAPH_ROOT = "/project/citation-network/v10/graph/v1"
DEFAULT_TARGET_PART_MIB = 128
EXIT_SUCCESS = 0
EXIT_FAILED = 2
EXIT_BLOCKED = 3
EXIT_ERROR = 1
REQUIRED_RUNTIME_FIELDS = (
    "spark_version",
    "hadoop_version",
    "python_version",
    "application_id",
)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Validate and publish a directed citation graph run."
    )
    parser.add_argument(
        "--nodes",
        default=None,
        help="Optional node path; must match the source manifest.",
    )
    parser.add_argument(
        "--edges",
        default=None,
        help="Optional internal-edge path; must match the source manifest.",
    )
    parser.add_argument(
        "--unresolved-references",
        default=None,
        help=(
            "Optional unresolved-reference path; must match the source "
            "manifest's reference_targets_unresolved.jsonl entry."
        ),
    )
    parser.add_argument(
        "--source-manifest",
        default=None,
        help="Path to the upstream DE-07 manifest; required to publish.",
    )
    parser.add_argument(
        "--output-root",
        "--base-dir",
        dest="output_root",
        default=DEFAULT_GRAPH_ROOT,
        help="Graph root containing _staging/, runs/, and failed/.",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help=(
            "Optional run ID in YYYYMMDDTHHMMSSZ-<full_git_sha>-<uuid4> "
            "format; defaults to a new ID."
        ),
    )
    parser.add_argument(
        "--data-contract-version",
        default=None,
        help=(
            "Optional required source version. Must match both the supported "
            "version and the source manifest."
        ),
    )
    parser.add_argument(
        "--target-part-mib",
        type=int,
        default=DEFAULT_TARGET_PART_MIB,
        help="Approximate uncompressed JSONL size per output part (default 128 MiB).",
    )
    args = parser.parse_args(argv)
    if args.target_part_mib < 1:
        parser.error("--target-part-mib must be a positive integer")
    return args


def _status_manifest(
    *,
    manager,
    run,
    preflight,
    runtime,
    nodes_input_path,
    edges_input_path,
    unresolved_references_input_path,
    counts,
    validation_status,
    partitioning=None,
    output_files=None,
):
    filesystem = manager.filesystem
    publishable = validation_status in {SUCCESS, PASS_WITH_WARNINGS}
    manifest = build_graph_manifest(
        graph_contract_version=GRAPH_CONTRACT_VERSION,
        data_contract_version=preflight.data_contract_version,
        run_id=run.run_id,
        created_at=run.created_at,
        code_revision=run.code_revision,
        reference_direction_status=preflight.reference_direction_status,
        reference_direction_convention=(
            preflight.reference_direction_convention
        ),
        source_manifest_path=preflight.path,
        source_manifest_sha256=preflight.sha256,
        nodes_input_path=nodes_input_path,
        edges_input_path=edges_input_path,
        unresolved_references_input_path=unresolved_references_input_path,
        nodes_output_path=(
            filesystem.join(run.published_path, "nodes")
            if publishable
            else None
        ),
        edges_output_path=(
            filesystem.join(
                run.published_path,
                "edges",
                "internal",
            )
            if publishable
            else None
        ),
        execution_environment=runtime,
        counts=counts,
        validation_status=validation_status,
    )
    if partitioning is not None:
        manifest["outputs"]["partitioning"] = partitioning
    if output_files is not None:
        manifest["outputs"]["files"] = output_files
        manifest["outputs"]["checksum_scope"] = "Input SHA-256 only"
    manifest["dataset"] = {
        "name": preflight.dataset_name,
        "version": preflight.dataset_version,
    }
    manifest["inputs"]["files"] = preflight.checked_inputs
    manifest["counts"]["unresolved_reference_count"] = preflight.expected_unresolved_reference_count
    manifest["execution_environment"].update(runtime)
    manifest["warnings"] = preflight.warnings
    manifest["blockers"] = preflight.reasons
    return manifest


def _materialization_summary(manifest, exit_code, reason=None):
    completed_at = datetime.now(timezone.utc)
    started_at = datetime.fromisoformat(manifest["created_at"])
    manifest["execution"] = {
        "started_at": manifest["created_at"],
        "processing_completed_at": completed_at.isoformat(),
        "processing_seconds": round((completed_at - started_at).total_seconds(), 3),
        "exit_code": exit_code,
    }
    return {
        "report_type": "spark_materialization_summary",
        "materialization_mode": "copy_to_versioned_output",
        **{
            key: manifest[key]
            for key in (
                "run_id", "dataset", "graph_contract_version", "data_contract_version",
                "code_revision", "source_manifest", "inputs", "outputs", "counts",
                "execution_environment", "execution", "validation_status", "warnings", "blockers",
            )
        },
        "reason": reason,
    }


def _empty_graph_validation_report(run, status, reason):
    return {
        "report_type": "graph_validation",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "run_id": run.run_id,
        "validation_status": status,
        "integrity_status": "NOT_RUN",
        "finding_stage": "input_preflight" if status == BLOCKED else "execution",
        "reason": reason,
        "node_count": None,
        "candidate_edge_count": None,
        "valid_edge_count": None,
        "unresolved_reference_count": None,
        "checks": None,
    }


def _empty_stats_report(status, reason):
    return {
        "report_type": "graph_stats",
        "contract_version": GRAPH_CONTRACT_VERSION,
        "validation_status": status,
        "node_count": None,
        "candidate_edge_count": None,
        "valid_edge_count": None,
        "unresolved_reference_count": None,
        "density": None,
        "density_definition": (
            "|E| / (|V| * (|V| - 1)); "
            "directed simple graph without self-loops"
        ),
        "validation_counts": None,
        "reason": reason,
    }


def output_partition_count(byte_size, record_count, target_part_mib):
    target_bytes = target_part_mib * 1024 * 1024
    by_size = (byte_size + target_bytes - 1) // target_bytes
    return max(1, min(record_count, by_size))


def _write_graph_data(dataframe, output_path, partitions):
    """Ghi JSONL bảo toàn đầy đủ schema và trường null mà không collect dữ liệu đồ thị về driver."""
    current = dataframe.rdd.getNumPartitions()
    if partitions < current:
        dataframe = dataframe.coalesce(partitions)
    elif partitions > current:
        dataframe = dataframe.repartition(partitions)
    observation = Observation()
    (
        dataframe.observe(observation, F.count(F.lit(1)).alias("record_count")).write
        .mode("errorifexists")
        .option("ignoreNullFields", "false")
        .option("compression", "none")
        .option("lineSep", "\n")
        .json(output_path)
    )
    return observation.get["record_count"]


def _output_inventory(filesystem, path, record_count):
    files = filesystem.part_file_sizes(path)
    if not files:
        raise RunManagerError(f"No JSONL part files were written: {path}")
    return {
        "record_count": record_count,
        "file_count": len(files),
        "byte_size": sum(files.values()),
        "parts": [{"name": name, "byte_size": size} for name, size in sorted(files.items())],
    }


def _print_failure(run, status, reasons):
    print(json.dumps({
        "run_id": run.run_id,
        "validation_status": status,
        "failure_path": run.failed_path,
        "reasons": reasons,
    }, indent=2))


def _write_blocked_run(
    manager,
    run,
    preflight,
    runtime,
    input_report,
    reason,
    nodes_input_path,
    edges_input_path,
    unresolved_references_input_path,
):
    graph_report = _empty_graph_validation_report(run, BLOCKED, reason)
    stats = _empty_stats_report(BLOCKED, reason)
    graph_manifest = _status_manifest(
        manager=manager,
        run=run,
        preflight=preflight,
        runtime=runtime,
        nodes_input_path=nodes_input_path,
        edges_input_path=edges_input_path,
        unresolved_references_input_path=unresolved_references_input_path,
        counts={
            "node_count": None,
            "candidate_edge_count": None,
            "valid_edge_count": None,
            "published_edge_count": None,
        },
        validation_status=BLOCKED,
    )
    graph_report["execution_environment"] = runtime
    graph_report["source_manifest"] = graph_manifest["source_manifest"]
    manager.write_json(run, "reports/input_validation.json", input_report)
    manager.write_json(run, "reports/graph_validation.json", graph_report)
    manager.write_json(run, "reports/graph_stats.json", stats)
    manager.write_json(
        run, "reports/spark_materialization_summary.json",
        _materialization_summary(graph_manifest, EXIT_BLOCKED, reason),
    )
    manager.write_bytes(
        run,
        "manifest/graph_manifest.json",
        serialize_graph_manifest(graph_manifest),
    )
    manager.fail(
        run,
        BLOCKED,
        reason,
        {
            "input_validation": input_report,
            "graph_validation": graph_report,
        },
    )
    _print_failure(run, BLOCKED, preflight.reasons)


def _write_exception_diagnostics(
    manager,
    run,
    exception,
    preflight,
    runtime,
    nodes_input_path,
    edges_input_path,
    unresolved_references_input_path,
    validation,
):
    """Bổ sung các báo cáo chẩn đoán còn thiếu trước khi chuyển lượt chạy gặp ngoại lệ sang `failed/`."""
    filesystem = manager.filesystem
    failure_reason = f"{type(exception).__name__}: {exception}"
    report_specs = (
        ("reports/input_validation.json", {
            **preflight.as_report(),
            "status": FAILED,
            "failure_reason": failure_reason,
        }),
        (
            "reports/graph_validation.json",
            _empty_graph_validation_report(run, FAILED, failure_reason),
        ),
        ("reports/graph_stats.json", _empty_stats_report(FAILED, failure_reason)),
    )
    diagnostic_errors = []
    for relative_path, report in report_specs:
        destination = filesystem.join(run.staging_path, relative_path)
        if not filesystem.exists(destination):
            try:
                manager.write_json(run, relative_path, report)
            except Exception as diagnostic_exception:
                diagnostic_errors.append(str(diagnostic_exception))

    manifest_path = filesystem.join(
        run.staging_path,
        "manifest",
        "graph_manifest.json",
    )
    if not filesystem.exists(manifest_path):
        counts = {
            "node_count": None,
            "candidate_edge_count": None,
            "valid_edge_count": None,
            "published_edge_count": None,
        }
        if validation is not None:
            counts.update(
                {
                    "node_count": validation.get("node_count"),
                    "candidate_edge_count": validation.get(
                        "candidate_edge_count"
                    ),
                    "valid_edge_count": validation.get("valid_edge_count"),
                }
            )
        try:
            manifest = _status_manifest(
                manager=manager,
                run=run,
                preflight=preflight,
                runtime=runtime,
                nodes_input_path=nodes_input_path,
                edges_input_path=edges_input_path,
                unresolved_references_input_path=(
                    unresolved_references_input_path
                ),
                counts=counts,
                validation_status=FAILED,
            )
            summary_path = filesystem.join(run.staging_path, "reports", "spark_materialization_summary.json")
            failure_summary = _materialization_summary(manifest, EXIT_ERROR, failure_reason)
            if not filesystem.exists(summary_path):
                manager.write_json(run, "reports/spark_materialization_summary.json", failure_summary)
            manager.write_bytes(
                run,
                "manifest/graph_manifest.json",
                serialize_graph_manifest(manifest),
            )
        except Exception as diagnostic_exception:
            diagnostic_errors.append(str(diagnostic_exception))

    manager.fail(
        run,
        FAILED,
        failure_reason,
        {
            "exception_type": type(exception).__name__,
            "diagnostic_errors": diagnostic_errors,
        },
    )


def run_pipeline(args, spark=None):
    code_revision = get_git_revision()
    try:
        if not isinstance(code_revision, str):
            raise RunManagerError(
                "Cannot start graph run: current Git commit SHA is unavailable."
            )
        run_id = getattr(args, "run_id", None) or new_run_id(code_revision)
        validate_run_id(run_id, code_revision)
    except RunManagerError as exc:
        print(
            json.dumps(
                {
                    "status": BLOCKED,
                    "reason": str(exc),
                },
                indent=2,
            )
        )
        return EXIT_BLOCKED
    created_at = utc_timestamp()

    owns_spark = spark is None
    if spark is None:
        spark = (
            SparkSession.builder
            .appName("DirectedCitationGraphValidation")
            .getOrCreate()
        )
    spark.sparkContext.setLogLevel("WARN")

    run = None
    manager = None
    preflight = SourceManifestResult(status=BLOCKED)
    runtime = get_execution_environment(spark)
    runtime["execution_mode"] = spark.sparkContext.master
    runtime["code_tree_sha256"] = graph_code_sha256()
    validation = None
    edges = None
    nodes_input_path = getattr(args, "nodes", None)
    edges_input_path = getattr(args, "edges", None)
    unresolved_references_input_path = getattr(
        args,
        "unresolved_references",
        None,
    )
    try:
        output_root = getattr(
            args,
            "output_root",
            getattr(args, "base_dir", DEFAULT_GRAPH_ROOT),
        )
        output_filesystem = _file_system_for(output_root, spark)
        run_root = (
            output_filesystem.to_uri(output_root)
            if isinstance(output_filesystem, LocalFileSystem)
            else output_root
        )
        manager = RunManager(
            run_root,
            output_filesystem,
        )
        try:
            run = manager.allocate_run(
                run_id,
                code_revision=code_revision,
                created_at=created_at,
            )
        except RunConflictError as exc:
            print(
                json.dumps(
                    {
                        "run_id": run_id,
                        "status": BLOCKED,
                        "reason": str(exc),
                    },
                    indent=2,
                )
            )
            return EXIT_BLOCKED

        source_manifest_path = getattr(args, "source_manifest", None)
        input_location = (
            source_manifest_path
            or nodes_input_path
            or edges_input_path
            or output_root
        )
        input_filesystem = _file_system_for(input_location, spark)
        if source_manifest_path:
            input_root = input_filesystem.parent(source_manifest_path)
            if paths_overlap(
                run_root,
                input_root,
                output_filesystem,
                input_filesystem,
            ):
                print(
                    json.dumps(
                        {
                            "run_id": run.run_id,
                            "status": BLOCKED,
                            "reason": (
                                "Graph output root overlaps the "
                                "manifest-declared input root."
                            ),
                            "output_root": run_root,
                            "input_root": input_root,
                        },
                        indent=2,
                    )
                )
                return EXIT_BLOCKED
        print(
            "Checking manifest, JSONL schemas and input SHA-256...",
            file=sys.stderr,
            flush=True,
        )
        try:
            preflight = preflight_source_manifest(
                input_filesystem,
                source_manifest_path,
                nodes_input_path,
                edges_input_path,
                {DATA_CONTRACT_VERSION},
                getattr(args, "data_contract_version", None),
                unresolved_references_input_path,
            )
        except Exception as exc:
            preflight = SourceManifestResult(
                status=BLOCKED,
                path=source_manifest_path,
                reasons=[f"Source manifest preflight failed: {exc}"],
            )

        for source_path in (
            preflight.nodes_path,
            preflight.edges_path,
            preflight.unresolved_references_path,
        ):
            if source_path and paths_overlap(
                run_root, source_path, output_filesystem, input_filesystem
            ):
                print(
                    f"Graph output root overlaps a manifest input: {source_path}",
                    file=sys.stderr,
                )
                return EXIT_BLOCKED

        missing_runtime = [
            field
            for field in REQUIRED_RUNTIME_FIELDS
            if not isinstance(runtime.get(field), str) or not runtime[field]
        ]
        if missing_runtime:
            preflight.status = BLOCKED
            preflight.reasons.extend(
                f"Required runtime metadata unavailable: {field}."
                for field in missing_runtime
            )

        try:
            manager.begin_run(run)
        except RunConflictError as exc:
            print(
                json.dumps(
                    {
                        "run_id": run.run_id,
                        "status": BLOCKED,
                        "reason": str(exc),
                    },
                    indent=2,
                )
            )
            return EXIT_BLOCKED

        if preflight.status == BLOCKED:
            input_report = {
                **preflight.as_report(),
                "status": BLOCKED,
            }
            reason = "Required source-manifest or runtime prerequisites are blocked."
            _write_blocked_run(
                manager,
                run,
                preflight,
                runtime,
                input_report,
                reason,
                nodes_input_path,
                edges_input_path,
                unresolved_references_input_path,
            )
            return EXIT_BLOCKED

        nodes_input_path = preflight.nodes_path
        edges_input_path = preflight.edges_path
        unresolved_references_input_path = (
            preflight.unresolved_references_path
        )
        if isinstance(input_filesystem, LocalFileSystem):
            nodes_input_path = input_filesystem.to_uri(nodes_input_path)
            edges_input_path = input_filesystem.to_uri(edges_input_path)
            unresolved_references_input_path = input_filesystem.to_uri(
                unresolved_references_input_path
            )
        nodes = (
            spark.read
            .schema(NODE_SCHEMA)
            .option("mode", "FAILFAST")
            .json(nodes_input_path)
        )
        edges = (
            spark.read
            .schema(EDGE_SCHEMA)
            .option("mode", "FAILFAST")
            .json(edges_input_path)
        )

        print("Checking graph structure with Spark...", file=sys.stderr, flush=True)
        # Chỉ lưu đệm (persist) cột paper_id và bảng cạnh trên đĩa executor để các thao tác
        # kiểm định lặp lại không phải phân tích lại nhiều tệp JSONL nguồn dung lượng lớn.
        node_ids = nodes.select("paper_id").persist(StorageLevel.DISK_ONLY)
        edges = edges.persist(StorageLevel.DISK_ONLY)
        try:
            observed_node_records = node_ids.count()
            observed_edge_records = edges.count()
            validation = validate_graph(node_ids, edges)
            unresolved_checks = {
                "unresolved_missing_source_count": 0,
                "unresolved_present_target_count": 0,
            }
            if preflight.expected_unresolved_reference_count:
                unresolved = (
                    spark.read.schema(UNRESOLVED_SCHEMA)
                    .option("mode", "FAILFAST")
                    .json(unresolved_references_input_path)
                )
                unresolved_checks = validate_unresolved_references(node_ids, unresolved)
            validation["checks"].update(unresolved_checks)
            validation["passed"] = validation["passed"] and not any(unresolved_checks.values())
        finally:
            node_ids.unpersist()
        count_mismatches = []
        if observed_node_records != preflight.expected_node_count:
            count_mismatches.append(
                "Node record count differs from source manifest: "
                f"{observed_node_records} != {preflight.expected_node_count}."
            )
        if observed_edge_records != preflight.expected_edge_count:
            count_mismatches.append(
                "Edge record count differs from source manifest: "
                f"{observed_edge_records} != {preflight.expected_edge_count}."
            )

        if count_mismatches:
            validation_status = BLOCKED
        elif not validation["passed"]:
            validation_status = FAILED
        elif preflight.warnings:
            validation_status = PASS_WITH_WARNINGS
        else:
            validation_status = SUCCESS
        validation["validation_status"] = validation_status

        input_report = {
            **preflight.as_report(),
            "status": (
                BLOCKED
                if count_mismatches
                else preflight.status
            ),
            "readiness_status": BLOCKED if count_mismatches else preflight.as_report()["readiness_status"],
            "observed_node_records": observed_node_records,
            "observed_edge_records": observed_edge_records,
            "count_mismatches": count_mismatches,
        }
        manager.write_json(run, "reports/input_validation.json", input_report)

        published_count = None
        partitioning = None
        output_files = None
        if validation_status in {SUCCESS, PASS_WITH_WARNINGS}:
            staged_nodes_path = manager.filesystem.join(
                run.staging_path,
                "nodes",
            )
            staged_edges_path = manager.filesystem.join(
                run.staging_path,
                "edges",
                "internal",
            )
            target_part_mib = getattr(args, "target_part_mib", DEFAULT_TARGET_PART_MIB)
            partitioning = {
                "target_part_mib": target_part_mib,
                "node_partitions": output_partition_count(
                    preflight.checked_inputs["nodes"]["byte_size"],
                    observed_node_records,
                    target_part_mib,
                ),
                "edge_partitions": output_partition_count(
                    preflight.checked_inputs["edges"]["byte_size"],
                    observed_edge_records,
                    target_part_mib,
                ),
            }
            print("Writing validated nodes and edges...", file=sys.stderr, flush=True)
            written_nodes = _write_graph_data(nodes, staged_nodes_path, partitioning["node_partitions"])
            published_count = _write_graph_data(edges, staged_edges_path, partitioning["edge_partitions"])
            if (written_nodes, published_count) != (validation["node_count"], validation["valid_edge_count"]):
                raise RunManagerError("Written Spark row counts differ from validated graph counts.")
            output_files = {
                "nodes": _output_inventory(manager.filesystem, staged_nodes_path, written_nodes),
                "edges": _output_inventory(manager.filesystem, staged_edges_path, published_count),
            }

        report_validation = {
            **validation,
            "passed": validation_status in {SUCCESS, PASS_WITH_WARNINGS},
            "validation_status": validation_status,
            "unresolved_reference_count": preflight.expected_unresolved_reference_count,
        }
        if validation_status == BLOCKED:
            report_validation["passed"] = False
        graph_report = {
            "report_type": "graph_validation",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "run_id": run.run_id,
            "validation_status": validation_status,
            "integrity_status": {
                SUCCESS: "PASS", PASS_WITH_WARNINGS: PASS_WITH_WARNINGS,
            }.get(validation_status, "FAIL"),
            "finding_stage": "graph_integrity",
            "node_count": validation["node_count"],
            "candidate_edge_count": validation["candidate_edge_count"],
            "valid_edge_count": validation["valid_edge_count"],
            "unresolved_reference_count": preflight.expected_unresolved_reference_count,
            "checks": validation["checks"],
            "count_mismatches": count_mismatches,
        }
        stats = {
            **build_graph_stats(report_validation),
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "input": {
                "nodes": nodes_input_path,
                "edges": edges_input_path,
                "unresolved_references": unresolved_references_input_path,
            },
        }
        if published_count is not None:
            stats["published_edge_count"] = published_count

        graph_manifest = _status_manifest(
            manager=manager,
            run=run,
            preflight=preflight,
            runtime=runtime,
            nodes_input_path=nodes_input_path,
            edges_input_path=edges_input_path,
            unresolved_references_input_path=(
                unresolved_references_input_path
            ),
            counts={
                "node_count": validation["node_count"],
                "candidate_edge_count": validation["candidate_edge_count"],
                "valid_edge_count": validation["valid_edge_count"],
                "published_edge_count": published_count,
            },
            validation_status=validation_status,
            partitioning=partitioning,
            output_files=output_files,
        )
        graph_report.update({
            "execution_environment": runtime,
            "source_manifest": graph_manifest["source_manifest"],
            "inputs": graph_manifest["inputs"],
            "outputs": graph_manifest["outputs"],
            "warnings": preflight.warnings,
        })
        exit_code = {BLOCKED: EXIT_BLOCKED, FAILED: EXIT_FAILED}.get(validation_status, EXIT_SUCCESS)
        failure_reason = {
            BLOCKED: "Source manifest record counts do not match input datasets.",
            FAILED: "Structural graph validation failed.",
        }.get(validation_status)
        materialization = _materialization_summary(graph_manifest, exit_code, failure_reason)
        manager.write_json(run, "reports/graph_validation.json", graph_report)
        manager.write_json(run, "reports/graph_stats.json", stats)
        manager.write_json(run, "reports/spark_materialization_summary.json", materialization)
        manager.write_bytes(
            run,
            "manifest/graph_manifest.json",
            serialize_graph_manifest(graph_manifest),
        )

        if validation_status == BLOCKED:
            manager.fail(
                run,
                BLOCKED,
                failure_reason,
                {
                    "input_validation": input_report,
                    "graph_validation": graph_report,
                },
            )
            _print_failure(run, BLOCKED, count_mismatches)
            return EXIT_BLOCKED
        if validation_status == FAILED:
            manager.fail(
                run,
                FAILED,
                failure_reason,
                graph_report,
            )
            _print_failure(run, FAILED, [failure_reason])
            return EXIT_FAILED

        published_path = manager.publish(
            run,
            validation,
            preflight.status,
        )
        print(
            json.dumps(
                {
                    "run_id": run.run_id,
                    "validation_status": validation_status,
                    "published_path": published_path,
                },
                indent=2,
            )
        )
        return EXIT_SUCCESS

    except Exception as exc:
        if run is not None and manager is not None and run.state == "STAGING":
            _write_exception_diagnostics(
                manager,
                run,
                exc,
                preflight,
                runtime,
                nodes_input_path,
                edges_input_path,
                unresolved_references_input_path,
                validation,
            )
        raise
    finally:
        if edges is not None and edges.is_cached:
            edges.unpersist()
        if owns_spark:
            spark.stop()


def main(argv=None, spark=None):
    args = parse_args(argv)
    try:
        return run_pipeline(args, spark=spark)
    except Exception as exc:
        print(
            f"Graph pipeline failed: {exc}",
            file=sys.stderr,
        )
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
