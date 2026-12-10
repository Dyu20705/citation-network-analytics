"""Kiểm thử tích hợp Spark cục bộ cho quy trình điều phối lượt chạy dựng đồ thị."""

import hashlib
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

if pyspark is not None:
    from pyspark.sql import SparkSession

    from scripts.graph.compare_runs import comparable_results
    from scripts.graph.overview import draw_overview, summarize_graph
    from scripts.graph.pipeline import (
        EXIT_BLOCKED,
        EXIT_FAILED,
        EXIT_SUCCESS,
        _file_system_for,
        main as pipeline_main,
    )
    from scripts.graph.run_manager import (
        EXPECTED_REFERENCE_DIRECTION,
        HadoopFileSystem,
        LocalFileSystem,
        new_run_id,
    )
    from scripts.graph.schemas import DATA_CONTRACT_VERSION


@unittest.skipUnless(pyspark is not None, "PySpark is required for Spark integration tests")
class GraphPipelineIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("citation-graph-pipeline-integration-test")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.fixture_root = (
            Path(__file__).resolve().parents[1] / "fixtures" / "graph"
        )

    @classmethod
    def tearDownClass(cls):
        if pyspark is not None:
            cls.spark.stop()

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.input_dir = self.root / "input"
        self.input_dir.mkdir()
        self.output_root = self.root / "graph" / "v1"

    def tearDown(self):
        self.temp_dir.cleanup()

    @staticmethod
    def _local_uri(path):
        return Path(path).resolve().as_uri()

    def test_existing_local_absolute_path_uses_file_uri_for_spark(self):
        local_path = self.input_dir / "papers_clean.jsonl"
        local_path.write_text('{"paper_id":"A"}\n', encoding="utf-8")

        filesystem = _file_system_for(str(local_path), self.spark)

        self.assertIsInstance(filesystem, LocalFileSystem)
        self.assertEqual(filesystem.to_uri(str(local_path)), local_path.as_uri())

    def test_explicit_file_uri_selects_local_filesystem(self):
        filesystem = _file_system_for(
            self._local_uri(self.input_dir),
            self.spark,
        )

        self.assertIsInstance(filesystem, LocalFileSystem)

    def test_explicit_hdfs_uri_keeps_hadoop_filesystem(self):
        filesystem = _file_system_for(
            "hdfs://localhost:9000/project/citation-network/v10/graph/v1",
            self.spark,
        )

        self.assertIsInstance(filesystem, HadoopFileSystem)

    def test_overview_keeps_edge_direction_missing_years_and_isolated_nodes(self):
        nodes = self.input_dir / "overview-nodes.jsonl"
        edges = self.input_dir / "overview-edges.jsonl"
        nodes.write_text(
            '{"paper_id":"A","year":2010}\n'
            '{"paper_id":"B","year":1969}\n'
            '{"paper_id":"C","year":null}\n'
            '{"paper_id":"D","year":2021}\n', encoding="utf-8",
        )
        edges.write_text(
            '{"citing_paper_id":"A","cited_paper_id":"B"}\n'
            '{"citing_paper_id":"C","cited_paper_id":"A"}\n', encoding="utf-8",
        )
        papers, flows = summarize_graph(self.spark, {
            "outputs": {"nodes_path": nodes.as_uri(), "edges_path": edges.as_uri()},
            "counts": {"node_count": 4, "published_edge_count": 2},
        })
        self.assertEqual(papers, {0: 1, 7: 1, 9: 1, 10: 1})
        self.assertEqual(flows, {(7, 0): 1, (10, 7): 1})
        labels = [path.find("title").text for path in draw_overview(papers, flows).findall("path")]
        self.assertEqual(labels, ["2010–14 → ≤1969 · 1 cạnh", "Không rõ năm → 2010–14 · 1 cạnh"])

    def test_hadoop_adapter_round_trips_bytes_and_renames_exclusively(self):
        filesystem = HadoopFileSystem(self.spark)
        source = self._local_uri(self.input_dir / "staging")
        destination = self._local_uri(self.input_dir / "published")
        filesystem.make_directory_exclusive(source)
        path = filesystem.join(source, "report.json")
        data = '{"title":"Tiếng Việt"}\n'.encode("utf-8")
        filesystem.write_bytes_exclusive(path, data)

        self.assertEqual(filesystem.read_bytes(path), data)
        self.assertEqual(b"".join(filesystem.iter_bytes(path, 3)), data)
        self.assertEqual(filesystem.sha256(path), hashlib.sha256(data).hexdigest())
        self.assertTrue(filesystem.rename(source, destination))
        self.assertFalse(filesystem.exists(source))
        self.assertEqual(filesystem.read_bytes(filesystem.join(destination, "report.json")), data)

        filesystem.make_directory_exclusive(source)
        with self.assertRaisesRegex(Exception, "FileAlreadyExistsException"):
            filesystem.rename(source, destination)
        self.assertTrue(filesystem.exists(source))

        # Cập nhật con trỏ phải thay thế nguyên tử tệp cũ, không tạo khoảng trống bị mất tệp ở giữa.
        pointer = self._local_uri(self.input_dir / "latest.json")
        staged_pointer = self._local_uri(self.input_dir / "latest.next.json")
        filesystem.write_bytes_exclusive(pointer, b'{"run_id":"old"}')
        filesystem.write_bytes_exclusive(staged_pointer, b'{"run_id":"new"}')
        self.assertTrue(filesystem.replace_atomic(staged_pointer, pointer))
        self.assertEqual(filesystem.read_bytes(pointer), b'{"run_id":"new"}')
        self.assertFalse(filesystem.exists(staged_pointer))

    def _prepare_source(self, fixture_name="valid", direction_status="RESOLVED"):
        fixture_dir = self.fixture_root / fixture_name
        nodes_path = self.input_dir / "papers_clean.jsonl"
        edges_path = self.input_dir / "citation_edges_internal.jsonl"
        unresolved_path = (
            self.input_dir / "audit" / "reference_targets_unresolved.jsonl"
        )
        shutil.copyfile(fixture_dir / "nodes.jsonl", nodes_path)
        shutil.copyfile(fixture_dir / "edges.jsonl", edges_path)
        unresolved_path.parent.mkdir(parents=True, exist_ok=True)
        unresolved_path.write_bytes(
            b'{"paper_id":"C","reference_id":"outside"}\n'
        )

        manifest = {
            "dataset_name": "CG synthetic fixture",
            "dataset_version": "1",
            "data_contract_version": DATA_CONTRACT_VERSION,
            "reference_direction_status": direction_status,
            "reference_direction_convention": EXPECTED_REFERENCE_DIRECTION,
            "processing_status": "SUCCESS",
            "known_warnings": [],
            "output_files": [
                self._file_entry(nodes_path),
                self._file_entry(edges_path),
                {
                    **self._file_entry(unresolved_path),
                    "path": str(Path("audit") / unresolved_path.name),
                },
            ],
        }
        manifest_path = self.input_dir / "manifest.json"
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return manifest_path, nodes_path, edges_path, unresolved_path

    @staticmethod
    def _file_entry(path):
        content = path.read_bytes()
        return {
            "filename": path.name,
            "record_count": len(content.splitlines()),
            "byte_size": len(content),
            "sha256": hashlib.sha256(content).hexdigest(),
        }

    def _run(
        self,
        manifest_path,
        nodes_path,
        edges_path,
        unresolved_path,
        run_id,
    ):
        return pipeline_main(
            [
                "--nodes",
                self._local_uri(nodes_path),
                "--edges",
                self._local_uri(edges_path),
                "--unresolved-references",
                self._local_uri(unresolved_path),
                "--source-manifest",
                self._local_uri(manifest_path),
                "--output-root",
                self._local_uri(self.output_root),
                "--run-id",
                run_id,
            ],
            spark=self.spark,
        )

    def test_valid_fixture_publishes_manifest_reports_and_jsonl(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._prepare_source()
        )
        run_id = new_run_id()

        exit_code = self._run(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
            run_id,
        )

        self.assertEqual(exit_code, EXIT_SUCCESS)
        published = self.output_root / "runs" / f"run_id={run_id}"
        graph_manifest = json.loads(
            (published / "manifest" / "graph_manifest.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(graph_manifest["validation_status"], "SUCCESS")
        self.assertEqual(graph_manifest["counts"]["unresolved_reference_count"], 1)
        self.assertEqual(graph_manifest["dataset"]["name"], "CG synthetic fixture")
        self.assertEqual(graph_manifest["execution"]["exit_code"], 0)
        for name, folder, count in (("nodes", "nodes", 3), ("edges", "edges/internal", 2)):
            output = graph_manifest["outputs"]["files"][name]
            parts = tuple((published / folder).glob("part-*.json"))
            self.assertEqual(output["record_count"], count)
            self.assertEqual(output["file_count"], len(parts))
            self.assertEqual(output["byte_size"], sum(part.stat().st_size for part in parts))
        self.assertEqual(graph_manifest["outputs"]["partitioning"], {
            "target_part_mib": 128, "node_partitions": 1, "edge_partitions": 1,
        })
        self.assertEqual(
            graph_manifest["outputs"]["nodes_path"],
            LocalFileSystem().to_uri(published / "nodes"),
        )
        self.assertEqual(
            graph_manifest["outputs"]["edges_path"],
            LocalFileSystem().to_uri(published / "edges" / "internal"),
        )
        self.assertEqual(
            graph_manifest["inputs"]["nodes_path"],
            self._local_uri(nodes_path),
        )
        self.assertEqual(
            graph_manifest["inputs"]["edges_path"],
            self._local_uri(edges_path),
        )
        self.assertEqual(
            graph_manifest["inputs"]["unresolved_references_path"],
            self._local_uri(unresolved_path),
        )
        input_report = json.loads(
            (published / "reports" / "input_validation.json").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(input_report["readiness_status"], "READY")
        self.assertEqual(
            input_report["unresolved_references_path"],
            self._local_uri(unresolved_path),
        )
        for report in (
            "input_validation.json",
            "graph_validation.json",
            "graph_stats.json",
            "spark_materialization_summary.json",
        ):
            self.assertTrue((published / "reports" / report).is_file())

        nodes = [
            json.loads(line)
            for part in (published / "nodes").glob("part-*.json")
            for line in part.read_text(encoding="utf-8").splitlines()
        ]
        edges = [
            json.loads(line)
            for part in (published / "edges" / "internal").glob("part-*.json")
            for line in part.read_text(encoding="utf-8").splitlines()
        ]
        self.assertEqual(len(nodes), 3)
        self.assertEqual(len(edges), 2)
        self.assertEqual({(row["citing_paper_id"], row["cited_paper_id"]) for row in edges}, {
            ("A", "B"), ("B", "C"),
        })
        self.assertIsNone(next(node for node in nodes if node["paper_id"] == "A")["authors"])
        self.assertEqual(set(nodes[0]), {
            "paper_id",
            "title",
            "authors",
            "venue",
            "year",
            "n_citation_source",
            "abstract",
            "metadata_quality_flags",
            "extra_fields_json",
        })
        self.assertEqual(
            set(edges[0]),
            {"citing_paper_id", "cited_paper_id"},
        )

    def test_two_runs_reproduce_counts_and_keep_an_isolated_node(self):
        manifest_path, nodes_path, edges_path, unresolved_path = self._prepare_source()
        example = json.loads(nodes_path.read_text(encoding="utf-8").splitlines()[0])
        example["paper_id"] = "isolated"
        with nodes_path.open("a", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps(example) + "\n")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["output_files"][0] = self._file_entry(nodes_path)
        manifest_path.write_text(json.dumps(manifest) + "\n", encoding="utf-8")

        results = []
        for _ in range(2):
            run_id = new_run_id()
            self.assertEqual(
                self._run(manifest_path, nodes_path, edges_path, unresolved_path, run_id),
                EXIT_SUCCESS,
            )
            run_path = self.output_root / "runs" / f"run_id={run_id}"
            result = json.loads((run_path / "manifest/graph_manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(result["counts"]["node_count"], 4)
            self.assertEqual(result["counts"]["published_edge_count"], 2)
            self.assertEqual(result["counts"]["unresolved_reference_count"], 1)
            results.append(result)
        self.assertNotEqual(results[0]["run_id"], results[1]["run_id"])
        self.assertEqual(comparable_results(results[0]), comparable_results(results[1]))

    def test_invalid_fixture_retains_diagnostics_without_publishing(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._prepare_source("invalid")
        )
        run_id = new_run_id()

        exit_code = self._run(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
            run_id,
        )

        self.assertEqual(exit_code, EXIT_FAILED)
        self.assertFalse(
            (self.output_root / "runs" / f"run_id={run_id}").exists()
        )
        failed = self.output_root / "failed" / f"run_id={run_id}"
        self.assertTrue((failed / "failure.json").is_file())
        self.assertTrue((failed / "reports" / "graph_validation.json").is_file())
        report = json.loads((failed / "reports" / "graph_validation.json").read_text(encoding="utf-8"))
        self.assertEqual(report["integrity_status"], "FAIL")
        self.assertEqual(report["finding_stage"], "graph_integrity")

    def test_unresolved_direction_is_blocked_and_not_published(self):
        manifest_path, nodes_path, edges_path, unresolved_path = self._prepare_source(
            direction_status="UNRESOLVED",
        )
        run_id = new_run_id()

        exit_code = self._run(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
            run_id,
        )

        self.assertEqual(exit_code, EXIT_BLOCKED)
        self.assertFalse(
            (self.output_root / "runs" / f"run_id={run_id}").exists()
        )
        self.assertTrue(
            (
                self.output_root
                / "failed"
                / f"run_id={run_id}"
                / "reports"
                / "input_validation.json"
            ).is_file()
        )

    def test_existing_destination_is_not_overwritten(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._prepare_source()
        )
        run_id = new_run_id()
        destination = self.output_root / "runs" / f"run_id={run_id}"
        destination.mkdir(parents=True)
        marker = destination / "marker.txt"
        marker.write_text("preserve", encoding="utf-8")

        exit_code = self._run(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
            run_id,
        )

        self.assertEqual(exit_code, EXIT_BLOCKED)
        self.assertEqual(marker.read_text(encoding="utf-8"), "preserve")

    def test_overlapping_output_root_is_blocked_without_writes(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._prepare_source()
        )
        run_id = new_run_id()
        self.output_root = self.input_dir

        exit_code = self._run(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
            run_id,
        )

        self.assertEqual(exit_code, EXIT_BLOCKED)
        self.assertFalse((self.input_dir / "_staging").exists())
        self.assertFalse((self.input_dir / "runs").exists())
        self.assertFalse((self.input_dir / "failed").exists())

    def test_missing_git_revision_blocks_before_spark_startup(self):
        with patch(
                "scripts.graph.pipeline.get_git_revision",
                return_value=None,
        ):
            with patch(
                "scripts.graph.pipeline.SparkSession",
            ) as spark_session:
                exit_code = pipeline_main(
                    [
                        "--output-root",
                        self._local_uri(self.output_root),
                    ],
                )

        self.assertEqual(exit_code, EXIT_BLOCKED)
        spark_session.builder.appName.assert_not_called()
        self.assertFalse(self.output_root.exists())


if __name__ == "__main__":
    unittest.main()
