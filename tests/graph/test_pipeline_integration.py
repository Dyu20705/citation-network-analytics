"""Local Spark integration tests for graph run orchestration."""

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
        self.assertEqual(
            input_report["unresolved_references_path"],
            self._local_uri(unresolved_path),
        )
        for report in (
            "input_validation.json",
            "graph_validation.json",
            "graph_stats.json",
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
