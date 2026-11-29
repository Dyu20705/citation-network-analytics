import hashlib
import json
import tempfile
import unittest
import uuid
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from scripts.graph.run_manager import (
    BLOCKED,
    FAILED,
    SUCCESS,
    EXPECTED_REFERENCE_DIRECTION,
    HadoopFileSystem,
    LocalFileSystem,
    ManifestBlockedError,
    RunConflictError,
    RunManagerError,
    RunManager,
    RUN_ID_PATTERN,
    build_graph_manifest,
    filesystem_for_path,
    get_git_revision,
    new_run_id,
    preflight_source_manifest,
    paths_overlap,
    serialize_graph_manifest,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class RunManagerTest(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.filesystem = LocalFileSystem()
        self.manager = RunManager(
            str(self.root / "graph" / "v1"),
            self.filesystem,
            repository_root=str(REPOSITORY_ROOT),
        )

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_existing_local_path_and_file_uri_use_local_filesystem(self):
        local_path = self.root / "local-input"
        local_path.mkdir()
        local_uri = local_path.as_uri()
        spark = SimpleNamespace()

        self.assertIsInstance(
            filesystem_for_path(str(local_path), spark),
            LocalFileSystem,
        )
        filesystem = filesystem_for_path(local_uri, spark)
        self.assertIsInstance(filesystem, LocalFileSystem)
        self.assertEqual(filesystem.to_uri(local_path), local_uri)
        self.assertTrue(filesystem.parent(local_uri).startswith("file:"))
        self.assertTrue(
            filesystem.join(local_uri, "dataset.jsonl").startswith("file:")
        )

    def test_explicit_hdfs_uri_uses_hadoop_filesystem(self):
        spark_context = SimpleNamespace(
            _jvm=object(),
            _gateway=object(),
            _jsc=SimpleNamespace(hadoopConfiguration=lambda: object()),
        )
        spark = SimpleNamespace(sparkContext=spark_context)

        filesystem = filesystem_for_path(
            "hdfs://localhost:9000/input/nodes.jsonl",
            spark,
        )

        self.assertIsInstance(filesystem, HadoopFileSystem)

    def _create_source_manifest(
        self,
        *,
        data_contract_version="1.0.0",
        direction_status="RESOLVED",
        node_content=None,
        edge_content=None,
        unresolved_filename="reference_targets_unresolved.jsonl",
        create_unresolved=True,
        unresolved_content=b'{"paper_id":"A","reference_id":"outside"}\n',
    ):
        nodes_bytes = node_content or (
            b'{"paper_id":"A","title":null,"authors":null,"venue":null,'
            b'"year":null,"n_citation_source":null,"abstract":null,'
            b'"metadata_quality_flags":[],"extra_fields_json":null}\n'
        )
        edges_bytes = edge_content or (
            b'{"citing_paper_id":"A","cited_paper_id":"B"}\n'
        )
        unresolved_bytes = unresolved_content
        nodes_path = self.root / "papers_clean.jsonl"
        edges_path = self.root / "citation_edges_internal.jsonl"
        unresolved_path = self.root / "audit" / unresolved_filename
        nodes_path.write_bytes(nodes_bytes)
        edges_path.write_bytes(edges_bytes)
        if create_unresolved:
            unresolved_path.parent.mkdir(parents=True, exist_ok=True)
            unresolved_path.write_bytes(unresolved_bytes)
        manifest = {
            "data_contract_version": data_contract_version,
            "reference_direction_status": direction_status,
            "reference_direction_convention": EXPECTED_REFERENCE_DIRECTION,
            "processing_status": "SUCCESS",
            "output_files": [
                {
                    "filename": nodes_path.name,
                    "record_count": 1,
                    "byte_size": len(nodes_bytes),
                    "sha256": hashlib.sha256(nodes_bytes).hexdigest(),
                },
                {
                    "filename": edges_path.name,
                    "record_count": 1,
                    "byte_size": len(edges_bytes),
                    "sha256": hashlib.sha256(edges_bytes).hexdigest(),
                },
                {
                    "filename": unresolved_filename,
                    "path": str(Path("audit") / unresolved_filename),
                    "record_count": 1,
                    "byte_size": len(unresolved_bytes),
                    "sha256": hashlib.sha256(unresolved_bytes).hexdigest(),
                },
            ],
            "known_warnings": [],
        }
        manifest_path = self.root / "manifest.json"
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return manifest_path, nodes_path, edges_path, unresolved_path

    def _preflight(
        self,
        manifest_path,
        nodes_path,
        edges_path,
        unresolved_path=None,
    ):
        return preflight_source_manifest(
            self.filesystem,
            str(manifest_path),
            str(nodes_path),
            str(edges_path),
            {"1.0.0"},
            unresolved_references_path=(
                str(unresolved_path) if unresolved_path is not None else None
            ),
        )

    def _manifest_arguments(self, source, run):
        return {
            "graph_contract_version": "1.0.0",
            "data_contract_version": source.data_contract_version,
            "run_id": run.run_id,
            "created_at": run.created_at,
            "code_revision": run.code_revision,
            "reference_direction_status": source.reference_direction_status,
            "reference_direction_convention": source.reference_direction_convention,
            "source_manifest_path": source.path,
            "source_manifest_sha256": source.sha256,
            "nodes_input_path": source.nodes_path,
            "edges_input_path": source.edges_path,
            "unresolved_references_input_path": (
                source.unresolved_references_path
            ),
            "nodes_output_path": str(self.root / "published" / "nodes"),
            "edges_output_path": str(self.root / "published" / "edges"),
            "execution_environment": {
                "spark_version": "3.5.0",
                "hadoop_version": "3.3.6",
                "python_version": "3.12.0",
                "application_id": "local-test-app",
            },
            "counts": {
                "node_count": 1,
                "candidate_edge_count": 1,
                "valid_edge_count": 1,
                "published_edge_count": 1,
            },
            "validation_status": SUCCESS,
        }

    def _prepare_publishable_run(self, run):
        self.filesystem.make_directories(
            self.filesystem.join(run.staging_path, "nodes")
        )
        self.filesystem.make_directories(
            self.filesystem.join(run.staging_path, "edges", "internal")
        )
        for relative_path in (
            "reports/input_validation.json",
            "reports/graph_validation.json",
            "reports/graph_stats.json",
            "reports/spark_materialization_summary.json",
            "manifest/graph_manifest.json",
        ):
            self.manager.write_bytes(run, relative_path, b"{}\n")

    def test_run_ids_are_unique(self):
        first = self.manager.create_run()
        second = self.manager.create_run()

        self.assertNotEqual(first.run_id, second.run_id)
        first_match = RUN_ID_PATTERN.fullmatch(first.run_id)
        self.assertIsNotNone(first_match)
        self.assertEqual(first_match.group("git_sha"), get_git_revision())
        self.assertEqual(
            uuid.UUID(first_match.group("uuid4")).version,
            4,
        )
        self.assertEqual(
            datetime.strptime(
                first_match.group("timestamp"),
                "%Y%m%dT%H%M%SZ",
            ).strftime("%Y%m%dT%H%M%SZ"),
            first_match.group("timestamp"),
        )
        self.assertTrue(first.created_at.endswith("+00:00"))

    def test_run_id_requires_a_valid_git_sha(self):
        for revision in ("UNAVAILABLE", "not-a-sha", "a" * 41):
            with self.subTest(revision=revision):
                with self.assertRaises(RunManagerError):
                    new_run_id(revision)

        with patch(
            "scripts.graph.run_manager.get_git_revision",
            return_value=None,
        ):
            with self.assertRaises(RunManagerError):
                new_run_id()

    def test_invalid_git_revision_cannot_create_a_publishable_manifest(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest()
        )
        source = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )
        run = self.manager.create_run()

        for revision in (None, "UNAVAILABLE", "not-a-sha"):
            with self.subTest(revision=revision):
                arguments = self._manifest_arguments(source, run)
                arguments["code_revision"] = revision
                with self.assertRaises(ManifestBlockedError):
                    build_graph_manifest(**arguments)
                self.assertFalse(Path(run.published_path).exists())

    def test_allocate_run_requires_repository_git_sha(self):
        with patch(
            "scripts.graph.run_manager.get_git_revision",
            return_value=None,
        ):
            with self.assertRaisesRegex(RunManagerError, "Git commit SHA"):
                self.manager.allocate_run()

        self.assertFalse((self.root / "graph" / "v1" / "runs").exists())

    def test_local_input_output_path_overlap_is_component_aware(self):
        filesystem = self.filesystem
        input_root = self.root / "data" / "processed"
        nested_output = input_root / "graph"
        containing_output = self.root / "data"

        self.assertTrue(
            paths_overlap(str(input_root), str(input_root), filesystem)
        )
        self.assertTrue(
            paths_overlap(str(input_root), str(nested_output), filesystem)
        )
        self.assertTrue(
            paths_overlap(str(containing_output), str(input_root), filesystem)
        )
        self.assertFalse(
            paths_overlap(
                str(input_root),
                str(self.root / "data" / "graph"),
                filesystem,
            )
        )
        self.assertFalse(
            paths_overlap(
                str(input_root),
                str(self.root / "data" / "processed-old" / "graph"),
                filesystem,
            )
        )

    def test_hdfs_input_output_path_overlap_is_component_aware(self):
        class UriFilesystem:
            @staticmethod
            def normalize(path):
                return path

        filesystem = UriFilesystem()
        input_root = "hdfs://namenode:8020/project/data/processed"

        self.assertTrue(
            paths_overlap(
                input_root,
                "hdfs://namenode:8020/project/data/processed/graph",
                filesystem,
            )
        )
        self.assertTrue(
            paths_overlap(
                input_root,
                "hdfs://namenode:8020/project/data/processed/../processed/graph",
                filesystem,
            )
        )
        self.assertTrue(
            paths_overlap(
                "hdfs://namenode:8020/project/data",
                input_root,
                filesystem,
            )
        )
        self.assertFalse(
            paths_overlap(
                input_root,
                "hdfs://namenode:8020/project/data/graph",
                filesystem,
            )
        )
        self.assertFalse(
            paths_overlap(
                input_root,
                "hdfs://namenode:8020/project/data/processed-old/graph",
                filesystem,
            )
        )
        self.assertFalse(
            paths_overlap(
                input_root,
                "hdfs://other-namenode:8020/project/data/processed/graph",
                filesystem,
            )
        )

    def test_existing_run_is_not_overwritten(self):
        run = self.manager.create_run(new_run_id())
        self.manager.write_bytes(run, "marker.txt", b"first")
        self._prepare_publishable_run(run)
        self.manager.publish(
            run,
            {"passed": True, "validation_status": SUCCESS},
            SUCCESS,
        )

        with self.assertRaises(RunConflictError):
            self.manager.create_run(run.run_id)

        marker = Path(run.published_path) / "marker.txt"
        self.assertEqual(marker.read_bytes(), b"first")

    def test_file_uri_run_paths_keep_literal_run_id_separator_and_publish(self):
        manager = RunManager(
            (self.root / "uri-graph").as_uri(),
            self.filesystem,
            repository_root=str(REPOSITORY_ROOT),
        )
        run = manager.create_run(new_run_id())

        self.assertIn(f"run_id={run.run_id}", run.staging_path)
        self.assertNotIn("%3D", run.staging_path)
        self.filesystem.make_directories(
            self.filesystem.join(run.staging_path, "nodes")
        )
        self.filesystem.make_directories(
            self.filesystem.join(run.staging_path, "edges", "internal")
        )
        for relative_path in (
            "reports/input_validation.json",
            "reports/graph_validation.json",
            "reports/graph_stats.json",
            "reports/spark_materialization_summary.json",
            "manifest/graph_manifest.json",
        ):
            manager.write_bytes(run, relative_path, b"{}\n")

        published_path = manager.publish(
            run,
            {"passed": True, "validation_status": SUCCESS},
            SUCCESS,
        )

        self.assertTrue(
            self.filesystem.exists(
                self.filesystem.join(published_path, "nodes")
            )
        )
        self.assertTrue(
            self.filesystem.exists(
                self.filesystem.join(
                    published_path,
                    "edges",
                    "internal",
                )
            )
        )

    def test_incomplete_publish_logs_paths_and_local_parent_contents(self):
        run = self.manager.create_run(new_run_id())

        with self.assertLogs("scripts.graph.run_manager", level="ERROR") as logs:
            with self.assertRaisesRegex(
                RuntimeError,
                "Cannot publish an incomplete graph run",
            ):
                self.manager.publish(
                    run,
                    {"passed": True, "validation_status": SUCCESS},
                    SUCCESS,
                )

        diagnostic = "\n".join(logs.output)
        self.assertIn("resolved_staging_paths", diagnostic)
        self.assertIn("filesystem_uri", diagnostic)
        self.assertIn("working_directory", diagnostic)
        self.assertIn("parent_contents", diagnostic)

    def test_publish_requires_a_publishable_validation_status(self):
        run = self.manager.create_run(new_run_id())

        with self.assertRaisesRegex(
            RuntimeError,
            "requires passing structural validation",
        ):
            self.manager.publish(
                run,
                {"passed": False, "validation_status": FAILED},
                SUCCESS,
            )

        self.assertTrue(Path(run.staging_path).is_dir())
        self.assertFalse(Path(run.published_path).exists())
        self._prepare_publishable_run(run)
        with self.assertRaisesRegex(
            RuntimeError,
            "requires passing structural validation",
        ):
            self.manager.publish(
                run,
                {"passed": True, "validation_status": SUCCESS},
                BLOCKED,
            )

    def test_failed_run_keeps_diagnostics_out_of_runs(self):
        run = self.manager.create_run(new_run_id())
        self.manager.write_json(
            run,
            "reports/graph_validation.json",
            {"status": FAILED},
        )

        failed_path = self.manager.fail(
            run,
            FAILED,
            "Structural validation failed.",
            {"self_loop_count": 1},
        )

        failure = json.loads(
            (Path(failed_path) / "failure.json").read_text(encoding="utf-8")
        )
        self.assertEqual(failure["status"], FAILED)
        self.assertEqual(failure["diagnostics"]["self_loop_count"], 1)
        self.assertTrue(
            (Path(failed_path) / "reports" / "graph_validation.json").exists()
        )
        self.assertFalse(Path(run.published_path).exists())

    def test_contract_jsonl_with_nullable_authors_and_extra_fields_is_accepted(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest()
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, SUCCESS)

    def test_unresolved_schema_is_checked_even_if_checksum_matches(self):
        inputs = self._create_source_manifest(unresolved_content=b'{"paper_id":"A"}\n')
        result = self._preflight(*inputs)
        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(any("reference_id" in reason for reason in result.reasons))

    def test_missing_extra_fields_json_key_is_blocked(self):
        node = (
            b'{"paper_id":"A","title":null,"authors":null,"venue":null,'
            b'"year":null,"n_citation_source":null,"abstract":null,'
            b'"metadata_quality_flags":[]}\n'
        )
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest(node_content=node)
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(
            any("extra_fields_json" in reason for reason in result.reasons)
        )

    def test_missing_edge_endpoint_key_is_blocked(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest(
                edge_content=b'{"citing_paper_id":"A"}\n'
            )
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(
            any("cited_paper_id" in reason for reason in result.reasons)
        )

    def test_utf8_lf_jsonl_is_accepted(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest()
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, SUCCESS)

    def test_utf8_bom_is_blocked(self):
        node = (
            b"\xef\xbb\xbf"
            b'{"paper_id":"A","title":null,"authors":null,"venue":null,'
            b'"year":null,"n_citation_source":null,"abstract":null,'
            b'"metadata_quality_flags":[],"extra_fields_json":null}\n'
        )
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest(node_content=node)
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(any("BOM" in reason for reason in result.reasons))

    def test_crlf_jsonl_is_blocked(self):
        node = (
            b'{"paper_id":"A","title":null,"authors":null,"venue":null,'
            b'"year":null,"n_citation_source":null,"abstract":null,'
            b'"metadata_quality_flags":[],"extra_fields_json":null}\r\n'
        )
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest(node_content=node)
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(any("CR bytes" in reason for reason in result.reasons))

    def test_invalid_json_and_invalid_utf8_are_blocked(self):
        for node in (b'{"paper_id":\n', b"\xff\n"):
            with self.subTest(node=node):
                manifest_path, nodes_path, edges_path, unresolved_path = (
                    self._create_source_manifest(node_content=node)
                )

                result = self._preflight(
                    manifest_path,
                    nodes_path,
                    edges_path,
                    unresolved_path,
                )

                self.assertEqual(result.status, BLOCKED)
                self.assertTrue(
                    any(
                        "invalid JSON" in reason or "valid UTF-8" in reason
                        for reason in result.reasons
                    )
                )

    def test_missing_canonical_unresolved_dataset_is_blocked(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest(
                unresolved_filename="citation_edges_external.jsonl",
            )
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
        )

        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(
            any(
                "reference_targets_unresolved.jsonl" in reason
                for reason in result.reasons
            )
        )

    def test_legacy_unresolved_names_are_not_accepted_as_aliases(self):
        for legacy_name in (
            "citation_edges_external.jsonl",
            "reference_pairs_external_unresolved.jsonl",
        ):
            with self.subTest(legacy_name=legacy_name):
                manifest_path, nodes_path, edges_path, _ = (
                    self._create_source_manifest(
                        unresolved_filename=legacy_name,
                    )
                )

                result = self._preflight(
                    manifest_path,
                    nodes_path,
                    edges_path,
                )

                self.assertEqual(result.status, BLOCKED)
                self.assertTrue(
                    any(
                        "reference_targets_unresolved.jsonl" in reason
                        for reason in result.reasons
                    )
                )

    def test_manifest_declared_unresolved_path_must_exist(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest(create_unresolved=False)
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(
            any("does not exist" in reason for reason in result.reasons)
        )

    def test_source_manifest_and_dataset_checksums_are_verified(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest()
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, SUCCESS)
        self.assertEqual(
            result.sha256,
            hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
        )
        self.assertEqual(result.expected_node_count, 1)
        self.assertEqual(result.expected_edge_count, 1)
        self.assertEqual(result.expected_unresolved_reference_count, 1)
        self.assertEqual(
            result.unresolved_references_path,
            str(self.root / "audit" / "reference_targets_unresolved.jsonl"),
        )

        edges_path.write_bytes(b"tampered\n")
        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )
        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(any("SHA-256" in reason for reason in result.reasons))

    def test_file_uri_manifest_resolves_dataset_paths_as_file_uris(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest()
        )

        result = preflight_source_manifest(
            self.filesystem,
            manifest_path.as_uri(),
            nodes_path.as_uri(),
            edges_path.as_uri(),
            {"1.0.0"},
            unresolved_references_path=unresolved_path.as_uri(),
        )

        self.assertEqual(result.status, SUCCESS)
        self.assertTrue(result.nodes_path.startswith("file:"))
        self.assertTrue(result.edges_path.startswith("file:"))
        self.assertTrue(result.unresolved_references_path.startswith("file:"))

    def test_missing_source_manifest_is_blocked(self):
        result = self._preflight(
            self.root / "missing.json",
            self.root / "papers_clean.jsonl",
            self.root / "citation_edges_internal.jsonl",
        )

        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(result.reasons)

    def test_missing_or_unsupported_data_contract_is_blocked(self):
        for version in (None, "9.9.9"):
            with self.subTest(version=version):
                manifest_path, nodes_path, edges_path, unresolved_path = (
                    self._create_source_manifest(
                        data_contract_version=version,
                    )
                )
                result = self._preflight(
                    manifest_path,
                    nodes_path,
                    edges_path,
                    unresolved_path,
                )
                self.assertEqual(result.status, BLOCKED)
                self.assertTrue(
                    any("data_contract_version" in reason for reason in result.reasons)
                )

    def test_unresolved_direction_is_blocked(self):
        manifest_path, nodes_path, edges_path, unresolved_path = self._create_source_manifest(
            direction_status="UNRESOLVED",
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, BLOCKED)
        self.assertTrue(
            any("must be RESOLVED" in reason for reason in result.reasons)
        )

    def test_upstream_warnings_are_preserved_as_nonblocking(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest()
        )
        source_manifest = json.loads(
            manifest_path.read_text(encoding="utf-8")
        )
        source_manifest["known_warnings"] = ["source warning"]
        manifest_path.write_text(
            json.dumps(source_manifest) + "\n",
            encoding="utf-8",
        )

        result = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )

        self.assertEqual(result.status, "PASS_WITH_WARNINGS")
        self.assertEqual(result.warnings, ["source warning"])

    def test_manifest_serialization_is_utf8_json_with_final_newline(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest()
        )
        source = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )
        run = self.manager.create_run(new_run_id())
        manifest = build_graph_manifest(
            **self._manifest_arguments(source, run),
        )

        serialized = serialize_graph_manifest(manifest)

        self.assertTrue(serialized.endswith(b"\n"))
        decoded = serialized.decode("utf-8")
        self.assertEqual(json.loads(decoded), manifest)
        self.assertEqual(manifest["inputs"]["nodes_path"], source.nodes_path)
        self.assertEqual(
            manifest["inputs"]["unresolved_references_path"],
            source.unresolved_references_path,
        )
        self.assertEqual(manifest["source_manifest"]["sha256"], source.sha256)

    def test_missing_runtime_metadata_prevents_manifest_creation(self):
        manifest_path, nodes_path, edges_path, unresolved_path = (
            self._create_source_manifest()
        )
        source = self._preflight(
            manifest_path,
            nodes_path,
            edges_path,
            unresolved_path,
        )
        run = self.manager.create_run(new_run_id())
        arguments = self._manifest_arguments(source, run)
        arguments["execution_environment"]["hadoop_version"] = None

        with self.assertRaises(ManifestBlockedError) as raised:
            build_graph_manifest(**arguments)

        self.assertTrue(
            any("hadoop_version" in reason for reason in raised.exception.reasons)
        )


if __name__ == "__main__":
    unittest.main()
