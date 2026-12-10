"""Spark unit and integration tests for Graph Analytics (Issue #31)."""

import json
import math
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

if pyspark is not None:
    from pyspark.sql import SparkSession
    from scripts.analytics.community import compute_label_propagation
    from scripts.analytics.comparison import compare_influence_metrics
    from scripts.analytics.degree import (
        compute_degree_distribution,
        compute_degree_metrics,
    )
    from scripts.analytics.pagerank import compute_pagerank
    from scripts.analytics.pipeline import run_analytics
    from scripts.graph.schemas import EDGE_SCHEMA, NODE_SCHEMA


@unittest.skipUnless(pyspark is not None, "PySpark is required for analytics tests")
class GraphAnalyticsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("citation-graph-analytics-test")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.hadoop.fs.defaultFS", "file:///")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        if pyspark is not None:
            cls.spark.stop()

    def _sample_graph(self):
        # Nodes:
        #   A: outgoing-only (A -> B, A -> C)
        #   B: incoming & outgoing (B -> C)
        #   C: incoming-only (cited by A, B, D)
        #   D: incoming & outgoing (D -> C, wait: let's make A->B, A->C, B->C, C->D? No, keep C incoming-only: A->B, A->C, B->C, D->B)
        #   I: isolated (no edges)
        nodes_data = [
            ("A", "Paper A", ["Auth1"], "V1", 2020, 100, None, [], None),
            ("B", "Paper B", ["Auth2"], "V1", 2019, 5, None, [], None),
            ("C", "Paper C", ["Auth3"], "V2", 2018, 2, None, [], None),
            ("D", "Paper D", ["Auth4"], "V2", 2021, None, None, [], None),
            ("I", "Isolated I", ["Auth5"], "V3", 2022, 50, None, [], None),
        ]
        edges_data = [
            ("A", "B"),
            ("A", "C"),
            ("B", "C"),
            ("D", "B"),
        ]
        nodes_df = self.spark.createDataFrame(nodes_data, schema=NODE_SCHEMA)
        edges_df = self.spark.createDataFrame(edges_data, schema=EDGE_SCHEMA)
        return nodes_df, edges_df

    def test_degree_metrics_and_invariants_preserve_isolated_node(self):
        nodes_df, edges_df = self._sample_graph()
        deg_df = compute_degree_metrics(nodes_df, edges_df)
        rows = {r["paper_id"]: r.asDict() for r in deg_df.collect()}

        self.assertEqual(set(rows.keys()), {"A", "B", "C", "D", "I"})
        self.assertEqual((rows["A"]["in_degree"], rows["A"]["out_degree"], rows["A"]["is_isolated"]), (0, 2, False))
        self.assertEqual((rows["B"]["in_degree"], rows["B"]["out_degree"], rows["B"]["is_isolated"]), (2, 1, False))
        self.assertEqual((rows["C"]["in_degree"], rows["C"]["out_degree"], rows["C"]["is_isolated"]), (2, 0, False))
        self.assertEqual((rows["D"]["in_degree"], rows["D"]["out_degree"], rows["D"]["is_isolated"]), (0, 1, False))
        self.assertEqual((rows["I"]["in_degree"], rows["I"]["out_degree"], rows["I"]["is_isolated"]), (0, 0, True))
        self.assertEqual(rows["I"]["total_degree"], 0)

        dist = compute_degree_distribution(deg_df, expected_node_count=5, expected_edge_count=4)
        self.assertEqual(dist["counts"]["isolated_count"], 1)
        self.assertTrue(all(dist["invariants"].values()))

    def test_pagerank_matches_independent_reference_and_is_reproducible(self):
        nodes_df, edges_df = self._sample_graph()
        damping = 0.85
        max_iter = 40
        tol = 1e-10
        pr1, meta1 = compute_pagerank(nodes_df, edges_df, damping=damping, max_iter=max_iter, tol=tol)
        pr2, _ = compute_pagerank(nodes_df, edges_df, damping=damping, max_iter=max_iter, tol=tol)

        r1 = {r["paper_id"]: r["pagerank"] for r in pr1.collect()}
        r2 = {r["paper_id"]: r["pagerank"] for r in pr2.collect()}

        # Independent pure-Python PageRank reference with uniform dangling redistribution
        nodes = ["A", "B", "C", "D", "I"]
        adj = {"A": ["B", "C"], "B": ["C"], "C": [], "D": ["B"], "I": []}
        n = len(nodes)
        ref = {u: 1.0 / n for u in nodes}
        for _ in range(max_iter):
            dangling = sum(ref[u] for u in nodes if not adj[u])
            base = (1.0 - damping) / n + damping * (dangling / n)
            nxt = {u: base for u in nodes}
            for u in nodes:
                if adj[u]:
                    share = damping * ref[u] / len(adj[u])
                    for v in adj[u]:
                        nxt[v] += share
            l1 = sum(abs(nxt[u] - ref[u]) for u in nodes)
            ref = nxt
            if l1 < tol:
                break

        self.assertTrue(meta1["converged"])
        self.assertEqual(meta1["convergence_status"], "CONVERGED")
        self.assertEqual(set(r1.keys()), set(nodes))
        for pid, val in r1.items():
            self.assertTrue(math.isfinite(val))
            self.assertGreaterEqual(val, 0.0)
            self.assertAlmostEqual(val, r2[pid], places=12)
            self.assertAlmostEqual(val, ref[pid], places=9)

        self.assertAlmostEqual(meta1["rank_sum"], 1.0, places=6)
        self.assertGreater(r1["C"], r1["B"])
        self.assertGreater(r1["B"], r1["A"])
        self.assertAlmostEqual(r1["A"], r1["D"], places=12)
        self.assertAlmostEqual(r1["A"], r1["I"], places=12)

    def test_end_to_end_pipeline_staging_publish_and_p1_lpa(self):
        nodes_df, edges_df = self._sample_graph()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            handoff = root / "handoff"
            (handoff / "nodes").mkdir(parents=True)
            (handoff / "edges" / "internal").mkdir(parents=True)
            (handoff / "manifest").mkdir(parents=True)
            (handoff / "reports").mkdir(parents=True)

            nodes_df.write.mode("overwrite").json((handoff / "nodes").as_uri())
            edges_df.write.mode("overwrite").json((handoff / "edges" / "internal").as_uri())

            (handoff / "manifest" / "graph_manifest.json").write_text(
                json.dumps({
                    "run_id": "test-run-001",
                    "outputs": {"nodes_path": "nodes", "edges_path": "edges/internal"},
                }),
                encoding="utf-8",
            )
            (handoff / "reports" / "graph_validation.json").write_text(
                json.dumps({"validation_status": "PASS"}), encoding="utf-8"
            )

            out_root = root / "gold" / "graph_metrics"
            rep_dir = root / "reports" / "analytics"
            args = SimpleNamespace(
                manifest=str(handoff / "manifest" / "graph_manifest.json"),
                nodes=None,
                edges=None,
                allow_synthetic=False,
                output_root=str(out_root),
                reports_dir=str(rep_dir),
                output_format="json",
                damping=0.85,
                max_iter=30,
                tol=1e-8,
                strict_convergence=False,
                top_k=5,
                run_id="test-analytics-run-1",
                run_p1_lpa=True,
                lpa_max_iter=3,
                driver_memory="1g",
                shuffle_partitions=4,
            )
            res = run_analytics(args, spark=self.spark)
            self.assertEqual(res["status"], "SUCCESS")
            self.assertEqual(res["node_count"], 5)
            self.assertEqual(res["edge_count"], 4)
            self.assertEqual(res["p1_lpa"]["status"], "SUCCESS")

            # Verify immutable run-versioned paper_metrics and latest.json pointer
            run1_metrics = out_root / "runs" / "test-analytics-run-1" / "paper_metrics"
            self.assertTrue(run1_metrics.exists())
            self.assertTrue((out_root / "runs" / "test-analytics-run-1" / "communities").exists())
            latest = json.loads((out_root / "latest.json").read_text(encoding="utf-8"))
            self.assertEqual(latest["run_id"], "test-analytics-run-1")
            self.assertEqual(latest["pagerank_convergence_status"], "CONVERGED")

            pm_df = self.spark.read.json(run1_metrics.as_uri())
            pm = {r["paper_id"]: r.asDict() for r in pm_df.collect()}
            self.assertEqual(pm["A"]["n_citation_source"], 100)
            self.assertEqual(pm["A"]["in_degree"], 0)
            self.assertIsNone(pm["D"]["n_citation_source"])

            # Verify reports exist and ranking_comparison includes candidate divergence
            self.assertTrue((rep_dir / "degree_distribution.json").exists())
            cmp_text = (rep_dir / "ranking_comparison.md").read_text(encoding="utf-8")
            self.assertIn("Candidate Papers Boosted by PageRank", cmp_text)
            self.assertTrue((rep_dir / "influence_analysis.md").exists())
            self.assertTrue((rep_dir / "analytics_execution_report.md").exists())

            # Second run with non-converged PageRank must NOT overwrite run 1 and reports SUCCESS_WITH_WARNINGS
            args2 = SimpleNamespace(**{**vars(args), "run_id": "test-analytics-run-2", "max_iter": 1, "tol": 1e-12, "run_p1_lpa": False})
            res2 = run_analytics(args2, spark=self.spark)
            self.assertEqual(res2["status"], "SUCCESS_WITH_WARNINGS")
            self.assertEqual(res2["pagerank"]["convergence_status"], "NOT_CONVERGED")
            self.assertTrue(run1_metrics.exists())
            self.assertTrue((out_root / "runs" / "test-analytics-run-2" / "paper_metrics").exists())
            latest_after_second_run = json.loads((out_root / "latest.json").read_text(encoding="utf-8"))
            self.assertEqual(latest_after_second_run["run_id"], "test-analytics-run-2")

    def test_synthetic_outputs_are_routed_away_from_production_paths(self) -> None:
        from scripts.analytics.pipeline import _resolve_output_locations

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            production_root = root / "gold" / "graph_metrics"
            synthetic_root = root / ".tmp_spark" / "analytics"
            args = SimpleNamespace(
                output_root=str(production_root),
                synthetic_output_root=str(synthetic_root),
                reports_dir=str(root / "reports" / "analytics"),
            )
            output_root, reports_dir = _resolve_output_locations(
                args, {"is_synthetic": True}, "synthetic-test-run"
            )

            self.assertEqual(Path(output_root), synthetic_root.resolve())
            self.assertNotEqual(Path(output_root), production_root.resolve())
            self.assertEqual(
                reports_dir,
                synthetic_root.resolve() / "reports" / "synthetic-test-run",
            )

    def test_atomic_pointer_replacement_replaces_existing_file(self) -> None:
        from scripts.graph.run_manager import LocalFileSystem

        with tempfile.TemporaryDirectory() as tmp:
            fs = LocalFileSystem()
            root = Path(tmp)
            target = root / "latest.json"
            staging = root / "_staging" / "latest-next.json"
            fs.make_directories(str(staging.parent))
            target.write_text('{"run_id":"old"}', encoding="utf-8")
            staging.write_text('{"run_id":"new"}', encoding="utf-8")

            self.assertTrue(fs.replace_atomic(str(staging), str(target)))
            self.assertEqual(json.loads(target.read_text(encoding="utf-8")), {"run_id": "new"})
            self.assertFalse(staging.exists())

    def test_fail_closed_manifest_validation_and_synthetic_guard(self) -> None:
        from scripts.analytics.pipeline import resolve_inputs

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = root / "graph_manifest.json"
            manifest.write_text(json.dumps({"run_id": "missing-val", "outputs": {}}), encoding="utf-8")

            with self.assertRaises(RuntimeError):
                resolve_inputs(SimpleNamespace(manifest=str(manifest), nodes=None, edges=None, allow_synthetic=False))

            with self.assertRaises(ValueError):
                resolve_inputs(SimpleNamespace(manifest=None, nodes="/tmp/n", edges="/tmp/e", allow_synthetic=False))

    def test_hdfs_uri_inputs_and_spark_uri_preserved(self) -> None:
        from scripts.analytics.pipeline import _to_spark_uri, resolve_inputs

        args = SimpleNamespace(
            manifest=None,
            nodes="hdfs://namenode:9000/project/citation-network/v10/graph/v1/nodes",
            edges="hdfs://namenode:9000/project/citation-network/v10/graph/v1/edges/internal",
            allow_synthetic=True,
        )
        resolved = resolve_inputs(args, spark=self.spark)
        self.assertEqual(
            resolved["nodes_path"],
            "hdfs://namenode:9000/project/citation-network/v10/graph/v1/nodes",
        )
        self.assertEqual(
            _to_spark_uri(resolved["edges_path"], self.spark),
            "hdfs://namenode:9000/project/citation-network/v10/graph/v1/edges/internal",
        )

    def test_pagerank_empty_edges_and_empty_nodes_edge_cases(self) -> None:
        from scripts.analytics.pipeline import parse_args

        self.assertEqual(parse_args([]).max_iter, 100)

        # Graph with nodes but zero edges: all nodes dangling, converges in 1 iter to 1/N
        nodes_only = self.spark.createDataFrame(
            [
                ("X", "Paper X", None, None, 2020, 0, None, [], None),
                ("Y", "Paper Y", None, None, 2021, 0, None, [], None),
            ],
            schema=NODE_SCHEMA,
        )
        no_edges = self.spark.createDataFrame([], schema=EDGE_SCHEMA)
        pr_df, meta = compute_pagerank(nodes_only, no_edges, damping=0.85, max_iter=20, tol=1e-9)
        self.assertTrue(meta["converged"])
        self.assertEqual(meta["iterations_run"], 1)
        self.assertEqual(meta["dangling_node_count"], 2)
        self.assertAlmostEqual(meta["rank_sum"], 1.0, places=9)
        ranks = {r["paper_id"]: r["pagerank"] for r in pr_df.collect()}
        self.assertAlmostEqual(ranks["X"], 0.5, places=9)
        self.assertAlmostEqual(ranks["Y"], 0.5, places=9)

        # Empty graph: 0 nodes, 0 edges
        no_nodes = self.spark.createDataFrame([], schema=NODE_SCHEMA)
        empty_pr, empty_meta = compute_pagerank(no_nodes, no_edges)
        self.assertTrue(empty_meta["converged"])
        self.assertEqual(empty_meta["node_count"], 0)
        self.assertEqual(empty_meta["rank_min"], 0.0)
        self.assertEqual(empty_meta["rank_max"], 0.0)
        self.assertEqual(empty_pr.count(), 0)

