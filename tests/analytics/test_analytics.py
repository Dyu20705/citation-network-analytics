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

    def test_pagerank_finite_non_negative_and_reproducible(self):
        nodes_df, edges_df = self._sample_graph()
        pr1, meta1 = compute_pagerank(nodes_df, edges_df, damping=0.85, max_iter=20, tol=1e-9)
        pr2, meta2 = compute_pagerank(nodes_df, edges_df, damping=0.85, max_iter=20, tol=1e-9)

        r1 = {r["paper_id"]: r["pagerank"] for r in pr1.collect()}
        r2 = {r["paper_id"]: r["pagerank"] for r in pr2.collect()}

        self.assertEqual(set(r1.keys()), {"A", "B", "C", "D", "I"})
        for pid, val in r1.items():
            self.assertTrue(math.isfinite(val))
            self.assertGreaterEqual(val, 0.0)
            self.assertAlmostEqual(val, r2[pid], places=12)

        self.assertAlmostEqual(meta1["rank_sum"], 1.0, places=6)
        # C receives citations from A and B (where B itself is cited by A and D), so C > B > A == D == I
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
                output_root=str(out_root),
                reports_dir=str(rep_dir),
                output_format="json",
                damping=0.85,
                max_iter=15,
                tol=1e-8,
                top_k=5,
                run_id="test-analytics-run",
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

            # Verify paper_metrics readable and n_citation_source distinct from in_degree
            pm_df = self.spark.read.json((out_root / "paper_metrics").as_uri())
            pm = {r["paper_id"]: r.asDict() for r in pm_df.collect()}
            self.assertEqual(pm["A"]["n_citation_source"], 100)
            self.assertEqual(pm["A"]["in_degree"], 0)
            self.assertIsNone(pm["D"]["n_citation_source"])

            # Verify reports exist
            self.assertTrue((rep_dir / "degree_distribution.json").exists())
            self.assertTrue((rep_dir / "ranking_comparison.md").exists())
            self.assertTrue((rep_dir / "influence_analysis.md").exists())
            self.assertTrue((rep_dir / "analytics_execution_report.md").exists())
            self.assertTrue((out_root / "communities").exists())

    def test_hdfs_uri_inputs_and_spark_uri_preserved(self) -> None:
        from scripts.analytics.pipeline import _to_spark_uri, resolve_inputs

        args = SimpleNamespace(
            manifest=None,
            nodes="hdfs://namenode:9000/project/citation-network/v10/graph/v1/nodes",
            edges="hdfs://namenode:9000/project/citation-network/v10/graph/v1/edges/internal",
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
