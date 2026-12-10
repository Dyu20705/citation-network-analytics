import unittest

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

if pyspark is not None:
    from scripts.graph.schemas import GRAPH_CONTRACT_VERSION
    from scripts.graph.stats import (
        build_graph_stats,
        calculate_density,
    )


@unittest.skipUnless(pyspark is not None, "PySpark is required for graph stats tests")
class GraphStatsTest(unittest.TestCase):
    def test_density_for_valid_directed_graph(self):
        # 3 nút, 2 cạnh có hướng: mật độ = 2 / (3 * 2) = 1/3.
        self.assertAlmostEqual(
            calculate_density(3, 2),
            1 / 3,
        )

    def test_density_for_zero_or_one_node(self):
        self.assertIsNone(calculate_density(0, 0))
        self.assertIsNone(calculate_density(1, 0))

    def test_build_stats_for_successful_graph(self):
        checks = {
            "duplicate_node_count": 0,
            "null_node_id_count": 0,
            "empty_node_id_count": 0,
            "null_edge_endpoint_count": 0,
            "empty_edge_endpoint_count": 0,
            "duplicate_edge_count": 0,
            "self_loop_count": 0,
            "dangling_source_count": 0,
            "dangling_target_count": 0,
        }
        validation = {
            "passed": True,
            "validation_status": "SUCCESS",
            "node_count": 3,
            "candidate_edge_count": 2,
            "valid_edge_count": 2,
            "published_edge_count": 2,
            "unresolved_reference_count": 1,
            "checks": checks,
        }

        stats = build_graph_stats(validation)

        self.assertEqual(stats["report_type"], "graph_stats")
        self.assertEqual(stats["contract_version"], GRAPH_CONTRACT_VERSION)
        self.assertEqual(stats["validation_status"], "SUCCESS")
        self.assertEqual(stats["node_count"], 3)
        self.assertEqual(stats["candidate_edge_count"], 2)
        self.assertEqual(stats["valid_edge_count"], 2)
        self.assertEqual(stats["published_edge_count"], 2)
        self.assertEqual(stats["unresolved_reference_count"], 1)
        self.assertEqual(stats["validation_counts"], checks)
        self.assertAlmostEqual(stats["density"], 1 / 3)

    def test_density_is_null_when_validation_fails(self):
        validation = {
            "passed": False,
            "validation_status": "FAILED",
            "node_count": 2,
            "candidate_edge_count": 4,
            "valid_edge_count": 0,
            "checks": {"duplicate_edge_count": 1},
        }

        stats = build_graph_stats(validation)

        self.assertEqual(stats["validation_status"], "FAILED")
        self.assertEqual(stats["candidate_edge_count"], 4)
        self.assertEqual(stats["valid_edge_count"], 0)
        self.assertIsNone(stats["density"])
        self.assertNotIn("published_edge_count", stats)


if __name__ == "__main__":
    unittest.main()
