import unittest

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None

if pyspark is not None:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import StructField, StructType

    from scripts.graph.schemas import EDGE_SCHEMA, NODE_SCHEMA, UNRESOLVED_SCHEMA
    from scripts.graph.validation import validate_graph, validate_unresolved_references
else:
    EDGE_SCHEMA = None
    NODE_SCHEMA = None


@unittest.skipUnless(pyspark is not None, "PySpark is required for graph validation tests")
class GraphValidationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("citation-graph-validation-test")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

        cls.nullable_node_schema = StructType([
            StructField(
                field.name,
                field.dataType,
                nullable=True if field.name == "paper_id" else field.nullable,
                metadata=field.metadata,
            )
            for field in NODE_SCHEMA.fields
        ])
        cls.nullable_edge_schema = StructType([
            StructField(
                field.name,
                field.dataType,
                nullable=True,
                metadata=field.metadata,
            )
            for field in EDGE_SCHEMA.fields
        ])

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def _node_record(paper_id, authors=("Author",)):
        return (
            paper_id,
            "Title",
            list(authors) if authors is not None else None,
            "Venue",
            2024,
            0,
            "Abstract",
            [],
            None,
        )

    def _nodes(self, paper_ids, schema=NODE_SCHEMA):
        return self.spark.createDataFrame(
            [self._node_record(paper_id) for paper_id in paper_ids],
            schema,
        )

    def _edges(self, rows, schema=EDGE_SCHEMA):
        return self.spark.createDataFrame(rows, schema)

    def _validation(self, paper_ids=("A", "B"), edges=()):
        return validate_graph(
            self._nodes(paper_ids),
            self._edges(edges),
        )

    def test_valid_graph_passes(self):
        result = self._validation(
            ("A", "B", "C"),
            (("A", "B"), ("B", "C")),
        )

        self.assertTrue(result["passed"])
        self.assertEqual(result["validation_status"], "SUCCESS")
        self.assertEqual(result["node_count"], 3)
        self.assertEqual(result["candidate_edge_count"], 2)
        self.assertEqual(result["valid_edge_count"], 2)
        self.assertEqual(set(result["checks"]), {
            "duplicate_node_count",
            "null_node_id_count",
            "empty_node_id_count",
            "null_edge_endpoint_count",
            "empty_edge_endpoint_count",
            "duplicate_edge_count",
            "self_loop_count",
            "dangling_source_count",
            "dangling_target_count",
        })
        self.assertTrue(all(count == 0 for count in result["checks"].values()))

    def test_null_authors_and_extra_fields_are_valid_node_values(self):
        nodes = self.spark.createDataFrame(
            [self._node_record("A", authors=None)],
            NODE_SCHEMA,
        )

        result = validate_graph(nodes, self._edges([]))

        self.assertTrue(result["passed"])
        self.assertIsNone(nodes.first()["authors"])
        self.assertIsNone(nodes.first()["extra_fields_json"])

    def test_null_and_whitespace_node_ids(self):
        nodes = self._nodes(
            ("A", "B", "B", None, " \t "),
            self.nullable_node_schema,
        )
        result = validate_graph(nodes, self._edges([]))

        self.assertEqual(result["node_count"], 2)
        self.assertEqual(result["checks"]["duplicate_node_count"], 1)
        self.assertEqual(result["checks"]["null_node_id_count"], 1)
        self.assertEqual(result["checks"]["empty_node_id_count"], 1)
        self.assertEqual(result["validation_status"], "FAILED")

    def test_null_edge_endpoint_count_counts_each_record_once(self):
        result = validate_graph(
            self._nodes(("A", "B")),
            self._edges(
                ((None, " "), (None, None)),
                self.nullable_edge_schema,
            ),
        )

        self.assertEqual(result["candidate_edge_count"], 2)
        self.assertEqual(result["checks"]["null_edge_endpoint_count"], 2)
        self.assertEqual(result["checks"]["empty_edge_endpoint_count"], 0)
        self.assertEqual(result["checks"]["dangling_source_count"], 0)
        self.assertEqual(result["checks"]["dangling_target_count"], 0)

    def test_empty_edge_endpoints(self):
        result = validate_graph(
            self._nodes(("A", "B")),
            self._edges(
                (("", "B"), ("A", " \t "), ("", "")),
                self.nullable_edge_schema,
            ),
        )

        self.assertEqual(result["checks"]["null_edge_endpoint_count"], 0)
        self.assertEqual(result["checks"]["empty_edge_endpoint_count"], 3)
        self.assertEqual(result["valid_edge_count"], 0)

    def test_duplicate_directed_edges_count_excess_records(self):
        result = self._validation(
            edges=(("A", "B"), ("A", "B"), ("A", "B"), ("B", "A")),
        )

        self.assertEqual(result["checks"]["duplicate_edge_count"], 2)
        self.assertEqual(result["valid_edge_count"], 2)

    def test_self_loops_are_rejected(self):
        result = self._validation(edges=(("A", "A"),))

        self.assertEqual(result["checks"]["self_loop_count"], 1)
        self.assertEqual(result["valid_edge_count"], 0)

    def test_dangling_sources_and_targets_are_counted(self):
        result = self._validation(
            edges=(("missing-source", "A"), ("A", "missing-target")),
        )

        self.assertEqual(result["checks"]["dangling_source_count"], 1)
        self.assertEqual(result["checks"]["dangling_target_count"], 1)
        self.assertEqual(result["valid_edge_count"], 0)

    def test_multiple_anomalies_do_not_double_count_endpoint_classes(self):
        result = validate_graph(
            self._nodes(("A", "B")),
            self._edges(
                ((None, " "), ("missing-source", "missing-target")),
                self.nullable_edge_schema,
            ),
        )

        self.assertEqual(result["candidate_edge_count"], 2)
        self.assertEqual(result["checks"]["null_edge_endpoint_count"], 1)
        self.assertEqual(result["checks"]["empty_edge_endpoint_count"], 0)
        self.assertEqual(result["checks"]["dangling_source_count"], 1)
        self.assertEqual(result["checks"]["dangling_target_count"], 1)
        self.assertEqual(result["valid_edge_count"], 0)
        self.assertEqual(result["validation_status"], "FAILED")


    def test_audit_references_require_known_sources_and_missing_targets(self):
        unresolved = self.spark.createDataFrame(
            [("A", "outside"), ("A", "B"), ("missing", "outside")], UNRESOLVED_SCHEMA
        )
        self.assertEqual(validate_unresolved_references(self._nodes(("A", "B")), unresolved), {
            "unresolved_missing_source_count": 1,
            "unresolved_present_target_count": 1,
        })


if __name__ == "__main__":
    unittest.main()
