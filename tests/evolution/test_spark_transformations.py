"""Kiểm thử trên fixture Spark cho các phép biến đổi evolution (không dùng dữ liệu production hay HDFS)."""

import pytest
from pyspark.sql import SparkSession, types as T

from scripts.evolution.trends import classify_term_trends, prepare_text
from scripts.evolution.yearly import (
    compute_cohort_paper_ranks,
    compute_yearly_metrics,
    join_metadata,
)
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


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("citation-evolution-transformations-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def node(paper_id, year=2020, title="Title", abstract=None, flags=None):
    return (
        paper_id,
        title,
        ["Author"],
        "Venue",
        year,
        None,
        abstract,
        [] if flags is None else flags,
        None,
    )


def test_metadata_join_preserves_missing_metrics_and_community_labels(spark):
    nodes = spark.createDataFrame([node("A"), node("B")], NODE_SCHEMA)
    metrics = spark.createDataFrame([("A", 0, 0, 0.0)], METRIC_SCHEMA)
    communities = spark.createDataFrame([("A", "cluster-1")], COMMUNITY_SCHEMA)

    rows = {
        row.paper_id: row
        for row in join_metadata(nodes, metrics, communities).collect()
    }
    assert rows["A"].community_id == "cluster-1"
    assert rows["A"]._metric_present is True
    assert rows["B"].community_id is None
    assert rows["B"]._metric_present is None


def test_metadata_join_rejects_community_ids_outside_canonical_nodes(spark):
    nodes = spark.createDataFrame([node("A")], NODE_SCHEMA)
    metrics = spark.createDataFrame([("A", 0, 0, 0.0)], METRIC_SCHEMA)
    communities = spark.createDataFrame([("ghost", "cluster-1")], COMMUNITY_SCHEMA)

    with pytest.raises(ValueError, match="absent from canonical nodes"):
        join_metadata(nodes, metrics, communities)


def test_cohort_percentile_ranks_handle_ties_singletons_and_nulls(spark):
    schema = T.StructType([
        T.StructField("paper_id", T.StringType(), False),
        T.StructField("year", T.IntegerType(), False),
        T.StructField("in_degree", T.LongType(), True),
        T.StructField("pagerank", T.DoubleType(), True),
        T.StructField("n_citation_source", T.LongType(), True),
    ])
    papers = spark.createDataFrame([
        ("A", 2020, 1, 0.1, 5),
        ("B", 2020, 1, 0.2, 3),
        ("C", 2020, 3, 0.3, 7),
        ("D", 2021, 8, 0.4, 10),
        ("E", 2022, None, 0.5, None),
    ], schema)

    rows = {
        row.paper_id: row
        for row in compute_cohort_paper_ranks(papers).collect()
    }
    assert rows["A"].year_in_degree_pct == pytest.approx(0.0)
    assert rows["B"].year_in_degree_pct == pytest.approx(0.0)
    assert rows["C"].year_in_degree_pct == pytest.approx(1.0)
    assert rows["D"].year_in_degree_pct == pytest.approx(1.0)
    assert rows["E"].year_in_degree_pct is None


def test_yearly_metrics_keep_nulls_out_of_metric_denominators(spark):
    schema = T.StructType([
        T.StructField("year", T.IntegerType(), False),
        T.StructField("scope_kind", T.StringType(), False),
        T.StructField("scope_value", T.StringType(), False),
        T.StructField("text_present", T.BooleanType(), False),
        T.StructField("title_present", T.BooleanType(), False),
        T.StructField("abstract_present", T.BooleanType(), False),
        T.StructField("n_citation_source", T.LongType(), True),
        T.StructField("in_degree", T.LongType(), True),
        T.StructField("out_degree", T.LongType(), True),
        T.StructField("pagerank", T.DoubleType(), True),
        T.StructField("_metric_present", T.BooleanType(), True),
    ])
    scoped = spark.createDataFrame([
        (2020, "all", "", True, True, False, None, 0, 0, 0.0, True),
        (2020, "all", "", False, False, True, 5, None, None, None, None),
    ], schema)

    result = compute_yearly_metrics(scoped).first()
    assert result.paper_count == 2
    assert result.text_paper_count == 1
    assert result.missing_metric_count == 1
    assert result.in_degree_valid_count == 1
    assert result.in_degree_mean == pytest.approx(0.0)
    assert result.n_citation_source_valid_count == 1
    assert result.null_citation_count == 1
    assert result.isolated_count == 1


def test_text_preparation_extracts_deduplicated_phrases_and_topics(spark):
    schema = T.StructType([
        T.StructField("paper_id", T.StringType(), False),
        T.StructField("year", T.IntegerType(), False),
        T.StructField("title", T.StringType(), True),
        T.StructField("abstract", T.StringType(), True),
    ])
    papers = spark.createDataFrame([
        ("A", 2020, "Neural Network and Neural Network", "Deep learning"),
        ("B", 2021, "Database indexing", None),
    ], schema)

    rows = {row.paper_id: row for row in prepare_text(papers).collect()}
    assert rows["A"].terms.count("neural network") == 1
    assert "deep learning" in rows["A"].terms
    assert "Machine Learning & AI" in rows["A"].topics
    assert rows["B"].abstract_present is False


def test_term_trend_classification_distinguishes_rising_declining_emerging(spark):
    schema = T.StructType([
        T.StructField("year", T.IntegerType(), False),
        T.StructField("scope_kind", T.StringType(), False),
        T.StructField("scope_value", T.StringType(), False),
        T.StructField("paper_freq", T.LongType(), False),
        T.StructField("year_text_paper_count", T.LongType(), False),
        T.StructField("relative_freq", T.DoubleType(), True),
    ])
    profiles = {
        "rising": [1, 1, 4, 5],
        "declining": [5, 4, 1, 1],
        "emerging": [0, 0, 2, 3],
        "insufficient": [0, 0, 1, 1],
    }
    rows = []
    for term, frequencies in profiles.items():
        for year, frequency in zip((2019, 2020, 2021, 2022), frequencies):
            denominator = 0 if term == "insufficient" and year in (2019, 2020) else 10
            relative = frequency / denominator if denominator else None
            rows.append((year, "term", term, frequency, denominator, relative))
    series = spark.createDataFrame(rows, schema)

    results = {
        row.term: row.trend_group
        for row in classify_term_trends(
            series, split_year=2020, min_late_papers=2
        ).collect()
    }
    assert results["rising"] == "rising"
    assert results["declining"] == "declining"
    assert results["emerging"] == "emerging"
    assert results["insufficient"] == "insufficient_data"
