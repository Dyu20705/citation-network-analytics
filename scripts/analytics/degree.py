"""Tính toán phân tán các chỉ số bậc (degree) và phân phối bậc cho đồ thị trích dẫn có hướng."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, functions as F


def compute_degree_metrics(nodes_df: DataFrame, edges_df: DataFrame) -> DataFrame:
    """Tính `in_degree`, `out_degree`, `total_degree` và `is_isolated` cho toàn bộ nút.

    Quy ước chiều cạnh: ``citing_paper_id -> cited_paper_id``.
    Mọi nút trong ``nodes_df`` đều được giữ lại (nút cô lập có bậc bằng 0).
    """
    node_ids = nodes_df.select(F.col("paper_id").cast("string").alias("paper_id")).distinct()
    edges_clean = edges_df.select(
        F.col("citing_paper_id").cast("string").alias("citing_paper_id"),
        F.col("cited_paper_id").cast("string").alias("cited_paper_id"),
    )

    out_deg = edges_clean.groupBy("citing_paper_id").agg(
        F.count(F.lit(1)).cast("long").alias("out_degree")
    ).withColumnRenamed("citing_paper_id", "paper_id")

    in_deg = edges_clean.groupBy("cited_paper_id").agg(
        F.count(F.lit(1)).cast("long").alias("in_degree")
    ).withColumnRenamed("cited_paper_id", "paper_id")

    joined = (
        node_ids.join(in_deg, on="paper_id", how="left")
        .join(out_deg, on="paper_id", how="left")
        .select(
            F.col("paper_id"),
            F.coalesce(F.col("in_degree"), F.lit(0)).cast("long").alias("in_degree"),
            F.coalesce(F.col("out_degree"), F.lit(0)).cast("long").alias("out_degree"),
        )
        .withColumn("total_degree", (F.col("in_degree") + F.col("out_degree")).cast("long"))
        .withColumn(
            "is_isolated",
            (F.col("in_degree") == 0) & (F.col("out_degree") == 0),
        )
    )
    return joined


def _summarize_degree_column(degree_df: DataFrame, col_name: str) -> dict[str, Any]:
    """Tính thống kê tóm tắt (min, max, mean, sum, phân vị) và biểu đồ tần suất chính xác cho một cột bậc."""
    stats_row = degree_df.agg(
        F.min(col_name).cast("long").alias("min"),
        F.max(col_name).cast("long").alias("max"),
        F.avg(col_name).cast("double").alias("mean"),
        F.sum(col_name).cast("long").alias("sum"),
        F.percentile_approx(col_name, [0.5, 0.9, 0.99], 10000).alias("quantiles"),
    ).collect()[0]

    quantiles = stats_row["quantiles"] or [0, 0, 0]
    hist_rows = (
        degree_df.groupBy(F.col(col_name).cast("long").alias("degree"))
        .agg(F.count(F.lit(1)).cast("long").alias("paper_count"))
        .orderBy("degree")
        .collect()
    )
    return {
        "summary": {
            "min": int(stats_row["min"] or 0),
            "max": int(stats_row["max"] or 0),
            "mean": float(stats_row["mean"] or 0.0),
            "sum": int(stats_row["sum"] or 0),
            "p50": int(quantiles[0]),
            "p90": int(quantiles[1]),
            "p99": int(quantiles[2]),
        },
        "histogram": [
            {"degree": int(r["degree"]), "paper_count": int(r["paper_count"])}
            for r in hist_rows
        ],
    }


def compute_degree_distribution(
    degree_df: DataFrame,
    expected_node_count: int,
    expected_edge_count: int,
) -> dict[str, Any]:
    """Tính phân phối bậc và kiểm chứng các bất biến bảo toàn số nút, tổng `in_degree` và tổng `out_degree`."""
    agg_row = degree_df.agg(
        F.count(F.lit(1)).cast("long").alias("output_node_count"),
        F.sum(F.when(F.col("is_isolated"), 1).otherwise(0)).cast("long").alias("isolated_count"),
        F.sum("in_degree").cast("long").alias("sum_in_degree"),
        F.sum("out_degree").cast("long").alias("sum_out_degree"),
    ).collect()[0]

    output_node_count = int(agg_row["output_node_count"] or 0)
    isolated_count = int(agg_row["isolated_count"] or 0)
    sum_in_degree = int(agg_row["sum_in_degree"] or 0)
    sum_out_degree = int(agg_row["sum_out_degree"] or 0)

    invariants = {
        "output_node_count_matches_nodes": output_node_count == expected_node_count,
        "sum_in_degree_matches_edges": sum_in_degree == expected_edge_count,
        "sum_out_degree_matches_edges": sum_out_degree == expected_edge_count,
    }
    if not all(invariants.values()):
        raise ValueError(
            f"Degree invariant check failed: {invariants} "
            f"(output_nodes={output_node_count}, expected_nodes={expected_node_count}, "
            f"sum_in={sum_in_degree}, sum_out={sum_out_degree}, expected_edges={expected_edge_count})"
        )

    return {
        "definitions": {
            "edge_direction": "citing_paper_id -> cited_paper_id",
            "in_degree": "Number of internal edges where paper_id == cited_paper_id",
            "out_degree": "Number of internal edges where paper_id == citing_paper_id",
            "total_degree": "in_degree + out_degree",
            "is_isolated": "in_degree == 0 AND out_degree == 0",
        },
        "counts": {
            "node_count": output_node_count,
            "edge_count": expected_edge_count,
            "isolated_count": isolated_count,
            "isolated_ratio": (isolated_count / output_node_count) if output_node_count else 0.0,
            "sum_in_degree": sum_in_degree,
            "sum_out_degree": sum_out_degree,
        },
        "invariants": invariants,
        "distributions": {
            "in_degree": _summarize_degree_column(degree_df, "in_degree"),
            "out_degree": _summarize_degree_column(degree_df, "out_degree"),
            "total_degree": _summarize_degree_column(degree_df, "total_degree"),
        },
    }
