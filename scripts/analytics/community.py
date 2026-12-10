"""Phát hiện cộng đồng (P1, không chặn pipeline) bằng thuật toán Label Propagation trên Spark DataFrame."""

from __future__ import annotations

from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window, functions as F


def compute_label_propagation(
    nodes_df: DataFrame,
    edges_df: DataFrame,
    *,
    max_iter: int = 5,
) -> tuple[DataFrame, dict[str, Any]]:
    """Chạy Label Propagation trên phiên bản đồ thị vô hướng thuần Spark DataFrame.

    Mỗi nút khởi tạo ``community_id = paper_id``. Ở mỗi vòng, nút nhận nhãn cộng đồng
    xuất hiện nhiều nhất trong các nút lân cận (phá hòa theo thứ tự từ điển nhỏ nhất
    của ``community_id``). Nút cô lập giữ nguyên ``paper_id`` của chính nó.
    """
    node_ids = (
        nodes_df.select(F.col("paper_id").cast("string").alias("paper_id"))
        .distinct()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    undirected = (
        edges_df.select(
            F.col("citing_paper_id").cast("string").alias("u"),
            F.col("cited_paper_id").cast("string").alias("v"),
        )
        .union(
            edges_df.select(
                F.col("cited_paper_id").cast("string").alias("u"),
                F.col("citing_paper_id").cast("string").alias("v"),
            )
        )
        .distinct()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    labels = node_ids.withColumn("community_id", F.col("paper_id"))
    for it in range(1, max_iter + 1):
        neighbor_counts = (
            undirected.join(labels, undirected.v == labels.paper_id, how="inner")
            .groupBy(undirected.u.alias("paper_id"), labels.community_id.alias("cand"))
            .agg(F.count(F.lit(1)).alias("cnt"))
        )
        w = Window.partitionBy("paper_id").orderBy(F.desc("cnt"), F.asc("cand"))
        best = (
            neighbor_counts.withColumn("rn", F.row_number().over(w))
            .filter(F.col("rn") == 1)
            .select("paper_id", F.col("cand").alias("next_comm"))
        )
        labels = node_ids.join(best, on="paper_id", how="left").select(
            "paper_id",
            F.coalesce(F.col("next_comm"), F.col("paper_id")).alias("community_id"),
        )
        if it % 2 == 0:
            labels = labels.localCheckpoint(eager=True)

    comm_count = labels.select("community_id").distinct().count()
    node_ids.unpersist()
    undirected.unpersist()
    return labels, {
        "implementation": "spark_dataframe_lpa",
        "graphframes_used": False,
        "max_iter": max_iter,
        "distinct_communities": int(comm_count),
    }
