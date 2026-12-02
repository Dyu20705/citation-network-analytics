"""Distributed Spark DataFrame PageRank for directed citation graphs.

Uses pure Spark DataFrame joins/aggregations instead of GraphFrames so it runs
cleanly on the pinned PySpark 3.5+ runtime without extra JVM dependencies.
"""

from __future__ import annotations

from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F


def compute_pagerank(
    nodes_df: DataFrame,
    edges_df: DataFrame,
    *,
    damping: float = 0.85,
    max_iter: int = 20,
    tol: float = 1e-6,
    checkpoint_interval: int = 2,
) -> tuple[DataFrame, dict[str, Any]]:
    """Compute iterative PageRank over ``citing_paper_id -> cited_paper_id``.

    Dangling nodes (``out_degree == 0``) redistribute their rank mass uniformly
    across all ``N`` nodes at each iteration so total rank mass stays ``1.0``.
    """
    if not (0.0 < damping < 1.0):
        raise ValueError(f"damping must be in (0, 1), got {damping}")
    if max_iter < 1:
        raise ValueError(f"max_iter must be >= 1, got {max_iter}")

    node_ids = (
        nodes_df.select(F.col("paper_id").cast("string").alias("paper_id"))
        .distinct()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    node_count = node_ids.count()
    if node_count == 0:
        empty_df = node_ids.withColumn("pagerank", F.lit(0.0).cast("double"))
        return empty_df, {
            "implementation": "spark_dataframe_iterative",
            "graphframes_used": False,
            "reason_no_graphframes": "No GraphFrames dependency in pinned PySpark 3.5 runtime",
            "damping": damping,
            "reset_probability": 1.0 - damping,
            "initialization": "uniform (1 / N)",
            "dangling_handling": "uniform redistribution across all N nodes",
            "max_iter": max_iter,
            "iterations_run": 0,
            "tol": tol,
            "final_l1_diff": 0.0,
            "converged": True,
            "convergence_status": "CONVERGED",
            "node_count": 0,
            "dangling_node_count": 0,
            "rank_sum": 0.0,
        }

    edges_clean = edges_df.select(
        F.col("citing_paper_id").cast("string").alias("src"),
        F.col("cited_paper_id").cast("string").alias("dst"),
    )
    out_deg_df = (
        edges_clean.groupBy("src")
        .agg(F.count(F.lit(1)).cast("double").alias("out_deg"))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    out_edges = (
        edges_clean.join(out_deg_df, on="src", how="inner")
        .select("src", "dst", "out_deg")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    dangling_nodes = (
        node_ids.join(out_deg_df.select(F.col("src").alias("paper_id")), on="paper_id", how="left_anti")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    dangling_count = dangling_nodes.count()

    init_rank = 1.0 / float(node_count)
    ranks = node_ids.withColumn("pagerank", F.lit(init_rank).cast("double"))

    iterations_run = 0
    final_l1_diff = 0.0
    converged = False
    reset_mass = (1.0 - damping) / float(node_count)

    for it in range(1, max_iter + 1):
        iterations_run = it
        dangling_mass_row = (
            ranks.join(dangling_nodes, on="paper_id", how="inner")
            .agg(F.sum("pagerank").alias("d_mass"))
            .collect()[0]
        )
        dangling_mass = float(dangling_mass_row["d_mass"] or 0.0)
        base_rank = reset_mass + damping * (dangling_mass / float(node_count))

        contribs = (
            ranks.join(out_edges, ranks.paper_id == out_edges.src, how="inner")
            .select(
                out_edges.dst.alias("paper_id"),
                (F.col("pagerank") / out_edges.out_deg).alias("contrib"),
            )
            .groupBy("paper_id")
            .agg(F.sum("contrib").alias("sum_contrib"))
        )

        next_ranks = node_ids.join(contribs, on="paper_id", how="left").select(
            F.col("paper_id"),
            (F.lit(base_rank) + F.lit(damping) * F.coalesce(F.col("sum_contrib"), F.lit(0.0)))
            .cast("double")
            .alias("pagerank"),
        )

        if checkpoint_interval > 0 and (it % checkpoint_interval == 0):
            next_ranks = next_ranks.localCheckpoint(eager=True)

        diff_row = (
            ranks.alias("old")
            .join(next_ranks.alias("new"), on="paper_id", how="inner")
            .agg(F.sum(F.abs(F.col("new.pagerank") - F.col("old.pagerank"))).alias("l1"))
            .collect()[0]
        )
        final_l1_diff = float(diff_row["l1"] or 0.0)
        ranks = next_ranks

        if final_l1_diff < tol:
            converged = True
            break

    rank_sum_row = ranks.agg(
        F.sum("pagerank").alias("r_sum"),
        F.min("pagerank").alias("r_min"),
        F.max("pagerank").alias("r_max"),
    ).collect()[0]
    rank_sum = float(rank_sum_row["r_sum"] or 0.0)
    rank_min = float(rank_sum_row["r_min"] or 0.0)
    rank_max = float(rank_sum_row["r_max"] or 0.0)

    out_deg_df.unpersist()
    out_edges.unpersist()
    dangling_nodes.unpersist()
    node_ids.unpersist()

    metadata = {
        "implementation": "spark_dataframe_iterative",
        "graphframes_used": False,
        "reason_no_graphframes": "No GraphFrames dependency in pinned PySpark 3.5 runtime",
        "damping": damping,
        "reset_probability": round(1.0 - damping, 6),
        "initialization": f"uniform (1 / {node_count})",
        "dangling_handling": "uniform redistribution across all N nodes",
        "max_iter": max_iter,
        "iterations_run": iterations_run,
        "tol": tol,
        "final_l1_diff": final_l1_diff,
        "converged": converged,
        "convergence_status": "CONVERGED" if converged else "NOT_CONVERGED",
        "node_count": node_count,
        "dangling_node_count": dangling_count,
        "rank_sum": rank_sum,
        "rank_min": rank_min,
        "rank_max": rank_max,
    }
    return ranks, metadata
