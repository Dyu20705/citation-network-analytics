"""Distributed Spark DataFrame PageRank for directed citation graphs.

Uses pure Spark DataFrame joins/aggregations instead of GraphFrames so it runs
cleanly on the pinned PySpark 3.5+ runtime without extra JVM dependencies.

Performance design for memory-constrained YARN clusters:
- Maps 36-byte UUID ``paper_id`` strings to compact 64-bit JVM integers
  (``monotonically_increasing_id()``) once before iteration, shrinking cached
  edge storage and shuffle volume dramatically.
- Stores ``out_deg`` on the node state rather than duplicating it on every edge,
  and carries ``out_deg == 0`` directly in the rank table so dangling mass and
  L1 convergence deltas are computed in a single zero-shuffle aggregation pass.
- Materializes each iteration via ``localCheckpoint(eager=True)`` and
  immediately unpersists the previous checkpointed RDD to prevent lineage
  recomputation and O(iter) cache growth.
"""

from __future__ import annotations

import sys
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F


def compute_pagerank(
    nodes_df: DataFrame,
    edges_df: DataFrame,
    *,
    damping: float = 0.85,
    max_iter: int = 100,
    tol: float = 1e-6,
    checkpoint_interval: int = 1,
) -> tuple[DataFrame, dict[str, Any]]:
    """Compute iterative PageRank over ``citing_paper_id -> cited_paper_id``.

    Dangling nodes (``out_degree == 0``) redistribute their rank mass uniformly
    across all ``N`` nodes at each iteration so total rank mass stays ``1.0``.
    """
    if not (0.0 < damping < 1.0):
        raise ValueError(f"damping must be in (0, 1), got {damping}")
    if max_iter < 1:
        raise ValueError(f"max_iter must be >= 1, got {max_iter}")

    spark = nodes_df.sparkSession
    try:
        num_parts = max(1, int(spark.conf.get("spark.sql.shuffle.partitions", "32")))
    except Exception:
        num_parts = 32

    id_map = (
        nodes_df.select(F.col("paper_id").cast("string").alias("paper_id"))
        .distinct()
        .withColumn("nid", F.monotonically_increasing_id())
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    node_count = id_map.count()
    if node_count == 0:
        empty_df = id_map.select("paper_id").withColumn("pagerank", F.lit(0.0).cast("double")).localCheckpoint(eager=True)
        id_map.unpersist(blocking=False)
        return empty_df, {
            "implementation": "spark_dataframe_iterative",
            "graphframes_used": False,
            "reason_no_graphframes": "No GraphFrames dependency in pinned PySpark 3.5 runtime",
            "damping": damping,
            "reset_probability": round(1.0 - damping, 6),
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
            "rank_min": 0.0,
            "rank_max": 0.0,
        }

    edges_compact = None
    active_ckpt = None
    try:
        edges_clean = edges_df.select(
            F.col("citing_paper_id").cast("string").alias("src"),
            F.col("cited_paper_id").cast("string").alias("dst"),
        )
        edges_compact = (
            edges_clean.join(
                id_map.select(F.col("paper_id").alias("src"), F.col("nid").alias("src_nid")),
                on="src",
                how="inner",
            )
            .join(
                id_map.select(F.col("paper_id").alias("dst"), F.col("nid").alias("dst_nid")),
                on="dst",
                how="inner",
            )
            .select("src_nid", "dst_nid")
            .repartition(num_parts, "src_nid")
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        out_deg_df = edges_compact.groupBy("src_nid").agg(
            F.count(F.lit(1)).cast("int").alias("out_deg")
        )

        init_rank = 1.0 / float(node_count)
        active_ckpt = (
            id_map.select("nid")
            .join(
                out_deg_df.select(F.col("src_nid").alias("nid"), F.col("out_deg")),
                on="nid",
                how="left",
            )
            .select(
                F.col("nid"),
                F.coalesce(F.col("out_deg"), F.lit(0)).cast("int").alias("out_deg"),
                F.lit(init_rank).cast("double").alias("pagerank"),
            )
            .repartition(num_parts, "nid")
            .localCheckpoint(eager=True)
        )

        init_stats = active_ckpt.agg(
            F.sum(F.when(F.col("out_deg") == 0, F.lit(1)).otherwise(F.lit(0)))
            .cast("long")
            .alias("d_cnt"),
            F.sum(F.when(F.col("out_deg") == 0, F.col("pagerank")).otherwise(F.lit(0.0)))
            .cast("double")
            .alias("d_mass"),
        ).collect()[0]
        dangling_count = int(init_stats["d_cnt"] or 0)
        dangling_mass = float(init_stats["d_mass"] or 0.0)

        ranks = active_ckpt
        iterations_run = 0
        final_l1_diff = 0.0
        converged = False
        reset_mass = (1.0 - damping) / float(node_count)
        ckpt_step = max(1, int(checkpoint_interval))

        for it in range(1, max_iter + 1):
            iterations_run = it
            base_rank = reset_mass + damping * (dangling_mass / float(node_count))

            out_shares = ranks.filter(F.col("out_deg") > 0).select(
                F.col("nid").alias("src_nid"),
                (F.col("pagerank") / F.col("out_deg").cast("double")).alias("share"),
            )
            contribs = (
                edges_compact.join(out_shares, on="src_nid", how="inner")
                .groupBy(F.col("dst_nid").alias("nid"))
                .agg(F.sum("share").alias("sum_contrib"))
            )

            new_pr_expr = (
                F.lit(base_rank) + F.lit(damping) * F.coalesce(F.col("sum_contrib"), F.lit(0.0))
            ).cast("double")

            next_state = ranks.join(contribs, on="nid", how="left").select(
                F.col("nid"),
                F.col("out_deg"),
                new_pr_expr.alias("pagerank"),
                F.abs(new_pr_expr - F.col("pagerank")).alias("delta"),
            )

            if it % ckpt_step == 0:
                next_state = next_state.localCheckpoint(eager=True)
            else:
                next_state = next_state.persist(StorageLevel.MEMORY_AND_DISK)

            iter_stats = next_state.agg(
                F.sum("delta").cast("double").alias("l1"),
                F.sum(F.when(F.col("out_deg") == 0, F.col("pagerank")).otherwise(F.lit(0.0)))
                .cast("double")
                .alias("d_mass"),
            ).collect()[0]

            final_l1_diff = float(iter_stats["l1"] or 0.0)
            dangling_mass = float(iter_stats["d_mass"] or 0.0)

            prev_ckpt = active_ckpt
            active_ckpt = next_state
            ranks = active_ckpt.select("nid", "out_deg", "pagerank")
            if prev_ckpt is not None:
                prev_ckpt.unpersist(blocking=False)

            if it == 1 or it % 5 == 0 or final_l1_diff < tol:
                print(
                    f"[pagerank] iter={it}/{max_iter} l1_diff={final_l1_diff:.6e} tol={tol:.1e}",
                    file=sys.stderr,
                    flush=True,
                )

            if final_l1_diff < tol:
                converged = True
                break

        rank_sum_row = active_ckpt.agg(
            F.sum("pagerank").alias("r_sum"),
            F.min("pagerank").alias("r_min"),
            F.max("pagerank").alias("r_max"),
        ).collect()[0]
        rank_sum = float(rank_sum_row["r_sum"] or 0.0)
        rank_min = float(rank_sum_row["r_min"] or 0.0)
        rank_max = float(rank_sum_row["r_max"] or 0.0)

        ranks_out = (
            active_ckpt.select("nid", "pagerank")
            .join(id_map, on="nid", how="inner")
            .select("paper_id", "pagerank")
            .localCheckpoint(eager=True)
        )
    finally:
        if edges_compact is not None:
            edges_compact.unpersist(blocking=False)
        if active_ckpt is not None:
            active_ckpt.unpersist(blocking=False)
        id_map.unpersist(blocking=False)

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
    return ranks_out, metadata
