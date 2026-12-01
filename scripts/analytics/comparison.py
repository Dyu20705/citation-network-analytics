"""Comparison of n_citation_source, in_degree, and PageRank on canonical papers."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, Window, functions as F


def compare_influence_metrics(
    metrics_df: DataFrame,
    nodes_df: DataFrame,
    *,
    top_k: int = 20,
) -> dict[str, Any]:
    """Compare n_citation_source, in_degree, and pagerank without conflating them."""
    joined = (
        metrics_df.drop("n_citation_source").alias("m")
        .join(
            nodes_df.select(
                F.col("paper_id").cast("string").alias("paper_id"),
                F.col("title").cast("string").alias("title"),
                F.col("venue").cast("string").alias("venue"),
                F.col("year").cast("int").alias("year"),
                F.col("n_citation_source").cast("long").alias("n_citation_source"),
            ).alias("n"),
            on="paper_id",
            how="inner",
        )
    )

    counts_row = joined.agg(
        F.count(F.lit(1)).cast("long").alias("total_papers"),
        F.count("n_citation_source").cast("long").alias("non_null_n_citation_source"),
        F.sum(F.when(F.col("n_citation_source").isNull(), 1).otherwise(0))
        .cast("long")
        .alias("null_n_citation_source"),
    ).collect()[0]

    valid_citation_df = joined.filter(F.col("n_citation_source").isNotNull())
    corr_cit_in = (
        valid_citation_df.stat.corr("n_citation_source", "in_degree")
        if counts_row["non_null_n_citation_source"] >= 2
        else None
    )
    corr_cit_pr = (
        valid_citation_df.stat.corr("n_citation_source", "pagerank")
        if counts_row["non_null_n_citation_source"] >= 2
        else None
    )
    corr_in_pr = (
        joined.stat.corr("in_degree", "pagerank")
        if counts_row["total_papers"] >= 2
        else None
    )

    def _top_rows(order_cols: list[Any], limit: int = top_k) -> list[dict[str, Any]]:
        rows = (
            joined.orderBy(*order_cols)
            .limit(limit)
            .select(
                "paper_id",
                "title",
                "year",
                "venue",
                "n_citation_source",
                "in_degree",
                "out_degree",
                "pagerank",
            )
            .collect()
        )
        return [
            {
                "paper_id": r["paper_id"],
                "title": r["title"] or "",
                "year": r["year"],
                "venue": r["venue"] or "",
                "n_citation_source": r["n_citation_source"],
                "in_degree": int(r["in_degree"]),
                "out_degree": int(r["out_degree"]),
                "pagerank": float(r["pagerank"]),
            }
            for r in rows
        ]

    top_by_citation = _top_rows(
        [F.desc_nulls_last("n_citation_source"), F.desc("in_degree"), F.asc("paper_id")]
    )
    top_by_in_degree = _top_rows(
        [F.desc("in_degree"), F.desc("pagerank"), F.asc("paper_id")]
    )
    top_by_pagerank = _top_rows(
        [F.desc("pagerank"), F.desc("in_degree"), F.asc("paper_id")]
    )

    # Largest rank divergence between in_degree and pagerank
    ranked = (
        joined.withColumn(
            "rank_in_degree",
            F.row_number().over(Window.orderBy(F.desc("in_degree"), F.asc("paper_id"))),
        )
        .withColumn(
            "rank_pagerank",
            F.row_number().over(Window.orderBy(F.desc("pagerank"), F.asc("paper_id"))),
        )
        .withColumn(
            "rank_gap",
            (F.col("rank_in_degree") - F.col("rank_pagerank")).cast("long"),
        )
    )
    pr_boosted = (
        ranked.filter(F.col("in_degree") >= 1)
        .orderBy(F.desc("rank_gap"), F.desc("pagerank"))
        .limit(10)
        .select(
            "paper_id", "title", "year", "n_citation_source",
            "in_degree", "pagerank", "rank_in_degree", "rank_pagerank", "rank_gap",
        )
        .collect()
    )

    return {
        "counts": {
            "total_papers": int(counts_row["total_papers"] or 0),
            "non_null_n_citation_source": int(counts_row["non_null_n_citation_source"] or 0),
            "null_n_citation_source": int(counts_row["null_n_citation_source"] or 0),
        },
        "correlations": {
            "pearson_n_citation_source_vs_in_degree": corr_cit_in,
            "pearson_in_degree_vs_pagerank": corr_in_pr,
            "pearson_n_citation_source_vs_pagerank": corr_cit_pr,
        },
        "top_by_n_citation_source": top_by_citation,
        "top_by_in_degree": top_by_in_degree,
        "top_by_pagerank": top_by_pagerank,
        "pagerank_boosted_examples": [dict(r.asDict()) for r in pr_boosted],
    }


def _fmt_table(rows: list[dict[str, Any]], cols: list[tuple[str, str]]) -> str:
    header = "| # | " + " | ".join(label for _, label in cols) + " |"
    sep = "|---:|" + "|".join("---" for _ in cols) + "|"
    lines = [header, sep]
    for idx, row in enumerate(rows, 1):
        vals = []
        for key, _ in cols:
            v = row.get(key)
            if key == "title":
                s = str(v or "").replace("|", "/").replace("\n", " ")[:60]
                vals.append(s)
            elif key == "pagerank":
                vals.append(f"{float(v):.6e}" if v is not None else "null")
            else:
                vals.append(str(v) if v is not None else "null")
        lines.append(f"| {idx} | " + " | ".join(vals) + " |")
    return "\n".join(lines)


def render_comparison_markdown(comparison: dict[str, Any], run_id: str) -> str:
    """Render ranking_comparison.md / influence_analysis.md markdown report."""
    c = comparison["counts"]
    corr = comparison["correlations"]

    def _fcorr(val: float | None) -> str:
        return f"{val:.4f}" if val is not None else "N/A"

    cols = [
        ("paper_id", "paper_id"),
        ("year", "year"),
        ("n_citation_source", "n_citation_source"),
        ("in_degree", "in_degree"),
        ("pagerank", "pagerank"),
        ("title", "title"),
    ]
    return "\n".join(
        [
            "# Citation Influence & Ranking Comparison",
            "",
            f"- **Run ID:** `{run_id}`",
            f"- **Total valid papers:** {c['total_papers']:,}",
            f"- **Papers with non-null `n_citation_source`:** {c['non_null_n_citation_source']:,}",
            f"- **Papers with null `n_citation_source`:** {c['null_n_citation_source']:,}",
            "",
            "## Metric Definitions & Distinctions",
            "",
            "- `n_citation_source`: Upstream metadata citation count from AMiner V10 (may include external citations outside the internal V10 subset; null values are excluded from correlation and ranked last).",
            "- `in_degree`: Exact count of internal directed edges `citing_paper_id -> cited_paper_id` targeting `paper_id`.",
            "- `pagerank`: Iterative directed PageRank (`d=0.85`), weighting incoming citations by the citing paper's own PageRank and out-degree.",
            "",
            "## Pearson Correlations",
            "",
            f"- `n_citation_source` vs `in_degree` (over {c['non_null_n_citation_source']:,} non-null papers): **{_fcorr(corr['pearson_n_citation_source_vs_in_degree'])}**",
            f"- `in_degree` vs `pagerank` (over {c['total_papers']:,} papers): **{_fcorr(corr['pearson_in_degree_vs_pagerank'])}**",
            f"- `n_citation_source` vs `pagerank` (over {c['non_null_n_citation_source']:,} non-null papers): **{_fcorr(corr['pearson_n_citation_source_vs_pagerank'])}**",
            "",
            "## Top 20 by `n_citation_source`",
            "",
            _fmt_table(comparison["top_by_n_citation_source"], cols),
            "",
            "## Top 20 by `in_degree`",
            "",
            _fmt_table(comparison["top_by_in_degree"], cols),
            "",
            "## Top 20 by `pagerank`",
            "",
            _fmt_table(comparison["top_by_pagerank"], cols),
            "",
            "## Interpretation of Ranking Differences",
            "",
            "1. **`n_citation_source` vs `in_degree`:** `n_citation_source` reflects AMiner's external/raw count at snapshot time, whereas `in_degree` counts only verified internal edges (`edges/internal/`). Papers heavily cited by external venues or outside-dataset works can have high `n_citation_source` with lower `in_degree`.",
            "2. **`in_degree` vs `pagerank`:** `in_degree` treats every citation equally, whereas `pagerank` assigns higher weight when cited by influential papers with focused reference lists (low `out_degree`), and naturally favors older foundational papers whose citations accumulate across paths. Neither metric is strictly 'better' without downstream task evaluation.",
            "",
        ]
    )
