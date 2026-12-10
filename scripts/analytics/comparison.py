"""So sánh ba thước đo ảnh hưởng `n_citation_source`, `in_degree` và `pagerank` trên tập bài báo chuẩn."""

from __future__ import annotations

import math
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F


def _clean_corr(value: Any) -> float | None:
    if value is None:
        return None
    fval = float(value)
    return None if math.isnan(fval) else fval


def compare_influence_metrics(
    metrics_df: DataFrame,
    nodes_df: DataFrame,
    *,
    top_k: int = 20,
) -> dict[str, Any]:
    """Đối chiếu `n_citation_source`, `in_degree` và `pagerank` tách biệt, không đánh đồng nguồn dữ liệu."""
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
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    try:
        counts_row = joined.agg(
            F.count(F.lit(1)).cast("long").alias("total_papers"),
            F.count("n_citation_source").cast("long").alias("non_null_n_citation_source"),
            F.sum(F.when(F.col("n_citation_source").isNull(), 1).otherwise(0))
            .cast("long")
            .alias("null_n_citation_source"),
            F.corr("n_citation_source", "in_degree").alias("corr_cit_in"),
            F.corr("n_citation_source", "pagerank").alias("corr_cit_pr"),
            F.corr("in_degree", "pagerank").alias("corr_in_pr"),
        ).collect()[0]

        non_null_cit = int(counts_row["non_null_n_citation_source"] or 0)
        total_papers = int(counts_row["total_papers"] or 0)
        corr_cit_in = _clean_corr(counts_row["corr_cit_in"]) if non_null_cit >= 2 else None
        corr_cit_pr = _clean_corr(counts_row["corr_cit_pr"]) if non_null_cit >= 2 else None
        corr_in_pr = _clean_corr(counts_row["corr_in_pr"]) if total_papers >= 2 else None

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

        # Tập ứng viên giới hạn: tính một lần rồi cắt top_k để tránh sắp xếp toàn cục lặp lại trên hàng triệu dòng.
        candidate_limit = max(200, top_k * 20)
        top_by_citation = _top_rows(
            [F.desc_nulls_last("n_citation_source"), F.desc("in_degree"), F.asc("paper_id")],
            limit=top_k,
        )
        top_in_candidates = _top_rows(
            [F.desc("in_degree"), F.desc("pagerank"), F.asc("paper_id")],
            limit=candidate_limit,
        )
        top_pr_candidates = _top_rows(
            [F.desc("pagerank"), F.desc("in_degree"), F.asc("paper_id")],
            limit=candidate_limit,
        )
        top_by_in_degree = top_in_candidates[:top_k]
        top_by_pagerank = top_pr_candidates[:top_k]
    finally:
        joined.unpersist(blocking=False)

    # Tính độ giao thoa Top-K trên tập kết quả giới hạn để tránh phép Window sort toàn cục.
    cit_ids = {r["paper_id"] for r in top_by_citation}
    in_ids = {r["paper_id"] for r in top_by_in_degree}
    pr_ids = {r["paper_id"] for r in top_by_pagerank}
    top_k_overlap = {
        "k": top_k,
        "citation_vs_in_degree": len(cit_ids & in_ids),
        "in_degree_vs_pagerank": len(in_ids & pr_ids),
        "citation_vs_pagerank": len(cit_ids & pr_ids),
        "all_three": len(cit_ids & in_ids & pr_ids),
    }

    cand_by_id: dict[str, dict[str, Any]] = {}
    for row in top_pr_candidates + top_in_candidates:
        cand_by_id[row["paper_id"]] = row
    candidates = list(cand_by_id.values())
    by_in = sorted(candidates, key=lambda r: (-r["in_degree"], -r["pagerank"], r["paper_id"]))
    by_pr = sorted(candidates, key=lambda r: (-r["pagerank"], -r["in_degree"], r["paper_id"]))
    in_rank = {r["paper_id"]: idx + 1 for idx, r in enumerate(by_in)}
    pr_rank = {r["paper_id"]: idx + 1 for idx, r in enumerate(by_pr)}
    pr_boosted_rows = []
    for r in candidates:
        if r["in_degree"] >= 1:
            r_in = in_rank[r["paper_id"]]
            r_pr = pr_rank[r["paper_id"]]
            gap = r_in - r_pr
            if gap > 0:
                pr_boosted_rows.append(
                    {
                        "paper_id": r["paper_id"],
                        "title": r["title"],
                        "year": r["year"],
                        "n_citation_source": r["n_citation_source"],
                        "in_degree": r["in_degree"],
                        "pagerank": r["pagerank"],
                        "candidate_rank_in_degree": r_in,
                        "candidate_rank_pagerank": r_pr,
                        "rank_gap": gap,
                    }
                )
    pr_boosted_rows.sort(key=lambda r: (-r["rank_gap"], -r["pagerank"], r["paper_id"]))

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
        "top_k_overlap": top_k_overlap,
        "top_by_n_citation_source": top_by_citation,
        "top_by_in_degree": top_by_in_degree,
        "top_by_pagerank": top_by_pagerank,
        "pagerank_boosted_examples": pr_boosted_rows[:10],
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
    """Kết xuất báo cáo Markdown `ranking_comparison.md` / `influence_analysis.md` (giữ chuẩn định dạng để RepositoryReportStore phân tích)."""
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
    overlap = comparison.get("top_k_overlap") or {}
    boosted = comparison.get("pagerank_boosted_examples") or []
    boosted_cols = [
        ("paper_id", "paper_id"),
        ("year", "year"),
        ("in_degree", "in_degree"),
        ("pagerank", "pagerank"),
        ("candidate_rank_in_degree", "cand_rank_in"),
        ("candidate_rank_pagerank", "cand_rank_pr"),
        ("rank_gap", "rank_gap"),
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
            f"## Top-{overlap.get('k', 20)} Overlap",
            "",
            f"- `n_citation_source` vs `in_degree`: **{overlap.get('citation_vs_in_degree', 0)}**",
            f"- `in_degree` vs `pagerank`: **{overlap.get('in_degree_vs_pagerank', 0)}**",
            f"- `n_citation_source` vs `pagerank`: **{overlap.get('citation_vs_pagerank', 0)}**",
            f"- Overlap across all three metrics: **{overlap.get('all_three', 0)}**",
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
            "## Candidate Papers Boosted by PageRank vs `in_degree`",
            "",
            _fmt_table(boosted, boosted_cols) if boosted else "_No candidate rank divergence examples found._",
            "",
            "## Interpretation of Ranking Differences",
            "",
            "1. **`n_citation_source` vs `in_degree`:** `n_citation_source` reflects AMiner's external/raw count at snapshot time, whereas `in_degree` counts only verified internal edges (`edges/internal/`). Papers heavily cited by external venues or outside-dataset works can have high `n_citation_source` with lower `in_degree`.",
            "2. **`in_degree` vs `pagerank`:** `in_degree` treats every citation equally, whereas `pagerank` assigns higher weight when cited by influential papers with focused reference lists (low `out_degree`), and naturally favors older foundational papers whose citations accumulate across paths. Neither metric is strictly 'better' without downstream task evaluation.",
            "",
        ]
    )
