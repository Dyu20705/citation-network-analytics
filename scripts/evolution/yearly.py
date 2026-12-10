"""Tổng hợp phân tán các chỉ số theo nhóm năm xuất bản (publication cohort), lấy siêu dữ liệu chuẩn làm bảng gốc (left side)."""

from pyspark.sql import DataFrame, Window, functions as F

METRICS = ("n_citation_source", "in_degree", "out_degree", "pagerank")
RANK_METRICS = ("in_degree", "pagerank", "n_citation_source")
SORT_METRICS = ("pagerank", "in_degree", "n_citation_source", "year_in_degree_pct")


def valid_year():
    return (
        F.col("year").between(1800, 2030)
        & ~F.array_contains(F.col("metadata_quality_flags"), "OUT_OF_RANGE_YEAR")
    )


def require_unique_ids(frame: DataFrame, label: str) -> None:
    if frame.filter(F.col("paper_id").isNull() | (F.trim("paper_id") == "")).limit(1).count():
        raise ValueError(f"{label}: null or blank paper_id")
    if frame.groupBy("paper_id").count().filter("count > 1").limit(1).count():
        raise ValueError(f"{label}: duplicate paper_id")


def join_metadata(nodes: DataFrame, metrics: DataFrame, communities=None) -> DataFrame:
    """Ghép left-join siêu dữ liệu nút chuẩn với bảng chỉ số đồ thị và cộng đồng (tùy chọn), kiểm chặt tính duy nhất và miền giá trị."""
    require_unique_ids(nodes, "nodes")
    require_unique_ids(metrics, "paper_metrics")
    if nodes.filter(F.col("metadata_quality_flags").isNull()).limit(1).count():
        raise ValueError("nodes: metadata_quality_flags must not be null")
    invalid = (
        F.col("in_degree").isNull() | (F.col("in_degree") < 0)
        | F.col("out_degree").isNull() | (F.col("out_degree") < 0)
        | F.col("pagerank").isNull() | F.isnan("pagerank")
        | (F.col("pagerank") < 0) | (F.col("pagerank") == float("inf"))
    )
    if metrics.filter(invalid).limit(1).count():
        raise ValueError("paper_metrics: invalid/null degree or PageRank")
    if metrics.join(nodes.select("paper_id"), "paper_id", "left_anti").limit(1).count():
        raise ValueError("paper_metrics: paper_id absent from canonical nodes")
    selected = metrics.select("paper_id", "in_degree", "out_degree", "pagerank").withColumn(
        "_metric_present", F.lit(True)
    )
    joined = nodes.join(selected, "paper_id", "left")
    if communities is not None:
        require_unique_ids(communities, "communities")
        if communities.filter(
            F.col("community_id").isNull() | (F.trim("community_id") == "")
        ).limit(1).count():
            raise ValueError("communities: null or blank community_id")
        if communities.join(
            nodes.select("paper_id"), "paper_id", "left_anti"
        ).limit(1).count():
            raise ValueError("communities: paper_id absent from canonical nodes")
        joined = joined.join(communities.select("paper_id", "community_id"), "paper_id", "left")
    else:
        joined = joined.withColumn("community_id", F.lit(None).cast("string"))
    return joined


def compute_data_coverage(joined: DataFrame) -> dict:
    expressions = [
        F.count("*").alias("paper_count"),
        F.sum(F.col("year").isNull().cast("long")).alias("missing_year_count"),
        F.sum((F.col("year").isNotNull() & ~valid_year()).cast("long")).alias("out_of_range_year_count"),
        F.sum(valid_year().cast("long")).alias("valid_year_count"),
        F.sum(F.col("_metric_present").isNull().cast("long")).alias("missing_metric_count"),
    ]
    for name in ("title", "abstract", "venue"):
        expressions.extend([
            F.sum(F.col(name).isNull().cast("long")).alias(f"{name}_null_count"),
            F.sum((F.col(name).isNotNull() & (F.trim(name) == "")).cast("long")).alias(f"{name}_empty_count"),
            F.sum((F.col(name).isNotNull() & (F.trim(name) != "")).cast("long")).alias(f"{name}_present_count"),
        ])
    for name in METRICS:
        expressions.append(F.count(name).alias(f"{name}_valid_count"))
    row = joined.agg(*expressions).first().asDict()
    return {key: int(value or 0) for key, value in row.items()}


def compute_cohort_paper_ranks(papers: DataFrame) -> DataFrame:
    result = papers
    for metric in RANK_METRICS:
        window = Window.partitionBy("year").orderBy(F.col(metric).asc())
        cohort = Window.partitionBy("year")
        ranks = papers.filter(F.col(metric).isNotNull()).select(
            "paper_id",
            F.when(F.count("*").over(cohort) == 1, F.lit(1.0))
            .otherwise(F.percent_rank().over(window)).alias(f"year_{metric}_pct"),
        )
        result = result.join(ranks, "paper_id", "left")
    return result


def compute_yearly_metrics(scoped: DataFrame, accuracy: int = 10000) -> DataFrame:
    expressions = [
        F.count("*").alias("paper_count"),
        F.sum(F.col("text_present").cast("long")).alias("text_paper_count"),
        F.sum(F.col("title_present").cast("long")).alias("title_present_count"),
        F.sum(F.col("abstract_present").cast("long")).alias("abstract_present_count"),
        F.sum(F.col("_metric_present").isNull().cast("long")).alias("missing_metric_count"),
        F.sum(F.when((F.col("in_degree") == 0) & (F.col("out_degree") == 0), 1).otherwise(0)).alias("isolated_count"),
    ]
    for name in METRICS:
        expressions.extend([
            F.count(name).alias(f"{name}_valid_count"),
            F.sum(name).alias(f"{name}_sum"),
            F.avg(name).alias(f"{name}_mean"),
            F.percentile_approx(name, 0.5, accuracy).alias(f"{name}_median"),
            F.percentile_approx(name, 0.9, accuracy).alias(f"{name}_p90"),
            F.max(name).alias(f"{name}_max"),
        ])
    result = scoped.groupBy("year", "scope_kind", "scope_value").agg(*expressions)
    return result.withColumn(
        "isolated_ratio", F.when(F.col("in_degree_valid_count") > 0,
                                 F.col("isolated_count") / F.col("in_degree_valid_count"))
    ).withColumn("null_citation_count", F.col("paper_count") - F.col("n_citation_source_valid_count"))


def compute_top_papers(scoped: DataFrame, top_k: int) -> DataFrame:
    columns = [
        "paper_id", "title", "year", "venue", "n_citation_source", "in_degree",
        "out_degree", "pagerank", "year_in_degree_pct", "year_pagerank_pct",
        "year_n_citation_source_pct", "community_id", "scope_kind", "scope_value",
    ]
    outputs = []
    for metric in SORT_METRICS:
        window = Window.partitionBy("year", "scope_kind", "scope_value").orderBy(
            F.col(metric).desc(), F.col("paper_id").asc()
        )
        outputs.append(
            scoped.filter(F.col(metric).isNotNull()).select(*columns)
            .withColumn("rank_in_scope", F.row_number().over(window))
            .filter(F.col("rank_in_scope") <= top_k)
            .withColumn("ranking_metric", F.lit(metric))
        )
    result = outputs[0]
    for output in outputs[1:]:
        result = result.unionByName(output)
    return result
