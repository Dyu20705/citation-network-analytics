"""Khớp từ vựng theo phiên bản từ điển và tính xu hướng tần suất xuất hiện theo năm mà không cần thư viện NLP ngoài."""

import re

from pyspark.sql import DataFrame, functions as F

LEXICON_VERSION = "1.0.0"
STOP_WORDS = tuple(sorted(set("""
a an and are as at be been being by can could did do does for from had has have
how if in into is it its may more most new not of on or our paper proposed results
study such than that the their these this those through to under using use used
via was we were what when where which while who will with within without would
approach based method methods model models research system systems also both
""".split())))
TOPICS = {
    "Machine Learning & AI": ("machine learning", "deep learning", "neural network", "neural networks", "support vector", "random forest", "genetic algorithm", "artificial intelligence"),
    "Computer Vision": ("computer vision", "image processing", "image recognition", "object detection"),
    "Distributed Systems & Big Data": ("distributed computing", "distributed system", "big data", "mapreduce", "cloud computing", "peer to peer"),
    "Databases & Information Retrieval": ("database", "databases", "information retrieval", "query processing", "data mining"),
    "Networks & Security": ("wireless sensor", "wireless network", "network security", "cryptography", "intrusion detection"),
    "Algorithms & Theory": ("graph algorithm", "computational complexity", "approximation algorithm"),
    "Software Engineering": ("software engineering", "software testing", "program analysis"),
}
PHRASES = tuple(sorted({term for terms in TOPICS.values() for term in terms}))


def _matches(phrase):
    return F.col("_normalized_text").rlike(r"(^| )" + re.escape(phrase) + r"( |$)")


def prepare_text(papers: DataFrame) -> DataFrame:
    normalized = F.trim(F.regexp_replace(
        F.lower(F.concat_ws(" ", F.col("title"), F.col("abstract"))), "[^a-z0-9]+", " "
    ))
    result = papers.withColumn("_normalized_text", normalized)
    tokens = F.filter(F.split(F.col("_normalized_text"), " "), lambda token:
        (F.length(token) >= 2) & token.rlike("[a-z]") & ~token.isin(*STOP_WORDS))
    phrase_tokens = F.filter(F.array(*[
        F.when(_matches(phrase), F.lit(phrase)) for phrase in PHRASES
    ]), lambda value: value.isNotNull())
    topic_values = F.filter(F.array(*[
        F.when(F.exists(F.array(*[_matches(term) for term in terms]), lambda value: value), F.lit(topic))
        for topic, terms in TOPICS.items()
    ]), lambda value: value.isNotNull())
    return result.withColumn("terms", F.array_distinct(F.concat(tokens, phrase_tokens))).withColumn(
        "topics", F.array_distinct(topic_values)
    ).withColumn("text_present", F.col("_normalized_text") != "").withColumn(
        "title_present", F.col("title").isNotNull() & (F.trim("title") != "")
    ).withColumn("abstract_present", F.col("abstract").isNotNull() & (F.trim("abstract") != ""))


def select_vocabulary(papers: DataFrame, min_papers: int, min_years: int, max_terms: int):
    occurrences = papers.select("paper_id", "year", F.explode("terms").alias("term"))
    supported = occurrences.groupBy("term").agg(
        F.count("*").alias("corpus_paper_freq"), F.countDistinct("year").alias("active_years")
    ).filter((F.col("corpus_paper_freq") >= min_papers) & (F.col("active_years") >= min_years))
    vocabulary = supported.orderBy(F.desc("corpus_paper_freq"), F.asc("term")).limit(max_terms)
    return occurrences, supported, vocabulary


def build_scoped_papers(papers: DataFrame, occurrences: DataFrame, vocabulary: DataFrame):
    """Mở rộng bảng bài báo theo 3 phạm vi (`all`, `topic`, `term`) trước khi tổng hợp."""
    # Không nhân bản trường abstract hay mảng token cho mỗi lần khớp thuật ngữ để tránh bùng nổ bộ nhớ shuffle;
    # chỉ giữ lại các cột cần thiết cho thống kê cohort và danh sách bài báo đại diện.
    unused = ("terms", "topics", "_normalized_text", "abstract", "authors", "extra_fields_json", "metadata_quality_flags")
    base = papers.drop(*unused)
    all_rows = base.withColumn("scope_kind", F.lit("all")).withColumn("scope_value", F.lit(""))
    topic_memberships = papers.select("paper_id", F.explode("topics").alias("scope_value"))
    topics = base.join(topic_memberships, "paper_id").withColumn("scope_kind", F.lit("topic"))
    memberships = occurrences.join(F.broadcast(vocabulary.select("term")), "term", "inner").select(
        "paper_id", F.col("term").alias("scope_value")
    )
    terms = base.join(memberships, "paper_id").withColumn("scope_kind", F.lit("term"))
    return all_rows.unionByName(topics).unionByName(terms)


def compute_frequency_series(scoped: DataFrame, papers: DataFrame, vocabulary: DataFrame):
    bounds = papers.agg(F.min("year").alias("lo"), F.max("year").alias("hi")).first()
    years = papers.sparkSession.range(bounds.lo, bounds.hi + 1).select(F.col("id").cast("int").alias("year"))
    denominators = papers.groupBy("year").agg(
        F.sum(F.col("text_present").cast("long")).alias("year_text_paper_count")
    )
    years = years.join(denominators, "year", "left").fillna(0, ["year_text_paper_count"])
    term_keys = vocabulary.select(F.lit("term").alias("scope_kind"), F.col("term").alias("scope_value"))
    topic_keys = scoped.filter("scope_kind = 'topic'").select("scope_kind", "scope_value").distinct()
    keys = term_keys.unionByName(topic_keys)
    counts = scoped.filter("scope_kind != 'all'").groupBy("year", "scope_kind", "scope_value").agg(
        F.count("*").alias("paper_freq"), F.avg("in_degree").alias("mean_in_degree"),
        F.sum("in_degree").alias("total_in_degree"), F.avg("pagerank").alias("mean_pagerank"),
    )
    dense = years.crossJoin(F.broadcast(keys)).join(counts, ["year", "scope_kind", "scope_value"], "left")
    dense = dense.fillna(0, ["paper_freq"]).withColumn(
        "relative_freq", F.when(F.col("year_text_paper_count") > 0,
                                F.col("paper_freq") / F.col("year_text_paper_count"))
    )
    return dense, (int(bounds.lo), int(bounds.hi))


def classify_term_trends(series: DataFrame, split_year: int, min_late_papers: int,
                         rising_ratio: float = 1.5, declining_ratio: float = 2 / 3):
    early = F.col("year") <= split_year
    late = F.col("year") > split_year
    usable = F.col("relative_freq").isNotNull()
    terms = series.filter("scope_kind = 'term'").groupBy("scope_value").agg(
        F.sum("paper_freq").alias("corpus_paper_freq"),
        F.min(F.when(F.col("paper_freq") > 0, F.col("year"))).alias("first_observed_year"),
        F.sum(F.when(early, F.col("paper_freq")).otherwise(0)).alias("early_paper_freq"),
        F.sum(F.when(late, F.col("paper_freq")).otherwise(0)).alias("late_paper_freq"),
        F.sum(F.when(early, F.col("year_text_paper_count")).otherwise(0)).alias("early_text_count"),
        F.sum(F.when(late, F.col("year_text_paper_count")).otherwise(0)).alias("late_text_count"),
        F.count(F.when(usable, 1)).alias("observed_text_years"),
        F.covar_pop(F.when(usable, F.col("year")), F.col("relative_freq")).alias("_cov"),
        F.var_pop(F.when(usable, F.col("year"))).alias("_var"),
    ).withColumn("early_relative_freq", F.when(F.col("early_text_count") > 0,
                                             F.col("early_paper_freq") / F.col("early_text_count")))
    terms = terms.withColumn("late_relative_freq", F.when(F.col("late_text_count") > 0,
                                                         F.col("late_paper_freq") / F.col("late_text_count")))
    terms = terms.withColumn("slope", F.when(F.col("_var") > 0, F.col("_cov") / F.col("_var")))
    terms = terms.withColumn("late_early_ratio", F.when(F.col("early_relative_freq") > 0,
                                                       F.col("late_relative_freq") / F.col("early_relative_freq")))
    comparable = (F.col("early_text_count") > 0) & (F.col("late_text_count") > 0) & (F.col("observed_text_years") >= 2)
    return terms.withColumn("trend_group",
        F.when(~comparable, "insufficient_data")
        .when((F.col("early_paper_freq") == 0) & (F.col("late_paper_freq") >= min_late_papers), "emerging")
        .when((F.col("slope") > 0) & (F.col("late_early_ratio") >= rising_ratio), "rising")
        .when((F.col("slope") < 0) & (F.col("late_early_ratio") <= declining_ratio), "declining")
        .otherwise("stable_mixed")
    ).withColumnRenamed("scope_value", "term").drop("_cov", "_var")
