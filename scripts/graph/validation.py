"""Kiểm định phân tán các bất biến cấu trúc của đồ thị trích dẫn có hướng trên Spark."""

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _blank_id_condition(column: str):
    """Khớp các ID không null nhưng chỉ chứa khoảng trắng; mở rộng dải \\x1c-\\x1f để khớp hành vi `str.strip()` của Python trên Java regex."""
    return (
        F.col(column).isNotNull()
        & (
            F.length(
                F.regexp_replace(F.col(column), r"(?U)[\s\x1c-\x1f]", "")
            )
            == 0
        )
    )


def _invalid_id_condition(column: str):
    return F.col(column).isNull() | _blank_id_condition(column)


def _excess_duplicate_count(
    records: DataFrame,
    key_columns: list[str],
) -> int:
    """Đếm số bản ghi trùng dư (loại trừ bản ghi đầu tiên) cho mỗi khóa định danh."""
    duplicate_groups = (
        records
        .groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
    )
    result = duplicate_groups.agg(
        F.coalesce(
            F.sum(F.col("count") - F.lit(1)),
            F.lit(0),
        ).alias("duplicate_count")
    ).first()
    return result["duplicate_count"]


def validate_graph(
    nodes: DataFrame,
    edges: DataFrame,
) -> dict[str, Any]:
    """Kiểm định toàn bộ bất biến đồ thị bằng các phép biến đổi phân tán trên Spark.

    Số lượng trùng lặp chỉ tính phần bản ghi dư vượt quá bản ghi đầu tiên của mỗi
    `paper_id` hoặc cặp cạnh có hướng hợp lệ. Số cạnh lơ lửng (dangling edge) chỉ
    xét các cạnh có đủ hai đầu mút khác null và không rỗng.
    """

    required_node_columns = {"paper_id"}
    required_edge_columns = {
        "citing_paper_id",
        "cited_paper_id",
    }

    missing_nodes = required_node_columns - set(nodes.columns)
    missing_edges = required_edge_columns - set(edges.columns)

    if missing_nodes:
        raise ValueError(
            f"Node DataFrame missing columns: {sorted(missing_nodes)}"
        )

    if missing_edges:
        raise ValueError(
            f"Edge DataFrame missing columns: {sorted(missing_edges)}"
        )

    node_ids = nodes.select("paper_id")
    edge_records = edges.select(
        "citing_paper_id",
        "cited_paper_id",
    )

    null_node_id_count = node_ids.filter(
        F.col("paper_id").isNull()
    ).count()
    empty_node_id_count = node_ids.filter(
        _blank_id_condition("paper_id")
    ).count()

    valid_node_ids = (
        node_ids
        .filter(~_invalid_id_condition("paper_id"))
        .distinct()
    )
    node_count = valid_node_ids.count()
    duplicate_node_count = _excess_duplicate_count(
        node_ids.filter(~_invalid_id_condition("paper_id")),
        ["paper_id"],
    )

    candidate_edge_count = edge_records.count()
    null_endpoint_condition = (
        F.col("citing_paper_id").isNull()
        | F.col("cited_paper_id").isNull()
    )
    null_edge_endpoint_count = edge_records.filter(
        null_endpoint_condition
    ).count()
    empty_edge_endpoint_count = edge_records.filter(
        ~null_endpoint_condition
        & (
            _blank_id_condition("citing_paper_id")
            | _blank_id_condition("cited_paper_id")
        )
    ).count()

    well_formed_edges = edge_records.filter(
        ~_invalid_id_condition("citing_paper_id")
        & ~_invalid_id_condition("cited_paper_id")
    )

    duplicate_edge_count = _excess_duplicate_count(
        well_formed_edges,
        ["citing_paper_id", "cited_paper_id"],
    )
    self_loop_count = well_formed_edges.filter(
        F.col("citing_paper_id") == F.col("cited_paper_id")
    ).count()

    node_ids_for_source = valid_node_ids.select(
        F.col("paper_id").alias("node_id")
    )
    node_ids_for_target = valid_node_ids.select(
        F.col("paper_id").alias("node_id")
    )
    dangling_source_edges = well_formed_edges.join(
        node_ids_for_source,
        well_formed_edges.citing_paper_id == node_ids_for_source.node_id,
        "left_anti",
    )
    dangling_target_edges = well_formed_edges.join(
        node_ids_for_target,
        well_formed_edges.cited_paper_id == node_ids_for_target.node_id,
        "left_anti",
    )
    dangling_source_count = dangling_source_edges.count()
    dangling_target_count = dangling_target_edges.count()

    valid_edge_count = (
        well_formed_edges
        .filter(
            F.col("citing_paper_id")
            != F.col("cited_paper_id")
        )
        .join(
            node_ids_for_source,
            well_formed_edges.citing_paper_id
            == node_ids_for_source.node_id,
            "left_semi",
        )
        .join(
            node_ids_for_target,
            well_formed_edges.cited_paper_id
            == node_ids_for_target.node_id,
            "left_semi",
        )
        .select("citing_paper_id", "cited_paper_id")
        .distinct()
        .count()
    )

    checks = {
        "duplicate_node_count": duplicate_node_count,
        "null_node_id_count": null_node_id_count,
        "empty_node_id_count": empty_node_id_count,
        "null_edge_endpoint_count": null_edge_endpoint_count,
        "empty_edge_endpoint_count": empty_edge_endpoint_count,
        "duplicate_edge_count": duplicate_edge_count,
        "self_loop_count": self_loop_count,
        "dangling_source_count": dangling_source_count,
        "dangling_target_count": dangling_target_count,
    }

    passed = all(count == 0 for count in checks.values())
    return {
        "passed": passed,
        "validation_status": "SUCCESS" if passed else "FAILED",
        "node_count": node_count,
        "candidate_edge_count": candidate_edge_count,
        "valid_edge_count": valid_edge_count,
        "checks": checks,
    }


def validate_unresolved_references(nodes, unresolved):
    """Kiểm tra tính nhất quán của tệp tham chiếu chưa phân giải (chỉ phục vụ đối soát, không nạp vào đồ thị)."""
    node_ids = nodes.select("paper_id")
    return {
        "unresolved_missing_source_count": unresolved.join(
            node_ids, "paper_id", "left_anti"
        ).count(),
        "unresolved_present_target_count": unresolved.join(
            node_ids.select(F.col("paper_id").alias("reference_id")),
            "reference_id",
            "left_semi",
        ).count(),
    }
