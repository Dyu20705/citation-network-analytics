"""Định nghĩa schema Spark tường minh cho nút, cạnh trích dẫn có hướng và tham chiếu chưa phân giải."""

from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

GRAPH_CONTRACT_VERSION = "1.0.0"
DATA_CONTRACT_VERSION = "1.0.0"

NODE_SCHEMA = StructType(
    [
        StructField("paper_id", StringType(), nullable=False),
        StructField("title", StringType(), nullable=True),
        StructField(
            "authors",
            ArrayType(StringType(), containsNull=False),
            nullable=True,
        ),
        StructField("venue", StringType(), nullable=True),
        StructField("year", IntegerType(), nullable=True),
        StructField("n_citation_source", IntegerType(), nullable=True),
        StructField("abstract", StringType(), nullable=True),
        StructField(
            "metadata_quality_flags",
            ArrayType(StringType(), containsNull=False),
            nullable=False,
        ),
        StructField("extra_fields_json", StringType(), nullable=True),
    ]
)

# Chiều trích dẫn đã được phê duyệt theo Data Contract v1.0.0: citing_paper_id -> cited_paper_id.
EDGE_SCHEMA = StructType(
    [
        StructField("citing_paper_id", StringType(), nullable=False),
        StructField("cited_paper_id", StringType(), nullable=False),
    ]
)

UNRESOLVED_SCHEMA = StructType(
    [
        StructField("paper_id", StringType(), nullable=False),
        StructField("reference_id", StringType(), nullable=False),
    ]
)

def get_node_schema() -> StructType:
    """Trả về schema tường minh cho bảng nút chuẩn của đồ thị."""
    return NODE_SCHEMA


def get_edge_schema() -> StructType:
    """Trả về schema tường minh cho bảng cạnh trích dẫn có hướng."""
    return EDGE_SCHEMA
