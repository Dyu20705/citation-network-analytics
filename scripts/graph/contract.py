"""Danh sách cột bắt buộc của các bảng nút, cạnh nội bộ và tham chiếu chưa phân giải theo Graph Contract v1.0.0."""

NODE_REQUIRED_COLUMNS = (
    "paper_id",
    "title",
    "authors",
    "venue",
    "year",
    "n_citation_source",
    "abstract",
    "metadata_quality_flags",
    "extra_fields_json",
)

EDGE_REQUIRED_COLUMNS = (
    "citing_paper_id",
    "cited_paper_id",
)

UNRESOLVED_REQUIRED_COLUMNS = ("paper_id", "reference_id")
