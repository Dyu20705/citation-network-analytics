# scripts/aminer_v10/

**Chức năng:** xử lý AMiner DBLP-Citation-network V10 theo hướng streaming, hạn chế RAM và giữ audit trail cho record lỗi.

**Thành phần:** pipeline.py điều phối input, SQLite-backed indexing, staging/publish, quality reports và manifest; normalizer.py chuẩn hóa paper records và reference entries; sqlite_index.py cung cấp disk-backed index. CLI nằm ở [scripts/prepare_graph_data.py](../prepare_graph_data.py).

**Trạng thái:** module đã được triển khai cho canonical Data Contract v1.0.0. Output được báo cáo gồm papers_clean.jsonl, citation_edges_internal.jsonl, reference_targets_unresolved.jsonl, quarantine, quality reports và manifest. Full run cần raw JSONL đúng phiên bản; dữ liệu lớn không nằm trong Git.

Giữ streaming semantics; không âm thầm loại malformed records hoặc conflicting duplicate IDs. Citation direction phải là citing_paper_id → cited_paper_id.
