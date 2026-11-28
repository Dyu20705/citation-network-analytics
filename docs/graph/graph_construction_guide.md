# Hướng dẫn cho Người 3 — Nhận dữ liệu và Xây dựng Citation Graph

Tài liệu này tóm tắt các quyết định graph-facing đã xác nhận cho Data Contract `1.0.0`; không thay thế toàn bộ Data Contract. `docs/data/data-contract-v1.md` hiện chưa có trong repository. Tài liệu này cũng không xác nhận DE-07 đã hoàn tất handoff và không xác nhận dữ liệu `v1/` là canonical.

## 1. Điều kiện trước khi chạy (CG-01)

Chỉ bắt đầu graph run khi DE-07 cung cấp manifest handoff có thể kiểm tra:

- `data_contract_version` là `1.0.0`.
- `processing_status` là `SUCCESS`.
- `reference_direction_status` là `RESOLVED`.
- `reference_direction_convention` là `citing_paper_id -> cited_paper_id`.
- `output_files` khai báo `papers_clean.jsonl`, `citation_edges_internal.jsonl` và `reference_targets_unresolved.jsonl`, cùng đường dẫn, kích thước, SHA-256 và record count cần thiết để xác minh từng file.
- Ba JSONL là UTF-8, không BOM, dùng LF (không CRLF); node và edge records có đầy đủ key và đúng kiểu dữ liệu.

Đối chiếu checksum, byte size và record count với manifest trước khi đọc bằng Spark. Nếu thiếu file/entry, không khớp metadata, sai schema/encoding, hoặc manifest không có trạng thái/chiều cạnh được yêu cầu thì đánh dấu `BLOCKED`; không sửa input để vượt qua kiểm tra. Nếu quality report thuộc handoff, kiểm tra trạng thái chất lượng do DE-07 công bố và báo mọi sai lệch cho upstream owner.

## 2. Resolve input paths từ manifest

Không suy ra đường dẫn từ tên thư mục, không tự chọn một file có tên gần giống. Dùng `output_files` trong manifest để resolve vị trí thực tế của:

1. `papers_clean.jsonl` — node records.
2. `citation_edges_internal.jsonl` — candidate directed edges.
3. `reference_targets_unresolved.jsonl` — audit-only targets.

Unresolved-reference entry phải mang đúng tên canonical `reference_targets_unresolved.jsonl`; nếu entry hoặc file thiếu, preflight phải block. `citation_edges_external.jsonl` và `reference_pairs_external_unresolved.jsonl` là tên legacy, không phải alias hợp lệ nếu chưa có migration rule được phê duyệt. Không đưa unresolved targets vào node set hoặc internal edge set.

Khi chuyển file lên HDFS, giữ nguyên bytes và đối chiếu checksum sau khi chuyển. Dùng các đường dẫn do manifest khai báo; không di chuyển hay ghi đè input DE-07.

## 3. Đọc bằng explicit Spark schemas

Không dùng `inferSchema` và không dùng `.collect()` để tải toàn bộ graph lên driver. Dùng schema trong graph implementation, đồng thời đọc từ ba đường dẫn đã resolve ở bước trước:

```python
from scripts.graph.schemas import EDGE_SCHEMA, NODE_SCHEMA

nodes_df = (
    spark.read.schema(NODE_SCHEMA)
    .option("mode", "FAILFAST")
    .json(nodes_path)
)
edges_df = (
    spark.read.schema(EDGE_SCHEMA)
    .option("mode", "FAILFAST")
    .json(edges_path)
)
```

Node contract gồm `paper_id`, `title`, `authors`, `venue`, `year`, `n_citation_source`, `abstract`, `metadata_quality_flags` và `extra_fields_json`. `authors` có thể null; nếu không null phải là array of strings. `extra_fields_json` là key bắt buộc, giá trị có thể null. Edge có `citing_paper_id` và `cited_paper_id`; hướng luôn là `citing_paper_id -> cited_paper_id`. Unresolved targets chỉ được kiểm tra/audit, không đọc thành graph edges.

Explicit schema không thay thế schema preflight: phải phát hiện key thiếu trước khi Spark có thể biểu diễn field đó thành null.

## 4. Preflight và graph invariants

Ghi kết quả vào `reports/input_validation.json` và `reports/graph_validation.json`. Trước Spark read, kiểm tra JSONL theo kiểu streaming: UTF-8 nghiêm ngặt, không BOM, LF-only, JSON hợp lệ, các key bắt buộc hiện diện và kiểu field đúng. Không nạp toàn bộ file vào RAM.

Trước khi publish, structural validation phải xác nhận:

1. Node `paper_id` không null/rỗng và duy nhất.
2. Edge endpoints không null/rỗng.
3. Không có self-loop.
4. Không có duplicate directed edge.
5. Cả hai endpoint của mọi internal edge tồn tại trong node set.
6. Số lượng records khớp manifest.
7. Unresolved target không được tạo thành node hoặc internal edge.

Duplicate edges, self-loops, dangling endpoints, schema/format errors hoặc sai counts làm run `FAILED`/`BLOCKED`. Không âm thầm loại, deduplicate, sửa hoặc đảo chiều dữ liệu.

## 5. Output, báo cáo và publish

Tách staging, successful runs và failed diagnostics:

- Trước khi khởi tạo Spark, pipeline tạo `run_id` theo dạng `YYYYMMDDTHHMMSSZ-<full_git_sha>-<uuid4>`: timestamp UTC, Git SHA đầy đủ của commit hiện tại và UUID4. Nếu không xác minh được Git SHA hợp lệ, không bắt đầu run; SHA này cũng phải được ghi vào `code_revision` và khớp phần SHA trong `run_id` để được publish.
- Graph output root không được trùng, nằm bên trong hoặc chứa input root khai báo qua source manifest. Pipeline chuẩn hóa local/HDFS paths trước khi so sánh; nếu overlap, run bị `BLOCKED` trước khi ghi graph outputs.
- Candidate outputs và reports chỉ ghi vào `graph/v1/_staging/run_id=<unique-id>/`.
- Chỉ publish khi input preflight và toàn bộ graph invariants đạt; publish staging thành một run bất biến với ID duy nhất.
- `graph_manifest.json` trong `graph/v1/runs/` là manifest của graph đã publish thành công. Pipeline có thể ghi `graph_manifest.json` chẩn đoán cho run `BLOCKED` hoặc `FAILED`; các diagnostics này được chuyển cùng run vào `graph/v1/failed/` và không chứng minh rằng một graph hợp lệ đã được publish.
- Không ghi đè successful run. Lỗi hoặc blocker được lưu trong `graph/v1/failed/`, không xuất hiện trong `graph/v1/runs/`.

Graph output gồm `nodes/`, `edges/internal/`, `reports/input_validation.json`, `reports/graph_validation.json`, `reports/graph_stats.json` và `manifest/graph_manifest.json`. Manifest graph ghi lại source manifest identity và đường dẫn đã resolve cho nodes, internal edges, unresolved targets cùng output paths.

`graph_stats.json` chỉ chứa counts, density và validation counters. Với graph đã validation thành công có ít hơn hai node, density là `0.0`; nếu validation thất bại, density là `null`. Không tính degree, degree distribution, PageRank hoặc HITS. Không tạo adjacency matrix và không gom graph lên driver.

## 6. Trạng thái handoff

Các quy tắc direction/schema/filename nêu trên là quyết định contract đã xác nhận; chúng không chứng minh DE-07 đã bàn giao dữ liệu. Readiness record và manifest hiện có cách diễn giải canonical/exploratory không thống nhất. Project Lead và DE-07 cần reconcile status, phát hành/khẳng định manifest phù hợp, và xác minh đúng schema cùng canonical unresolved file trước official graph run. Không mặc định `v1/` là canonical.
