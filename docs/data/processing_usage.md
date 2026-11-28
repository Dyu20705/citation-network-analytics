# Hướng dẫn sử dụng Script xử lý AMiner DBLP V10

Tài liệu này hướng dẫn chạy script [`prepare_graph_data.py`](../../scripts/prepare_graph_data.py) để xử lý AMiner DBLP-Citation-network V10 theo chế độ streaming với SQLite disk-backed index. Các file do script tạo ra không tự động trở thành DE-07 canonical handoff; cần kiểm tra manifest, schema, và trạng thái bàn giao trước khi dùng cho graph run.

## 1. Yêu cầu môi trường

- Python 3.11+ (chỉ sử dụng thư viện chuẩn của Python: `json`, `sqlite3`, `hashlib`, `argparse`, `pathlib`, `logging`, `collections`).
- Không cần cài đặt thêm thư viện bên ngoài để chạy script xử lý.
- `pytest` (chỉ cần nếu muốn chạy unit tests).

## 2. Chạy trên full dataset

Lưu ý: kiểm tra đúng đường dẫn thư mục chứa `dblp-ref-*.json` trên máy trước khi chạy (ví dụ `data/raw/dblp.v10/dblp-ref` hoặc `data/raw/aminer_dblp_v10/extracted/dblp-ref`).

### Linux / macOS

```bash
python3 scripts/prepare_graph_data.py \
  --input-dir data/raw/dblp.v10/dblp-ref \
  --output-dir data/processed/aminer_dblp_v10/NEW_VERSIONED_OUTPUT_DIR
```

### Windows (PowerShell)

```powershell
python scripts/prepare_graph_data.py `
  --input-dir data/raw/dblp.v10/dblp-ref `
  --output-dir data/processed/aminer_dblp_v10/NEW_VERSIONED_OUTPUT_DIR
```

### Chỉ định danh sách file đầu vào trực tiếp

Nếu các file không nằm trong cùng thư mục hoặc có cấu trúc khác:

```bash
python3 scripts/prepare_graph_data.py \
  --input-files path/to/dblp-ref-0.json path/to/dblp-ref-1.json path/to/dblp-ref-2.json path/to/dblp-ref-3.json \
  --output-dir data/processed/aminer_dblp_v10/NEW_VERSIONED_OUTPUT_DIR
```

## 3. Các tùy chọn CLI chính

- `--input-dir`: Thư mục chứa các file `dblp-ref-*.json` (tự động phát hiện và sắp xếp theo tên file).
- `--input-files`: Danh sách file JSONL đầu vào cụ thể (ghi đè `--input-dir`).
- `--output-dir`: Thư mục đích xuất kết quả (bắt buộc).
- `--overwrite`: Cho phép ghi đè nếu `--output-dir` đã tồn tại và có dữ liệu. Mặc định script sẽ từ chối ghi đè để bảo vệ dữ liệu đã publish.
- `--progress-interval`: Số dòng vật lý giữa mỗi lần log tiến độ (mặc định `100000`, đặt `0` để tắt).
- `--temp-dir`: Thư mục lưu SQLite index tạm thời (mặc định nằm trong staging directory của `--output-dir`).
- `--contract-direction`: Với Data Contract `1.0.0`, chiều đã xác nhận là `paper_to_ref`, ánh xạ thành `citing_paper_id -> cited_paper_id`. Không dùng `ref_to_paper` cho contract này. Nếu bỏ trống, script ghi `reference_direction_status=UNRESOLVED`. Lưu ý: producer hiện vẫn phát tên legacy `citation_edges_external.jsonl`; file này không thay thế `reference_targets_unresolved.jsonl` trong DE-07 handoff.
- `--data-contract-version`: Phiên bản Data Contract (ví dụ `1.0.0`).

## 4. Cấu trúc Output

Script ghi vào staging directory và chỉ publish sang `--output-dir` khi các bước xử lý và invariants của processor thành công. Điều đó không phải bằng chứng Project Lead/DE-07 đã xác nhận `--output-dir` là canonical:

- `papers_clean.jsonl`: Các paper node records do processor tạo (UTF-8, không BOM, 1 JSON object/dòng). File này chỉ là canonical input sau khi DE-07 xác minh schema, manifest và handoff.
- `reference_pairs_internal_unoriented.jsonl`: Các cặp `{"paper_id", "reference_id"}` có cả hai đầu nằm trong node set của processing run.
- `reference_pairs_external_unresolved.jsonl` (**legacy processor output**): Các cặp `{"paper_id", "reference_id"}` có `reference_id` không nằm trong node set. Không dùng tên này như alias cho `reference_targets_unresolved.jsonl`.
- `quarantine/records.jsonl`: Các record lỗi JSON, thiếu/sai kiểu `id`, hoặc `DUPLICATE_ID_CONFLICT`.
- `quarantine/reference_entries.jsonl`: Các reference entries lỗi (`INVALID_REFERENCE_ID`, `SELF_REFERENCE`, `DUPLICATE_REFERENCE`, `INVALID_REFERENCES_TYPE`).
- `reports/data_quality/quality_summary.json`: Các bộ đếm chất lượng và invariant checks mà phiên bản processor hiện tại ghi ra.
- `reports/reference_direction_evidence.json`: Báo cáo bằng chứng thống kê (`n_citation` vs `len(references)` và thứ tự `year`); không thay thế quyết định direction đã xác nhận hoặc DE-07 handoff.
- `manifest.json`: Metadata, SHA-256, byte sizes, record counts, trạng thái chiều cạnh.

Khi `--contract-direction paper_to_ref` bật, processor hiện cũng ghi `citation_edges_internal.jsonl` và `citation_edges_external.jsonl`. Tên unresolved canonical theo quyết định v1.0.0 là `reference_targets_unresolved.jsonl`; processor output legacy không đáp ứng yêu cầu này. DE-07 phải phát hành đúng file canonical và khai báo đường dẫn thực tế của file trong `manifest.json` trước khi graph preflight có thể chấp nhận handoff. Không tự đổi tên, tạo file rỗng, hoặc sửa manifest để vượt qua gate.

Thay `NEW_VERSIONED_OUTPUT_DIR` bằng một output directory mới đã được thống nhất; không ghi đè hay tự gán trạng thái canonical cho `v1/`. Trước handoff, DE-07 phải xác nhận `papers_clean.jsonl` có đủ các key node của contract, bao gồm `extra_fields_json` (giá trị được phép null). `authors` được phép null; nếu có giá trị thì phải là array of strings. Các JSONL phải là UTF-8, không BOM, dùng LF; các file và record counts phải khớp manifest.

Data Contract v1.0.0 is documented in [`data-contract-v1.md`](data-contract-v1.md). Readiness records and the existing `v1/` manifest still need reconciliation, so a successful processor run does not by itself prove that DE-07 completed a canonical handoff.

## 5. Chạy Unit Tests

```bash
pytest -v tests/test_prepare_graph_data.py
```
