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
- `--contract-direction`: Với Data Contract `1.0.0`, chiều đã xác nhận và khóa là `paper_to_ref`, ánh xạ thành `citing_paper_id -> cited_paper_id`. Nếu bỏ trống, script ghi `reference_direction_status=UNRESOLVED`.
- `--data-contract-version`: Phiên bản Data Contract (ví dụ `1.0.0`).

## 4. Cấu trúc Output

Script ghi vào staging directory và chỉ publish sang `--output-dir` khi mọi bước xử lý và invariants của processor thành công:

- `papers_clean.jsonl`: Canonical paper node records (UTF-8, không BOM, LF `\n`, có đầy đủ `extra_fields_json: string | null`).
- `citation_edges_internal.jsonl` (khi bật `--contract-direction paper_to_ref`) hoặc `reference_pairs_internal_unoriented.jsonl` (khi bỏ trống direction): Các cạnh/cặp internal đã deduplicate.
- `reference_targets_unresolved.jsonl`: Các cặp `{"paper_id", "reference_id"}` chưa resolve được trong node set (chỉ dùng cho audit).
- `quarantine/records.jsonl`: Các record lỗi JSON, thiếu/sai kiểu `id`, hoặc `DUPLICATE_ID_CONFLICT`.
- `quarantine/reference_entries.jsonl`: Các reference entries lỗi (`INVALID_REFERENCE_ID`, `SELF_REFERENCE`, `DUPLICATE_REFERENCE`, `INVALID_REFERENCES_TYPE`).
- `reports/data_quality/quality_summary.json`: Thống kê đầy đủ các bộ đếm, `metadata_quality_flags_counts`, `year_stats`, `n_citation_stats`, và `invariants_check`.
- `reports/reference_direction_evidence.json`: Báo cáo bằng chứng thống kê (`n_citation` vs `len(references)` và thứ tự `year`).
- `logs/processing.log`: Nhật ký chạy pipeline.
- `manifest.json` & `README_HANDOFF.md`: Metadata, SHA-256, byte sizes, record counts, trạng thái chiều cạnh.

Bộ dữ liệu canonical `v1.0.0` đã được xuất và xác minh tại `data/processed/aminer_dblp_v10/v2/` (bản `v1/` được giữ nguyên làm dữ liệu chạy thăm dò trước khi chốt contract). Data Contract v1.0.0 được quy định tại [`data-contract-v1.md`](data-contract-v1.md).

## 5. Chạy Unit Tests

```bash
pytest -v tests/test_prepare_graph_data.py
```
