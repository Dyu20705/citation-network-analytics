# Hướng dẫn sử dụng Script xử lý AMiner DBLP V10

Tài liệu này hướng dẫn cách chạy script [prepare_graph_data.py](file:///scripts/prepare_graph_data.py) để xử lý dataset AMiner DBLP-Citation-network V10 theo chế độ streaming (giới hạn RAM bằng SQLite disk-backed index) và xuất canonical datasets cho Graph Construction.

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
  --output-dir data/processed/aminer_dblp_v10/v1
```

### Windows (PowerShell)

```powershell
python scripts/prepare_graph_data.py `
  --input-dir data/raw/dblp.v10/dblp-ref `
  --output-dir data/processed/aminer_dblp_v10/v1
```

### Chỉ định danh sách file đầu vào trực tiếp

Nếu các file không nằm trong cùng thư mục hoặc có cấu trúc khác:

```bash
python3 scripts/prepare_graph_data.py \
  --input-files path/to/dblp-ref-0.json path/to/dblp-ref-1.json path/to/dblp-ref-2.json path/to/dblp-ref-3.json \
  --output-dir data/processed/aminer_dblp_v10/v1
```

## 3. Các tùy chọn CLI chính

- `--input-dir`: Thư mục chứa các file `dblp-ref-*.json` (tự động phát hiện và sắp xếp theo tên file).
- `--input-files`: Danh sách file JSONL đầu vào cụ thể (ghi đè `--input-dir`).
- `--output-dir`: Thư mục đích xuất kết quả (bắt buộc).
- `--overwrite`: Cho phép ghi đè nếu `--output-dir` đã tồn tại và có dữ liệu. Mặc định script sẽ từ chối ghi đè để bảo vệ dữ liệu đã publish.
- `--progress-interval`: Số dòng vật lý giữa mỗi lần log tiến độ (mặc định `100000`, đặt `0` để tắt).
- `--temp-dir`: Thư mục lưu SQLite index tạm thời (mặc định nằm trong staging directory của `--output-dir`).
- `--contract-direction`: Sử dụng sau khi DE-04 Data Contract đã được phê duyệt (giá trị chuẩn: `paper_to_ref` cho quy ước `citing_paper_id -> cited_paper_id` theo [data-contract-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md)). Lưu ý: script v1 hiện tại xuất `citation_edges_external.jsonl` và đang chờ cập nhật sang `reference_targets_unresolved.jsonl` trước khi chạy second run. Nếu bỏ trống, `reference_direction_status` được ghi là `UNRESOLVED`.
- `--data-contract-version`: Phiên bản Data Contract (ví dụ `1.0.0`).

## 4. Cấu trúc Output

Script ghi vào staging directory và chỉ publish sang `--output-dir` khi mọi bước và kiểm tra invariants thành công:

- `papers_clean.jsonl`: Canonical paper nodes (UTF-8, không BOM, 1 JSON object/dòng).
- `reference_pairs_internal_unoriented.jsonl`: Các cặp `{"paper_id", "reference_id"}` có cả hai đầu nằm trong canonical node set.
- `reference_pairs_external_unresolved.jsonl`: Các cặp `{"paper_id", "reference_id"}` có `reference_id` không nằm trong canonical node set.
- `quarantine/records.jsonl`: Các record lỗi JSON, thiếu/sai kiểu `id`, hoặc `DUPLICATE_ID_CONFLICT`.
- `quarantine/reference_entries.jsonl`: Các reference entries lỗi (`INVALID_REFERENCE_ID`, `SELF_REFERENCE`, `DUPLICATE_REFERENCE`, `INVALID_REFERENCES_TYPE`).
- `reports/data_quality/quality_summary.json`: Thống kê đầy đủ các bộ đếm và kết quả kiểm tra invariants.
- `reports/reference_direction_evidence.json`: Bằng chứng thống kê (`n_citation` vs `len(references)` và thứ tự `year`) phục vụ phê duyệt DE-04.
- `manifest.json`: Metadata, SHA-256, byte sizes, record counts, trạng thái chiều cạnh.

## 5. Chạy Unit Tests

```bash
pytest -v tests/test_prepare_graph_data.py
```
