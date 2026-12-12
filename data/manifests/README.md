# data/manifests/

**Chức năng:** lưu siêu dữ liệu gọn nhẹ để định danh bộ dữ liệu nguồn và xác minh tính toàn vẹn của gói dữ liệu thô mà không commit chính tệp dữ liệu nhiều GB lên Git.

**Nội dung hiện tại:**
- `aminer_dblp_v10_manifest.json`: tên bộ dữ liệu, phiên bản, nguồn tải, thời điểm tải, kích thước, checksum và ghi chú sử dụng.
- `aminer_dblp_v10.sha256`: mã băm SHA-256 của tệp lưu trữ gốc `dblp.v10.zip`.
- `extracted_files.csv`: danh mục các tệp JSONL sau giải nén (`dblp-ref-0.json` đến `dblp-ref-3.json`) cùng siêu dữ liệu kiểm kê (xem thêm [docs/data/extraction_log.md](../../docs/data/extraction_log.md)).

**Lưu ý:** manifest trong thư mục này định danh gói dữ liệu thô ban đầu, **không** thay thế cho `manifest.json` do pipeline Stage A (`scripts/prepare_graph_data.py`) sinh ra để bàn giao cho Stage B. Khi thay đổi phiên bản bộ dữ liệu, luôn cập nhật manifest và checksum từ tệp thực tế và bảo toàn lịch sử truy vết.
