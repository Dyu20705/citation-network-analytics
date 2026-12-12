# docs/data/

[← Trung tâm tài liệu](../README.md)

**Chức năng:** tài liệu hóa nguồn gốc bộ dữ liệu AMiner DBLP-Citation-network V10, schema bài báo chuẩn (canonical), quy tắc chuẩn hóa và cách chạy pipeline kỹ thuật dữ liệu (Stage A).

**Tài liệu chính:**
- [data-contract-v1.md](data-contract-v1.md): **Canonical Data Contract v1.0.0** (đã phê duyệt), nguồn chân lý về `PaperRecord`, ngữ nghĩa thiếu/null/rỗng, vùng cách ly (`quarantine`) và chiều trích dẫn (`citing_paper_id -> cited_paper_id`).
- [processing_usage.md](processing_usage.md): hướng dẫn CLI, cờ tham số, bố cục đầu ra và cách chạy `scripts/prepare_graph_data.py`.
- [provenance.md](provenance.md): nguồn tải, siêu dữ liệu gói lưu trữ, checksum SHA-256 và giới hạn bằng chứng.
- [extraction_log.md](extraction_log.md): nhật ký giải nén và kiểm kê 4 tệp JSONL gốc.
- [data-contract-proposal-v1.md](data-contract-proposal-v1.md): đề xuất thiết kế lịch sử trước khi phê duyệt, không còn hiệu lực thay thế contract chính thức.

**Trạng thái:** Data Contract v1.0.0 đã được phê duyệt và xác minh trên toàn bộ bộ dữ liệu cloud (`3,079,007` bài báo, `25,166,994` cạnh nội bộ, `0` bản ghi lỗi); dữ liệu lớn nằm ngoài Git và luôn được đối soát bằng `manifest.json` cùng checksum SHA-256. Không tự ý sửa contract đã phê duyệt để khớp với mã nguồn chưa được thông qua.
