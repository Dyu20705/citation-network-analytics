# Kiểm tra đầu vào V2

Lượt kiểm tra V2 dùng manifest của DE-07 và [Data Contract 1.0.0 đã duyệt](../data/data-contract-v1.md). Dữ liệu là AMiner DBLP-Citation V10. Chiều đã duyệt là `citing_paper_id → cited_paper_id`.

| Tập dữ liệu | Bản ghi theo handoff | Vai trò |
|---|---:|---|
| `papers_clean.jsonl` | 3.079.007 | Paper có khóa `paper_id` |
| `citation_edges_internal.jsonl` | 25.166.994 | Cạnh nội bộ có hai endpoint dạng chuỗi |
| `reference_targets_unresolved.jsonl` | 0 | Nhật ký kiểm toán target chưa phân giải |

Preflight kiểm tra phiên bản và trạng thái manifest, đường dẫn các file, dung lượng, SHA-256, số dòng, UTF-8 và schema JSONL từng dòng. File unresolved rỗng hợp lệ vì manifest khai báo `0` bản ghi và checksum tương ứng. Spark đối chiếu lại số node và cạnh đã đọc sau preflight.

Lượt đủ điều kiện có `readiness_status` là `READY` hoặc `READY_WITH_WARNINGS`. Lượt `BLOCKED` giữ lý do trong `input_validation.json` nếu đã tạo được khu vực chẩn đoán. Xem bản ghi thực tế và checksum trong [báo cáo đầu vào V2](../../reports/graph/input_validation.json).
