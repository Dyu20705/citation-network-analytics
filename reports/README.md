# reports/

**Chức năng:** lưu báo cáo kỹ thuật, quyết định contract và bằng chứng kiểm chứng sinh ra trong quá trình triển khai từng giai đoạn. Các báo cáo là hồ sơ lịch sử gắn với ngữ cảnh lượt chạy cụ thể, không thay thế mã nguồn, bộ kiểm thử hay contract đã phê duyệt.

## Cấu trúc

- [data/](data/README.md): ma trận quyết định Data Contract, kiểm toán lượt chạy đầu và đánh giá sẵn sàng bàn giao chuẩn v1.0.0.
- [graph/](graph/README.md): tổng kết epic đồ thị, báo cáo thực thi Spark, manifest, thống kê, kiểm định và hình minh họa ([figures/](graph/figures/README.md)).
- `analytics/`: báo cáo phân tích đồ thị (`analytics_execution_report.md`, `execution_report.md`, `degree_distribution.json`, `influence_analysis.md`, `ranking_comparison.md`) làm đầu vào trực tiếp cho chế độ Dashboard đọc báo cáo đã commit.
- `evolution/`: phương pháp luận từ vựng/chủ đề (`methodology.md`), bằng chứng kiểm thử dashboard từ báo cáo repository (`repository_dashboard.md`) và giới hạn kiểm chứng (`limitations.md`).

## Lưu ý diễn giải bằng chứng

- Ảnh chụp kết quả chạy cloud hợp nhất mới nhất nằm tại [results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md](../results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md) (đã xác minh Stage A, Stage B và Stage C PageRank `CONVERGED`).
- Không suy rộng kết quả từ môi trường WSL/local thử nghiệm thành trạng thái trực tiếp của cụm EC2/HDFS hiện tại. Mọi số liệu luôn đi kèm báo cáo, manifest hoặc `run_id` tương ứng.
