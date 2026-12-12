# reports/graph/

**Chức năng:** lưu bằng chứng thực thi, kết quả kiểm định và artifact của giai đoạn xây dựng đồ thị (Stage B — Graph Construction).

**Nội dung:**
- `cg_epic_report.md`: tổng kết công việc xây dựng đồ thị.
- `spark_execution_report.md`: báo cáo chi tiết các bài kiểm thử, lượt chạy hiện thực hóa toàn bộ dữ liệu V2, khả năng tái lập và giới hạn môi trường.
- Các tệp JSON (`graph_manifest.json`, `graph_stats.json`, `graph_validation.json`, `input_validation.json`, `reproduction.json`, `spark_materialization_summary.json`, `spark_materialization_rerun.json`): ảnh chụp manifest, thống kê và kiểm định.
- [figures/](figures/README.md): biểu đồ minh họa được nhúng trong báo cáo đồ thị.

**Trạng thái:** báo cáo lịch sử trên WSL/Spark/HDFS và ảnh chụp thực thi cloud ([results/cloud_snapshot_20261210/stage_b_graph_stats.json](../../results/cloud_snapshot_20261210/stage_b_graph_stats.json)) đều xác nhận cùng quy mô đồ thị **3,079,007 nút** và **25,166,994 cạnh nội bộ** (`PASS`, `0` lỗi). Mọi lượt chạy mới phải lưu kèm `run_id`, source manifest, `code_revision`, checksum và log tương ứng.
