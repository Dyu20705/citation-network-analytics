# docs/graph/

[← Trung tâm tài liệu](../README.md)

**Chức năng:** đặc tả và runbook cho giai đoạn xây dựng đồ thị trích dẫn có hướng (Stage B) bằng PySpark/HDFS và giai đoạn phân tích đồ thị phân tán (Stage C) bằng PySpark/YARN.

**Tài liệu chính:**
- [graph_data_contract.md](graph_data_contract.md): schema nút/cạnh và các bất biến đồ thị bắt buộc.
- [graph_storage_layout.md](graph_storage_layout.md): bố cục lưu trữ `_staging/` → `runs/` hoặc `failed/`, quy ước `run_id` và phân vùng.
- [graph_construction_guide.md](graph_construction_guide.md) & [spark_graph_construction.md](spark_graph_construction.md): hướng dẫn thiết kế và hiện thực hóa đồ thị bằng Spark.
- [graph_pipeline_runbook.md](graph_pipeline_runbook.md): runbook vận hành, tái lập và đối chiếu lượt chạy đồ thị.
- [graph_statistics_definitions.md](graph_statistics_definitions.md), [input_validation_report.md](input_validation_report.md) & [graph_validation_report.md](graph_validation_report.md): định nghĩa chỉ số thống kê và tiêu chí kiểm định đầu vào/đồ thị.
- [graph_analytics_schema.md](graph_analytics_schema.md): schema đầu ra, định nghĩa thuật toán (Degree, PageRank, Ranking Comparison, Label Propagation tùy chọn) và runbook cho tầng phân tích `scripts/analytics/`.
- [graph_handoff_to_mapreduce.md](graph_handoff_to_mapreduce.md): **chỉ lưu tham khảo lịch sử** — Java MapReduce đã ngừng triển khai theo [ADR-0001](../adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md).

**Trạng thái:** cả Stage B (`scripts/graph/`) và Stage C (`scripts/analytics/`) đã được triển khai, kiểm thử trên CI và xác minh trên toàn bộ dữ liệu cloud (`3,079,007` nút, `25,166,994` cạnh nội bộ, PageRank `CONVERGED` tại vòng `50`); xem [CLOUD_RESULTS_SUMMARY.md](../../results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md). Chiều cạnh luôn cố định là `citing_paper_id → cited_paper_id`.
