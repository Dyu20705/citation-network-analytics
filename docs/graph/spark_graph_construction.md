# Dựng đồ thị trích dẫn trên HDFS

`python3 -m scripts.graph.pipeline` lấy ba đầu vào qua manifest DE-07. Spark đọc bằng schema tường minh và giữ IDs ở dạng chuỗi. Nodes chứa metadata của paper, còn edges chứa cặp `citing_paper_id`, `cited_paper_id` theo chiều DE-04 đã duyệt. Unresolved references phục vụ kiểm toán. [Hợp đồng đồ thị](graph_data_contract.md)

1. Kiểm tra dữ liệu nguồn, sau đó xác minh số bản ghi và các invariant bằng Spark.
2. Nếu đạt, ghi hai tập JSONL riêng vào `_staging/run_id=…`. Mỗi tập chọn số phân vùng theo dung lượng đầu vào với mục tiêu mặc định 128 MiB một part file.
3. Spark đo số bản ghi đi qua từng thao tác ghi. Pipeline đối chiếu với counts đã kiểm định, kiểm kê part file và chuyển staging sang `runs/run_id=…` khi đầy đủ báo cáo.

Lượt V2 kiểm chứng đọc bản sao byte-for-byte của handoff trên WSL và ghi các part file vào HDFS. Việc ghi riêng giúp mỗi run có đường dẫn bất biến và gắn báo cáo với đúng tập nodes và edges. Nếu DE-07 đã đặt dữ liệu phù hợp trên HDFS dùng chung, việc tái sử dụng vị trí đó cần được ghi thành quyết định triển khai riêng.

Xem [application ID, thời gian, HDFS paths, số bản ghi và part files đã đo](../../reports/graph/spark_materialization_summary.json). [Hướng dẫn chạy lại và xử lý lỗi](graph_pipeline_runbook.md)
