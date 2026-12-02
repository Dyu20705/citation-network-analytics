# docs/graph/

[← Documentation Hub](../README.md)

**Chức năng:** đặc tả và runbook cho việc chuyển canonical paper/citation data thành directed citation graph bằng Spark và HDFS.

**Tài liệu chính:** graph_data_contract.md (node/edge schema và invariants); graph_storage_layout.md (staging, published / failed runs và partitioning); graph_construction_guide.md; spark_graph_construction.md; graph_pipeline_runbook.md; graph_statistics_definitions.md; graph_validation_report.md; input_validation_report.md; graph_handoff_to_mapreduce.md.

**Trạng thái:** graph pipeline có implementation trong scripts/graph/ và được báo cáo đã chạy trên môi trường WSL/Spark/HDFS thử nghiệm. Citation direction là citing_paper_id → cited_paper_id. Tài liệu MapReduce mô tả handoff; nó không chứng minh rằng MapReduce analytics đã được triển khai. Degree/PageRank và các thuật toán downstream cần được xác minh trong source code riêng.
