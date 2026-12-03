# scripts/

**Chức năng:** chứa CLI và implementation Python hiện tại cho data processing, graph construction và kiểm tra môi trường phát triển.

**Thành phần:** prepare_graph_data.py là entry point của AMiner V10 streaming pipeline; [aminer_v10/](aminer_v10/README.md) chứa normalizer, processing pipeline và SQLite index; [graph/](graph/README.md) chứa PySpark graph pipeline, schemas, validation, stats, preview và run management; setup_env.py tạo virtual environment, cài test dependencies và kiểm tra Python/Java/PySpark.

**Trạng thái:** data processing và graph materialization đã có code và tests. `analytics/` có degree/PageRank; `evolution/` có PySpark cohort/term/topic analytics và dashboard dùng thư viện chuẩn Python. Xem [hướng dẫn evolution](../docs/evolution/dashboard_guide.md) và [giới hạn kiểm chứng](../reports/evolution/limitations.md). Không có implementation Hadoop MapReduce trong thư mục này.
