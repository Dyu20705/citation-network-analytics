# scripts/

**Chức năng:** chứa CLI và implementation Python hiện tại cho data processing, graph construction và kiểm tra môi trường phát triển.

**Thành phần:** prepare_graph_data.py là entry point của AMiner V10 streaming pipeline; [aminer_v10/](aminer_v10/README.md) chứa normalizer, processing pipeline và SQLite index; [graph/](graph/README.md) chứa PySpark graph pipeline, schemas, validation, stats, preview và run management; setup_env.py tạo virtual environment, cài test dependencies và kiểm tra Python/Java/PySpark.

**Trạng thái:** đây là nơi chứa phần lớn implementation đang hoạt động. Data processing và graph materialization đã có code và tests. Chưa có module MapReduce analytics, PageRank / ranking hoặc evolution analytics trong cây scripts hiện tại.
