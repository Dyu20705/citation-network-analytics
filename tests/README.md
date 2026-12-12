# tests/

**Chức năng:** chứa bộ kiểm thử đơn vị (unit tests) và kiểm thử tích hợp cục bộ (local integration tests) cho toàn bộ các tầng xử lý dữ liệu, xây dựng đồ thị, phân tích đồ thị, tiến hóa/dashboard và cổng chốt dự án. Mọi bài kiểm thử dùng dữ liệu tổng hợp (synthetic fixtures) nhỏ, tái lập nhanh và không phụ thuộc bộ dữ liệu nhiều GB.

## Cấu trúc

- `test_prepare_graph_data.py`: kiểm thử pipeline Stage A (chuẩn hóa, chỉ mục SQLite, quarantine, manifest).
- [graph/](graph/README.md): kiểm thử Stage B (run manager, preview, thống kê, kiểm định schema/bất biến và tích hợp PySpark cục bộ).
- `analytics/test_analytics.py`: kiểm thử Stage C (bậc nút, PageRank hội tụ/tối ưu `int64`, so sánh xếp hạng, cộng đồng tùy chọn).
- `evolution/`:
  - `test_dashboard.py`: kiểm thử thuần Python cho dashboard readiness, API và bộ lọc.
  - `test_repository_reports.py`: kiểm thử đọc 4 báo cáo đã commit trên Git, histogram, xếp hạng và phản hồi HTTP.
  - `test_spark_transformations.py`: kiểm thử PySpark cho bảng tiến hóa cohort/term/topic và giới hạn bundle.
- `release/test_closure_readiness.py`: kiểm thử thuần Python cho cổng chốt dự án fail-closed (xác minh Stage A–D, Airflow, redaction, dry-run tagging và dựng trang lưu trữ tĩnh).
- [fixtures/](fixtures/README.md): dữ liệu JSONL mẫu nhỏ (hợp lệ và cố ý lỗi) dùng để tái lập kiểm thử.

## Lệnh kiểm thử

**Nhóm kiểm thử Python thuần (không cần Java/Spark):**

~~~bash
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py \
  tests/evolution/test_dashboard.py \
  tests/evolution/test_repository_reports.py \
  tests/release/test_closure_readiness.py
~~~

**Nhóm kiểm thử PySpark cục bộ (cần Java 17 và `requirements-spark.txt`):**

~~~bash
python -m pytest -v \
  tests/graph/test_validation.py \
  tests/graph/test_stats.py \
  tests/graph/test_pipeline_integration.py \
  tests/analytics/test_analytics.py \
  tests/evolution/test_spark_transformations.py
~~~

Cả hai nhóm kiểm thử đều chạy tự động trên GitHub Actions ([.github/workflows/ci.yml](../.github/workflows/ci.yml)). Kiểm thử cục bộ trên synthetic fixtures không thay thế cho việc xác minh thực tế trên cụm HDFS/YARN/Airflow.
