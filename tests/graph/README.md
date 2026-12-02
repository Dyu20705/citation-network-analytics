# tests/graph/

**Chức năng:** kiểm thử các thành phần trong scripts/graph/, bao gồm run manager, graph preview, graph statistics, schema / invariant validation và Spark pipeline integration.

**Test modules hiện tại:**
- test_run_manager.py: run ID, filesystem handling, staging/publish và failure scenarios.
- test_preview.py: graph preview / overview behavior.
- test_stats.py: graph statistics.
- test_validation.py: node / edge / unresolved validation.
- test_pipeline_integration.py: local Spark integration với synthetic fixtures.

**Trạng thái:** các test modules đã có trong repository. [Spark execution report](../../reports/graph/spark_execution_report.md) ghi nhận 58 ca test pass trong môi trường WSL có Spark; CI sử dụng Ubuntu / Java 17 / PySpark trên fixtures. Local integration tests không phải xác nhận cho production Hadoop cluster.
