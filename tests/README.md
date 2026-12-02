# tests/

**Chức năng:** unit tests và local integration tests cho data processing và graph pipeline. Test thường quy dùng synthetic data nhỏ, không phụ thuộc full dataset multi-GB.

**Cấu trúc:** test_prepare_graph_data.py kiểm thử preprocessing; [graph/](graph/README.md) kiểm thử graph pipeline, run manager, preview, validation, statistics và integration; [fixtures/](fixtures/README.md) chứa input nhỏ tái lập.

**Lệnh kiểm thử:**

~~~bash
python -m pytest -v tests/test_prepare_graph_data.py tests/graph/test_run_manager.py tests/graph/test_preview.py
python -m pytest -v tests/graph/test_validation.py tests/graph/test_stats.py tests/graph/test_pipeline_integration.py
~~~

Lệnh thứ hai cần Java và PySpark. GitHub Actions có job riêng cho Python và PySpark tests. Báo cáo graph ghi nhận 58 ca test pass trong môi trường WSL; kết quả CI mới nhất cần kiểm tra trên GitHub Actions.
