# tests/graph/

**Chức năng:** kiểm thử các thành phần trong `scripts/graph/`, bao gồm quản lý lượt chạy (`run_manager`), xem trước đồ thị (`preview`), thống kê (`stats`), kiểm định schema/bất biến (`validation`) và tích hợp pipeline Spark cục bộ.

**Test modules hiện tại:**
- `test_run_manager.py`: sinh `run_id`, xử lý filesystem, staging/publish và các kịch bản thất bại (thuần Python).
- `test_preview.py`: hành vi tạo ảnh xem trước đồ thị SVG (thuần Python).
- `test_stats.py`: kiểm thử tính toán thống kê đồ thị (PySpark).
- `test_validation.py`: kiểm thử kiểm định nút, cạnh, self-loop và tham chiếu chưa phân giải (PySpark).
- `test_pipeline_integration.py`: kiểm thử tích hợp Spark cục bộ với bộ synthetic fixtures (PySpark).

**Trạng thái:** toàn bộ các test module đều chạy tự động trong GitHub Actions CI (`python-tests` và `spark-tests` trên Ubuntu + Java 17 + PySpark). Kiểm thử tích hợp cục bộ trên fixture nhỏ không thay thế cho bằng chứng thực thi thực tế trên cụm Hadoop/HDFS/YARN.
