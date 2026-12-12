# scripts/graph/

**Chức năng:** pipeline kiểm định và hiện thực hóa đồ thị trích dẫn có hướng (Stage B) bằng PySpark kết hợp `LocalFileSystem` / `HadoopFileSystem` (HDFS). Pipeline tiêu thụ gói bàn giao chuẩn từ Stage A, kiểm tra toàn bộ điều kiện nguồn và bất biến đồ thị, sau đó công bố lượt chạy bất biến kèm manifest và báo cáo.

**Thành phần:**
- `pipeline.py`: điểm vào Spark job / CLI (`python -m scripts.graph.pipeline`).
- `schemas.py` & `contract.py`: schema Spark tường minh và hằng số contract đồ thị.
- `validation.py`: kiểm định nút, cạnh, self-loop, cạnh trùng lặp và tham chiếu chưa phân giải.
- `stats.py`: tính toán thống kê cấp đồ thị.
- `run_manager.py`: preflight nguồn, sinh `run_id`, thao tác filesystem, staging/publish/failed runs.
- `overview.py` & `preview.py`: tổng hợp xem trước đồ thị (SVG).
- `compare_runs.py`: đối chiếu tái lập giữa hai lượt chạy đồ thị.

**Trạng thái:** đã hoàn thiện mã nguồn, bộ kiểm thử tự động và được xác minh trên toàn bộ dữ liệu V10 (`3,079,007` nút, `25,166,994` cạnh nội bộ, `PASS`) ở cả môi trường WSL thử nghiệm lẫn AWS EC2/HDFS/YARN ([results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md](../../results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md)).

Phạm vi thư mục này chỉ dừng ở hiện thực hóa đồ thị chuẩn; các thuật toán phân tích đồ thị (Degree, PageRank, xếp hạng, cộng đồng) nằm ở `scripts/analytics/` và phân tích tiến hóa/dashboard nằm ở `scripts/evolution/`. Tham khảo [Graph Pipeline Runbook](../../docs/graph/graph_pipeline_runbook.md) trước khi chạy toàn bộ bộ dữ liệu.
