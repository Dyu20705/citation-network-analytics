# results/

**Chức năng:** lưu trữ các ảnh chụp kết quả chạy cloud đã chọn lọc và kiểm chứng (có đầy đủ truy vết `run_id`, source manifest, `code_revision` và báo cáo đối soát) cùng vùng `results/generated/` (bị `.gitignore` bỏ qua) cho đầu ra runtime tạm thời.

## Curated Cloud Snapshots

| Snapshot | Môi trường | Phạm vi đã xác minh | Báo cáo chính |
|---|---|---|---|
| [`cloud_snapshot_20261210/`](cloud_snapshot_20261210/) | Shared AWS EC2 host (`ap-southeast-1`, Hadoop `3.5.0` HDFS/YARN, Spark `3.5.10`, Python `3.11.18`, Airflow `3.4.0`; đã ẩn toàn bộ định danh hạ tầng/tài khoản) | Stage A (DE canonical `3,079,007` bài báo / `25,166,994` cạnh), Stage B (Spark Graph `SUCCESS` / `PASS`), Stage C (PySpark Analytics `SUCCESS` & PageRank **`CONVERGED`** tại iter `50`, `L1 = 8.84e-7`, `warnings = []`), dẫn chiếu [ADR-0001](../docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md). Stage D (`NOT_YET_RUN`) và Airflow đang chờ cập nhật ở snapshot chốt cuối. | [`CLOUD_RESULTS_SUMMARY.md`](cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md) · [`cloud_run_lineage.json`](cloud_snapshot_20261210/cloud_run_lineage.json) |

## Kết nối với Cổng Chốt Dự án (Project Closure Gate)

Trước khi Owner chạy `scripts/release/finalize_project.py` để tạo tag chốt dự án (`v1.0.0` / `project-final`), cần bổ sung bản snapshot cuối cùng (hoặc cập nhật `cloud_run_lineage.json` mới nhất) với bằng chứng xác minh **Stage D (`SUCCESS` + `dashboard_check: PASS`)** và **Airflow Orchestration (`dag_run_state: success`, `failed_tasks: 0`)**. Xem chi tiết định dạng JSON tại [Hướng dẫn Chốt dự án & Chụp ảnh Minh chứng](../docs/release/project-closure-and-evidence-guide.md).

## Quy tắc quản lý thư mục

- **Không** commit raw dataset, processed JSONL/Parquet dung lượng lớn, credentials, SSH keys, định danh EC2/IP nội bộ hay log tạm.
- Mọi output runtime cục bộ phát sinh khi chạy thử nghiệm đặt trong `results/generated/` (đã nằm trong `.gitignore`).
- Mọi artifact theo dõi trong Git phải bảo toàn đầy đủ nguồn gốc (`run_id`, URI HDFS/manifest nguồn, phiên bản code và trạng thái kiểm định thực tế).
