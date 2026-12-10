# results/

**Chức năng:** lưu trữ các artifact kết quả đã kiểm chứng (có đầy đủ truy vết `run_id`, source manifest, code revision và báo cáo đối soát) cùng khu vực `results/generated/` (bị `.gitignore` bỏ qua) cho output runtime tạm thời.

## Curated Cloud Snapshots

| Snapshot | Môi trường | Phạm vi đã xác minh | Báo cáo chính |
|---|---|---|---|
| [`cloud_snapshot_20261210/`](cloud_snapshot_20261210/) | Shared AWS EC2 host (`ap-southeast-1`, Hadoop `3.5.0` HDFS/YARN, Spark `3.5.10`, Python `3.11.18`, Airflow `3.4.0`; instance/network/principal identifiers redacted) | Stage A (DE canonical `3,079,007` papers / `25,166,994` edges), Stage B (Spark Graph `SUCCESS`), Stage C (PySpark Analytics `SUCCESS` & PageRank **`CONVERGED`** tại iter `50`, `L1=8.84e-7`, `warnings=[]`), dẫn chiếu [ADR-0001](../docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md). Stage D (Evolution) ghi nhận `NOT_YET_RUN`. | [`CLOUD_RESULTS_SUMMARY.md`](cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md) · [`cloud_run_lineage.json`](cloud_snapshot_20261210/cloud_run_lineage.json) |

## Quy tắc quản lý thư mục

- **Không** commit raw dataset, processed JSONL/Parquet dung lượng lớn, credentials, SSH keys hoặc log tạm.
- Mọi output runtime cục bộ phát sinh khi chạy thử nghiệm đặt trong `results/generated/` (đã nằm trong `.gitignore`).
- Mọi artifact được theo dõi trong Git phải giữ nguyên đầy đủ nguồn gốc (`run_id`, URI HDFS/manifest nguồn, phiên bản code và trạng thái kiểm định thực tế).
