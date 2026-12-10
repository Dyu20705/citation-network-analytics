# Cloud Execution Results Snapshot (`2026-12-10`)

Báo cáo tổng hợp bằng chứng thực thi từ shared **AWS EC2 development environment** tại region `ap-southeast-1`, chụp lúc `2026-12-10T05:43:25Z` qua AWS Systems Manager (SSM). Instance ID, hostname/IP nội bộ và principal/account identifiers được lược bỏ khỏi bản snapshot công khai. Kiến trúc được ghi nhận theo [ADR-0001](../../docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md): **Python/SQLite + HDFS + YARN + Apache Spark**; Airflow được cài trên host nhưng chưa có DAG trong repository.

## 1. Trạng thái hạ tầng Cloud

| Thành phần | Phiên bản / Giá trị đã xác minh |
|---|---|
| Host / OS | Shared AWS EC2 host · Ubuntu `24.04.5 LTS` (`Linux 7.0.0-1018-aws`) |
| Java | OpenJDK `17.0.21.1` (`/usr/lib/jvm/java-17-openjdk-amd64`) |
| Apache Hadoop | `3.5.0` (HDFS + YARN, `/home/hadoop/hadoop-3.5.0`) |
| Apache Spark | `3.5.10` (Scala `2.12.18`) |
| Project Python | `3.11.18` (`/opt/cna/environments/project-py311`) |
| Apache Airflow | `3.4.0` (PostgreSQL `16.15`, DAGs tại `/opt/cna/releases/dags`) |
| Dung lượng đĩa | `40G / 77G` (`52%`, còn trống `38G`, dưới ngưỡng `80%`) |
| Sức khỏe tổng thể (`cna-healthcheck`) | `OVERALL STATUS: HEALTHY` (9/9 systemd services `active`) |

**Version note:** the host snapshot reports Hadoop `3.5.0`, while the copied Stage C execution report records Hadoop `3.3.4`. The available artifacts do not establish whether these refer to different client/runtime and cluster distributions. Both reported values are preserved; this snapshot does not claim that Hadoop-version compatibility has been independently verified.

## 2. Đối soát liên giai đoạn (Full AMiner DBLP-Citation V10)

| Chỉ số | Stage A — Python DE | Stage B — Spark Graph | Stage C — PySpark Analytics | Stage D — Evolution |
|---|---:|---:|---:|---|
| Run / App ID | `aminer-dblp-v10-v1.0.0-20261207` | `20261207T064038Z-...-0182f2f00cfd` (`application_1796603992104_0007`) | `20261209T043911Z-...-c23683f0d01d` (`application_1796733313458_0002`) | — |
| Trạng thái | `SUCCESS` | `SUCCESS` (`PASS`) | `SUCCESS_WITH_WARNINGS` | `NOT_YET_RUN` |
| Số paper / node hợp lệ | `3,079,007` | `3,079,007` | `3,079,007` | — |
| Số cạnh nội bộ (`citing -> cited`) | `25,166,994` | `25,166,994` | `25,166,994` | — |
| `sum(in_degree)` / `sum(out_degree)` | — | — | `25,166,994` / `25,166,994` | — |
| Isolated papers (`in=0, out=0`) | — | — | `353,474` (`11.4801%`) | — |
| Dangling-out papers (`out=0`) | — | — | `574,884` | — |
| Lỗi parse / self-loop / quarantine | `0` | `0` | `0` | — |
| HDFS URI | `/cna/processed/aminer-dblp-v10-v1.0.0-20261207` | `/cna/graph/v1/runs/run_id=20261207T064038Z-...` | `/cna/analytics/runs/20261209T043911Z-.../paper_metrics` | `/cna/evolution/runs` (trống) |

## 3. Ghi nhận quyết định kiến trúc (ADR-0001)

- Theo [ADR-0001](../../docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md), tầng tính toán phân tán chuẩn hóa trên **HDFS + YARN + Apache Spark** và **loại bỏ `pom.xml` cùng `src/`** (Java MapReduce thuần).
- Một lần chạy benchmark (`job_1796733313458_0003`) cho thấy hai kết quả khớp ở các invariant được liệt kê (`3,079,007` nodes, `25,166,994` edges, `353,474` isolated, `574,884` dangling và 20/20 Top-20 `in_degree`). Trong đúng lần chạy này, degree step của PySpark mất `123.0s`, còn MapReduce mất `430.7s` (~3.5×); đây không phải benchmark lặp lại và không chứng minh hiệu năng tổng quát. PR lưu snapshot số liệu, không kèm benchmark harness/raw YARN logs để tái lập độc lập. Dữ liệu tạm `/cna/mapreduce` được ghi nhận là đã dọn sạch trên HDFS.

## 4. Điểm mở & Giới hạn ghi nhận trung thực

1. **PageRank (Stage C — PySpark):** `pagerank_convergence_status = NOT_CONVERGED` ở `max_iter=20` (`final_l1_diff=1.291350e-04`, ngưỡng `tol=1e-06`). Cần tăng số vòng lặp nếu muốn xác nhận hội tụ trước khi công bố kết quả cuối cùng.
2. **Stage D (Evolution / Dashboard):** Trên HDFS `/cna/evolution/runs` và `/opt/cna/shared/reports/evolution` hiện vẫn rỗng tính đến `2026-12-10T05:43Z` (chưa có lượt chạy Evolution nào trên cloud).
3. **Orchestration:** Airflow `3.4.0` đã được cài đặt trên host, nhưng repository snapshot này không chứa DAG; chưa có bằng chứng cho một pipeline được Airflow điều phối end-to-end.

## 5. Danh mục artifact trong thư mục này

- `cloud_run_lineage.json` — Truy vết đầy đủ các giai đoạn đang hoạt động trên HDFS/EC2 và dẫn chiếu ADR-0001.
- `stage_a_canonical_manifest.json` — Bản sao xác minh từ `/cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json`.
- `stage_b_graph_stats.json` — Bản sao xác minh từ `/cna/graph/v1/runs/.../reports/graph_stats.json`.
- `stage_c_analytics_latest.json` — Bản sao xác minh từ `/cna/analytics/latest.json`.
- `stage_c_analytics_execution_report.md` — Báo cáo chạy PySpark Analytics từ `/opt/cna/shared/reports/analytics/...`.
- `stage_c_ranking_comparison.md` — Bảng so sánh xếp hạng (`n_citation_source`, `in_degree`, `pagerank`) từ `/opt/cna/shared/reports/analytics/...`.
