# Cloud Execution Results Snapshot (`2026-12-10`)

Báo cáo tổng hợp bằng chứng thực thi từ shared **AWS EC2 development environment** tại region `ap-southeast-1`, chụp lúc `2026-12-10T06:39:13Z` qua AWS Systems Manager (SSM). Instance ID, hostname/IP nội bộ và principal/account identifiers được lược bỏ khỏi bản snapshot công khai. Kiến trúc được ghi nhận theo [ADR-0001](../../docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md): **Python/SQLite + HDFS + YARN + Apache Spark**; Airflow được cài trên host nhưng chưa có DAG trong repository.

## 1. Trạng thái hạ tầng Cloud

| Thành phần | Phiên bản / Giá trị đã xác minh |
|---|---|
| Host / OS | Shared AWS EC2 host · Ubuntu `24.04.5 LTS` (`Linux 7.0.0-1018-aws`) |
| Java | OpenJDK `17.0.21.1` (`/usr/lib/jvm/java-17-openjdk-amd64`) |
| Apache Hadoop | `3.5.0` (HDFS + YARN, `/home/hadoop/hadoop-3.5.0`) |
| Apache Spark | `3.5.10` (Scala `2.12.18`) |
| Project Python | `3.11.18` (`/opt/cna/environments/project-py311`) |
| Apache Airflow | `3.4.0` (PostgreSQL `16.15`, DAGs tại `/opt/cna/releases/dags`) |
| Dung lượng đĩa | `40G / 77G` (`53%`, còn trống `37G`, dưới ngưỡng `80%`) |
| Sức khỏe tổng thể (`cna-healthcheck`) | `OVERALL STATUS: HEALTHY` (9/9 systemd services `active`) |

**Ghi chú phiên bản:** bản chụp từ host báo cáo Hadoop `3.5.0`, trong khi báo cáo thực thi Stage C được sao chép lại ghi nhận Hadoop `3.3.4`. Các artifact hiện có chưa đủ căn cứ để khẳng định liệu đây có phải là các bản phân phối client/runtime và cluster khác nhau hay không. Cả hai giá trị được báo cáo đều được giữ nguyên; bản snapshot này không khẳng định tính tương thích giữa các phiên bản Hadoop đã được kiểm chứng độc lập.

## 2. Đối soát liên giai đoạn (Full AMiner DBLP-Citation V10)

| Chỉ số | Stage A — Python DE | Stage B — Spark Graph | Stage C — PySpark Analytics (Converged) | Stage D — Evolution |
|---|---:|---:|---:|---|
| Run / App ID | `aminer-dblp-v10-v1.0.0-20261207` | `20261207T064038Z-...-0182f2f00cfd` (`application_1796603992104_0007`) | `20261210T061206Z-...-8ed88761ad5e` (`application_1796733313458_0004`) | — |
| Trạng thái | `SUCCESS` | `SUCCESS` (`PASS`) | **`SUCCESS`** (`warnings: []`) | `NOT_YET_RUN` |
| Số paper / node hợp lệ | `3,079,007` | `3,079,007` | `3,079,007` | — |
| Số cạnh nội bộ (`citing -> cited`) | `25,166,994` | `25,166,994` | `25,166,994` | — |
| `sum(in_degree)` / `sum(out_degree)` | — | — | `25,166,994` / `25,166,994` | — |
| Isolated papers (`in=0, out=0`) | — | — | `353,474` (`11.4801%`) | — |
| Dangling-out papers (`out=0`) | — | — | `574,884` | — |
| PageRank convergence (`tol=1e-6`) | — | — | **`CONVERGED`** (iter `50`, `L1 = 8.840672e-07`, `rank_sum = 1.00000000`) | — |
| Lỗi parse / self-loop / quarantine | `0` | `0` | `0` | — |
| HDFS URI | `/cna/processed/aminer-dblp-v10-v1.0.0-20261207` | `/cna/graph/v1/runs/run_id=20261207T064038Z-...` | `/cna/analytics/runs/20261210T061206Z-.../paper_metrics` (`latest.json`) | `/cna/evolution/runs` (trống) |

## 3. So sánh Stage C trước và sau tối ưu trên cùng đồ thị full V10

Bản sửa trong `scripts/analytics/` (`pagerank.py`, `comparison.py`, `pipeline.py`) ánh xạ `paper_id` sang `int64` nội bộ, gom tính `dangling_mass` và `l1_diff` trong một lượt không shuffle, loại bỏ tính lại trên vòng lẻ, giải phóng checkpoint cũ sau mỗi vòng, cache bảng `comparison`, nâng `max_iter` mặc định lên `100` và chạy với `--strict-convergence`:

| Hạng mục (một lượt chạy trên cùng host EC2) | Run trước (`20261209T043911Z`) | Run đã tối ưu (`20261210T061206Z`) |
|---|---:|---:|
| Trạng thái & hội tụ | `SUCCESS_WITH_WARNINGS` (`NOT_CONVERGED`) | **`SUCCESS`** (**`CONVERGED`**, `warnings: []`) |
| Số vòng PageRank & `final_l1_diff` | `20` vòng (`1.291350e-04`) | **`50` vòng (`8.840672e-07 < 1e-6`)** |
| Thời gian PageRank (trung bình/vòng) | `2,173.42s` (`108.67s/iter`) | **`1,325.64s`** (`26.51s/iter`, nhanh hơn ~4.1×/vòng) |
| Thời gian Comparison | `172.93s` | **`54.73s`** |
| Tổng thời gian Stage C | `2,727.15s` | **`1,619.19s`** |

## 4. Ghi nhận quyết định kiến trúc (ADR-0001)

- Theo [ADR-0001](../../docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md), tầng tính toán phân tán chuẩn hóa trên **HDFS + YARN + Apache Spark** và **loại bỏ `pom.xml` cùng `src/`** (Java MapReduce thuần).
- Một lần chạy benchmark (`job_1796733313458_0003`) cho thấy hai kết quả khớp ở các invariant được liệt kê (`3,079,007` nodes, `25,166,994` edges, `353,474` isolated, `574,884` dangling và 20/20 Top-20 `in_degree`). Trong đúng lần chạy này, degree step của PySpark mất `123.0s` (và `117.4s` ở lượt chạy tối ưu), còn MapReduce mất `430.7s` (~3.5×); đây không phải benchmark lặp lại và không chứng minh hiệu năng tổng quát. PR lưu snapshot số liệu, không kèm benchmark harness/raw YARN logs để tái lập độc lập. Dữ liệu tạm `/cna/mapreduce` được ghi nhận là đã dọn sạch trên HDFS.

## 5. Điểm mở & Giới hạn ghi nhận trung thực

1. **Stage D (Evolution / Dashboard):** Trên HDFS `/cna/evolution/runs` và `/opt/cna/shared/reports/evolution` hiện vẫn rỗng tính đến `2026-12-10T06:39Z` (chưa có lượt chạy Evolution nào trên cloud). Đầu vào Stage C tại `hdfs://localhost:9000/cna/analytics/latest.json` hiện đã hội tụ (`SUCCESS` / `CONVERGED`) và sẵn sàng cho Stage D.
2. **Orchestration:** Airflow `3.4.0` đã được cài đặt trên host, nhưng repository snapshot này không chứa DAG; chưa có bằng chứng cho một pipeline được Airflow điều phối end-to-end.

## 6. Danh mục artifact trong thư mục này

- `cloud_run_lineage.json` — Truy vết đầy đủ các giai đoạn đang hoạt động trên HDFS/EC2 và dẫn chiếu ADR-0001.
- `stage_a_canonical_manifest.json` — Bản sao xác minh từ `/cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json`.
- `stage_b_graph_stats.json` — Bản sao xác minh từ `/cna/graph/v1/runs/.../reports/graph_stats.json`.
- `stage_c_analytics_latest.json` — Bản sao xác minh từ `/cna/analytics/latest.json` (`20261210T061206Z`, `CONVERGED`).
- `stage_c_analytics_execution_report.md` — Báo cáo chạy PySpark Analytics hội tụ (`application_1796733313458_0004`).
- `stage_c_ranking_comparison.md` — Bảng so sánh xếp hạng (`n_citation_source`, `in_degree`, `pagerank`) sau khi PageRank hội tụ.
