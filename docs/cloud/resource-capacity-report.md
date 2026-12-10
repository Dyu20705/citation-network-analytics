# Báo cáo Năng lực Tài nguyên & Lưu trữ EC2 Dùng chung của CNA

Mọi số liệu bên dưới đều được **đo đạc trực tiếp** trên EC2 `<EC2_INSTANCE_ID>` (`m7i-flex.large`, `<EBS_VOLUME_ID>`) vào ngày **2026-12-03 UTC**, ngoại trừ các mục được ghi rõ là ước tính cho kế hoạch mở rộng chạy toàn bộ bộ dữ liệu trong tương lai.

## 1. Năng lực Tính toán & Bộ nhớ của Host (Đã xác minh)

| Tài nguyên | Mốc nền Preflight (Khởi động nhàn rỗi) | Sau khởi tạo & Reboot (Cả 9 dịch vụ đang chạy) | Ghi chú |
|---|---:|---:|---|
| vCPU | `2` (1 core × 2 threads, Xeon 8488C) | `2` | `vmstat` idle ~94–96% khi nhàn rỗi |
| Tổng RAM | `7,776 MiB` (`7.6 GiB`) | `7,776 MiB` (`7.6 GiB`) | — |
| RAM đã dùng | `479 MiB` (`6.2%`) | `2,468 MiB` (`31.7%`) | Bao gồm OS + PG + HDFS + YARN + Spark History + Airflow |
| RAM khả dụng | `7,296 MiB` (`93.8%`) | `5,307 MiB` (`68.3%`) | Dung lượng dự phòng cho các container YARN + page cache của OS |
| Swap | `0 B` | `0 B` | Không ghi nhận áp lực swap (`vmstat` `si=0`, `so=0`); cố ý chưa tạo swapfile để tiết kiệm dung lượng ổ đĩa gốc |

### Mức tiêu thụ bộ nhớ theo từng dịch vụ (Đo qua `systemctl show -p MemoryCurrent`)

| Dịch vụ `systemd` | `MemoryCurrent` đo được | Giới hạn JVM / Dịch vụ cấu hình |
|---|---:|---|
| `cna-hdfs-namenode.service` | `316.9 MiB` (`332.3 MB`) | `-Xms192m -Xmx384m` |
| `cna-hdfs-datanode.service` | `232.2 MiB` (`243.5 MB`) | `-Xms192m -Xmx320m` |
| `cna-yarn-resourcemanager.service` | `365.9 MiB` (`383.6 MB`) | `-Xms192m -Xmx384m` |
| `cna-yarn-nodemanager.service` | `685.0 MiB` (`718.3 MB`) | `-Xms192m -Xmx320m` (+ cgroup cache sau khi chạy job) |
| `cna-spark-history.service` | `206.3 MiB` (`216.3 MB`) | `SPARK_DAEMON_MEMORY=256m` |
| `cna-airflow-apiserver.service` | `243.0 MiB` (`254.8 MB`) | `--workers 1` |
| `cna-airflow-scheduler.service` | `232.5 MiB` (`243.7 MB`) | `LocalExecutor`, `parallelism=1` |
| `cna-airflow-dag-processor.service` | `187.2 MiB` (`196.3 MB`) | `refresh_interval=60`, `min_file_process_interval=60` |
| `postgresql.service` | ~`100–120 MiB` (dịch vụ cha của Ubuntu bọc cụm DB) | `shared_buffers=128MB`, `work_mem=4MB`, `max_connections=40` |

## 2. Chính sách Tài nguyên YARN & Spark (Đã xác minh)

Được cấu hình nhằm đảm bảo **tối đa 1 ứng dụng Spark chạy đồng thời**, đồng thời giữ lại khoảng ~2.2–2.5 GiB RAM dự phòng cho hệ điều hành và các dịch vụ nền tảng:

- **Quỹ tài nguyên YARN NodeManager:** `3,072 MiB` RAM (`yarn.nodemanager.resource.memory-mb=3072`), `2 vcores` (`yarn.nodemanager.resource.cpu-vcores=2`).
- **Biên cấp phát container YARN:** tối thiểu `256 MiB` / `1 vcore`, tối đa `2,048 MiB` / `2 vcores`.
- **Kiểm tra tài nguyên YARN:** Cả `pmem-check-enabled=true` và `vmem-check-enabled=true` đều được **giữ bật** (`vmem-pmem-ratio=5.0` để tương thích không gian địa chỉ ảo của OpenJDK 17).
- **Cơ chế chặn chạy đồng thời của Capacity Scheduler:** `DominantResourceCalculator` + `maximum-am-resource-percent=0.34` (tối đa `~1,044 MiB` cho ApplicationMaster).
- **Cấu hình mặc định cho Spark job (`/opt/cna/releases/spark/conf/spark-defaults.conf`):**
  - Chế độ Client: AM `512m + 256m = 768 MiB` (1 vcore) + 1 Executor `1024m + 384m = 1,408 -> 1,536 MiB` (1 vcore) = **`2,304 MiB` & `2 vcores`**.
  - Chế độ Cluster: Driver/AM `768m` + 1 Executor `1,536 MiB` = **`2,304–2,560 MiB` & `2 vcores`**.
  - Số phân vùng shuffle: `4`, cấp phát động (`dynamic allocation`): `false`.
- **Cơ chế chặn chạy đồng thời của Airflow:** `parallelism=1`, `max_active_runs_per_dag=1`, `max_active_tasks_per_dag=1` và `spark_pool` với **`1` slot**.

## 3. Chi tiết Dung lượng Ổ đĩa EBS Gốc (Đã xác minh)

Ổ đĩa: `<EBS_VOLUME_ID>` (`30 GiB gp3`, phân vùng gốc `/dev/nvme0n1p1` = `29 GiB ext4`).

| Chỉ số | Mốc nền Preflight | Sau khởi tạo & Reboot |
|---|---:|---:|
| Tổng dung lượng hệ thống tệp gốc (`/`) | `29 GiB` | `29 GiB` |
| Dung lượng đã dùng | `4.8 GiB` (`17%`) | `7.7 GiB` (`28%`) |
| Dung lượng còn trống | `24 GiB` (`83%` trống) | `21 GiB` (`72%` trống) |
| Ngưỡng dự phòng an toàn 20% (`~5.8 GiB`) | Đạt | Đạt (`15.2 GiB` dung lượng khả dụng trên ngưỡng an toàn 20%) |

### Dung lượng đo được theo thư mục (`du -sh`)

| Đường dẫn | Dung lượng đo được | Mục đích |
|---|---:|---|
| `/home/hadoop/hadoop-3.5.0` | `1.3 GiB` | Bản cài đặt Hadoop 3.5.0 được giữ lại |
| `/opt/cna/releases/spark-3.5.10-bin-hadoop3` | `429 MiB` | Bản phân phối Apache Spark 3.5.10 |
| `/opt/cna/environments/project-py311` | `391 MiB` | Môi trường ảo Python 3.11 + PySpark 3.5.10 dùng chung |
| `/opt/cna/environments/airflow-3.4` | `346 MiB` | Môi trường ảo Python 3.11 + Airflow 3.4.0 dùng chung |
| `/home/hadoop/data/yarn` | `327 MiB` | Bộ đệm cục bộ và log của YARN NodeManager |
| `/home/hadoop/.venvs/airflow-3.4.0` | `287 MiB` | Môi trường ảo Airflow Python 3.12 có sẵn từ trước (không xóa) |
| `/var/lib/postgresql` | `50 MiB` | Cụm cơ sở dữ liệu PostgreSQL 16 |
| `/home/hadoop/data/hdfs` | `42 MiB` | Metadata HDFS NameNode + các block DataNode (kiểm thử smoke) |
| `/opt/cna/releases/app` | `1.4 MiB` | Bản snapshot phát hành của repository |
| `/opt/cna/airflow` | `308 KiB` | Thư mục runtime home và log tác vụ Airflow |
| `/opt/cna/logs` | `16 KiB` | Log tập trung của Hadoop/Spark |

## 4. Đánh giá Dung lượng cho Toàn bộ Bộ dữ liệu AMiner DBLP V10 (Ước tính — Chưa được tải lên)

Theo ràng buộc cố định về dung lượng dữ liệu, toàn bộ tệp nén `dblp.v10.zip` (~4 GiB) **CHƯA** được tải lên hoặc giải nén trên ổ đĩa gốc 30 GiB này.

| Giai đoạn xử lý (Ước tính) | Dung lượng đĩa ước tính | Tác động cộng dồn cực đại |
|---|---:|---|
| Dung lượng đĩa đang dùng hiện tại (`Đã xác minh`) | `7.7 GiB` | `7.7 GiB` |
| Tệp nén lưu trữ `dblp.v10.zip` | `~4.0 GiB` | `~11.7 GiB` |
| Dữ liệu JSONL thô sau giải nén (`dblp-ref-*.json`) | `~10–12 GiB` | `~22–24 GiB` |
| JSONL chuẩn hóa sau xử lý + chỉ mục tạm SQLite | `~10–15 GiB` | **`~32–39 GiB` (VƯỢT QUÁ Ổ ĐĨA GỐC 29 GiB)** |
| Bản sao chuẩn hóa trên HDFS + đồ thị Parquet của Spark + shuffle spill | `~8–15 GiB` | **`VƯỢT QUÁ Ổ ĐĨA GỐC 29 GiB`** |

### Ngân sách tải công việc an toàn còn lại trên ổ đĩa 30 GiB hiện tại

- **Ngân sách khả dụng an toàn (duy trì trống >= 20% / ~5.8 GiB):** **Tổng cộng `~15.2 GiB`** dùng chung cho cả năm bản checkout của thành viên, các mẫu phát triển trên HDFS, dữ liệu tạm/shuffle của Spark và log.
- **Các tác vụ được phê duyệt trên ổ đĩa 30 GiB hiện tại:**
  - Bộ dữ liệu tổng hợp (synthetic fixtures) của repository và toàn bộ bộ kiểm thử `pytest` (`Đã xác minh`).
  - Các tập mẫu phát triển phân tầng cỡ nhỏ (ví dụ 10k–100k bài báo, tổng `< 1–2 GiB` trên cả cục bộ và HDFS).
  - Phát triển logic pipeline, viết DAG, kiểm định schema và kiểm thử tích hợp Spark-on-YARN.
- **Bị chặn khi chưa có phê duyệt của chủ dự án:** Tải lên, giải nén hoặc xử lý toàn bộ tệp lưu trữ 4 GiB AMiner V10 trên ổ đĩa EBS gốc 30 GiB. Việc mở rộng dung lượng EBS (hoặc staging qua S3 kết hợp ổ đĩa dữ liệu gắn riêng) cần có phê duyệt chính thức của chủ dự án.
