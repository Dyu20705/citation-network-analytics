# Danh mục Dịch vụ trên EC2 Dùng chung của CNA

Ghi nhận và kiểm chứng trên `<EC2_INSTANCE_ID>` (`<PRIVATE_HOSTNAME>`) sau quá trình khởi tạo và khôi phục sau reboot vào ngày **2026-12-03 UTC**.

## 1. Phần mềm đã cài đặt & Phiên bản Runtime

| Thành phần | Phiên bản đã xác minh | Đường dẫn cài đặt | Người dùng thực thi | Ghi chú |
|---|---|---|---|---|
| Hệ điều hành (OS) | Ubuntu `24.04.5 LTS` | `/` | — | Kernel `7.0.0-1018-aws` (`x86_64`) |
| Java | OpenJDK `17.0.21.1` | `/usr/lib/jvm/java-17-openjdk-amd64` | System | Tái sử dụng JDK 17 có sẵn; bắt buộc cho Hadoop 3.5.0 & CI |
| System Python | `3.12.3` | `/usr/bin/python3.12` | System | Mặc định của hệ điều hành |
| Project Python | `3.11.18` | `/opt/cna/environments/project-py311` | `root:cna-dev` (`go-w`) | `pytest==9.2.0`, `PyYAML==6.0.4`, `pyspark==3.5.10` |
| Airflow Python | `3.11.18` | `/opt/cna/environments/airflow-3.4` | `root:cna-dev` (`go-w`) | Môi trường venv độc lập cho Airflow 3.4.0 |
| Apache Hadoop | `3.5.0` | `/home/hadoop/hadoop-3.5.0` (symlink `/opt/cna/releases/hadoop`) | `hadoop` | Tái sử dụng bản cài đặt có sẵn; chế độ pseudo-distributed đơn nút |
| Apache Spark | `3.5.10` (Scala `2.12.18`) | `/opt/cna/releases/spark-3.5.10-bin-hadoop3` (symlink `/opt/cna/releases/spark`) | `hadoop` (History) / theo từng người dùng (`spark-submit`) | Khớp chính xác với `pyspark==3.5.10`; Hadoop client tích hợp `3.3.4` đã xác minh tương thích với Hadoop `3.5.0` |
| Apache Airflow | `3.4.0` | `/opt/cna/environments/airflow-3.4` (`AIRFLOW_HOME=/opt/cna/airflow`) | `airflow` | Cài đặt qua tệp ràng buộc chính thức `constraints-3.4.0/constraints-3.11.txt`; trạng thái SQLite cũ đã sao lưu vào `/opt/cna/config/airflow-sqlite-backup-20261203` |
| PostgreSQL | `16.15` | `/var/lib/postgresql/16/main` | `postgres` | Gói nguyên bản của Ubuntu; cơ sở dữ liệu metadata cho Airflow 3.4.0 (`airflow`) |
| Git | `2.43.0` | `/usr/bin/git` | System | Chỉ sử dụng xác thực cá nhân của từng thành viên |
| SSM Agent | `3.3.4793.0` | `/snap/amazon-ssm-agent` | `root` | Trạng thái managed node: `Online` |
| Docker | Chưa cài đặt | — | — | Cố ý không cài (không cho phép dùng Docker cho Airflow) |

## 2. Dịch vụ Systemd & Cấu hình Tự phục hồi

Toàn bộ chín dịch vụ bắt buộc đều ở trạng thái `active` và `enabled` khi khởi động máy (`Restart=on-failure`, `RestartSec=10` trên mọi unit `cna-*`).

| Unit dịch vụ | User / Group | Địa chỉ lắng nghe | Mục đích | Bật khi boot | Trạng thái sau reboot |
|---|---|---|---|---|---|
| `postgresql.service` | `postgres` | `127.0.0.1:5432` | Cơ sở dữ liệu metadata cho Airflow | `enabled` | `active` (Đã xác minh) |
| `cna-hdfs-namenode.service` | `hadoop:hadoop` | `127.0.0.1:9000`, `127.0.0.1:9870` | HDFS NameNode RPC & Web UI | `enabled` | `active` (Đã xác minh) |
| `cna-hdfs-datanode.service` | `hadoop:hadoop` | `127.0.0.1:9864`, `9866` | Lưu trữ HDFS DataNode | `enabled` | `active` (Đã xác minh) |
| `cna-yarn-resourcemanager.service` | `hadoop:hadoop` | `127.0.0.1:8088`, `8032` | YARN ResourceManager & Web UI | `enabled` | `active` (Đã xác minh) |
| `cna-yarn-nodemanager.service` | `hadoop:hadoop` | `127.0.0.1:8042` | YARN NodeManager (3072 MiB / 2 vcores) | `enabled` | `active` (Đã xác minh) |
| `cna-spark-history.service` | `hadoop:cna-dev` | `127.0.0.1:18080` | Spark History Server (`hdfs:///spark-logs`) | `enabled` | `active` (Đã xác minh) |
| `cna-airflow-apiserver.service` | `airflow:airflow` | `127.0.0.1:8080` | Airflow 3.4.0 API Server & Web UI (1 worker) | `enabled` | `active` (Đã xác minh) |
| `cna-airflow-scheduler.service` | `airflow:airflow` | — (nội bộ `8793` serve-logs) | Airflow Scheduler + `LocalExecutor` | `enabled` | `active` (Đã xác minh) |
| `cna-airflow-dag-processor.service` | `airflow:airflow` | — | Airflow DAG Processor (`/opt/cna/releases/dags`) | `enabled` | `active` (Đã xác minh) |
| `cna-airflow-log-cleanup.timer` | `airflow:airflow` | — | Dọn dẹp hằng ngày log Airflow cũ hơn 14 ngày | `enabled` | `active` (Đã xác minh) |

*Ghi chú về Airflow Triggerer:* `airflow triggerer` cố ý không được bật vì chưa có sensor/operator kiểu deferrable nào được triển khai và việc bỏ qua dịch vụ này giúp tiết kiệm ~200 MiB RAM trên máy chủ 7.6 GiB. Do đó, `/api/v2/monitor/health` báo cáo `metadatabase=healthy`, `scheduler=healthy`, `dag_processor=healthy` và `triggerer=down` (đúng như dự kiến).

## 3. Ma trận Mạng & Truy cập Nội bộ

| Cổng | Giao thức | Dịch vụ | Địa chỉ bind | Quy tắc Ingress công khai trên SG | Đường dẫn truy cập |
|---:|---|---|---|---|---|
| `22` | TCP | `sshd` | `0.0.0.0:22` | `0.0.0.0/0` (có sẵn từ trước) | Khuyến nghị giới hạn/gỡ bỏ sau khi cả nhóm hoàn tất onboarding SSM MFA |
| `5432` | TCP | PostgreSQL 16 | `127.0.0.1` | Không có | Chỉ trên localhost |
| `8080` | TCP | Airflow 3.4.0 UI/API | `127.0.0.1` | Không có | SSM Port Forwarding (`Đã xác minh` HTTP 200) |
| `8088` | TCP | YARN ResourceManager UI | `127.0.0.1` | **Đã thu hồi** | SSM Port Forwarding (`Đã xác minh` HTTP 302) |
| `9870` | TCP | HDFS NameNode UI | `127.0.0.1` | **Đã thu hồi** | SSM Port Forwarding (`Đã xác minh` HTTP 302) |
| `18080` | TCP | Spark History Server UI | `127.0.0.1` | Không có | SSM Port Forwarding (`Đã xác minh` HTTP 200) |

## 4. Không gian tên HDFS & Phân quyền

| Đường dẫn HDFS | Owner:Group | Mode | Mục đích |
|---|---|---|---|
| `/cna` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Không gian tên gốc của dự án |
| `/cna/raw` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Vùng tập kết dữ liệu thô (bị chặn theo ngưỡng dung lượng đĩa) |
| `/cna/processed` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Đầu ra đã xử lý chuẩn hóa v1.0.0 |
| `/cna/staging` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Kiểm thử smoke và staging trung gian |
| `/cna/graph` & `/cna/graph/runs` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Các lượt chạy đồ thị trích dẫn đã công bố |
| `/cna/analytics` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Đầu ra phân tích đồ thị |
| `/cna/evolution` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Các bảng tiến hóa và đầu vào cho dashboard |
| `/spark-logs` | `hadoop:cna-dev` | `drwxrwxr-t` (`1775`) | Event log bền vững của Spark cho History Server |
| `/user/<dev>` | `<dev>:cna-dev` | `drwxr-x---` (`750`) | Thư mục home HDFS cá nhân của từng thành viên |
| `/user/airflow` | `airflow:cna-dev` | `drwxr-x---` (`750`) | Thư mục home HDFS của dịch vụ Airflow |

## 5. Các tệp cấu hình trọng yếu

- Môi trường shell dùng chung: `/opt/cna/config/cna-env.sh` và `/etc/profile.d/cna-dev.sh`
- Cấu hình Hadoop: `/home/hadoop/hadoop-3.5.0/etc/hadoop/{hadoop-env.sh,core-site.xml,hdfs-site.xml,yarn-site.xml,capacity-scheduler.xml}` (các bản gốc ban đầu được lưu giữ tại `/opt/cna/config/hadoop-backup-initial/`)
- Cấu hình Spark: `/opt/cna/releases/spark/conf/{spark-env.sh,spark-defaults.conf}`
- Tinh chỉnh PostgreSQL: `/etc/postgresql/16/main/conf.d/99-cna.conf`
- Secret/biến môi trường Airflow: `/opt/cna/config/secrets/{airflow.env,airflow_users.json}`
- Smoke DAG của Airflow: `/opt/cna/releases/dags/cna_platform_smoke_test.py`
- Xoay vòng log & journald: `/etc/logrotate.d/cna-platform`, `/etc/systemd/journald.conf.d/cna-journal.conf`
