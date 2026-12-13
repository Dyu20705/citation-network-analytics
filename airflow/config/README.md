# CNA Shared EC2 Airflow & Platform Config Clone (Sanitized)

Thư mục này chứa bản sao sạch (đã ẩn toàn bộ secrets/passwords/keys và định danh hạ tầng) các tệp cấu hình thực tế đang vận hành trên AWS EC2 `<EC2_INSTANCE_ID>` (`bigdata`, region `ap-southeast-1`, `m7i-flex.large`).

## Danh mục tệp cấu hình

| Tệp trong repo (bản clone) | Vị trí thực tế trên EC2 | Vai trò |
|---|---|---|
| `airflow.env.example` | `/opt/cna/config/secrets/airflow.env` (`root:airflow`, `0640`) | Biến môi trường chính của Airflow 3.4.0 (Executor, PostgreSQL, DAG folder, concurrency, SimpleAuthManager, Java/Hadoop/Spark paths). Các giá trị bí mật được thay bằng `<REDACTED_...>`. |
| `cna-env.sh` | `/opt/cna/config/cna-env.sh` (`root:root`, `0644`) | Script nạp môi trường dùng chung cho mọi developer và mọi `BashOperator` trong DAG (`JAVA_HOME`, `HADOOP_HOME`, `SPARK_HOME`, `CNA_PROJECT_VENV`). |
| `hadoop.env` | `/opt/cna/config/hadoop.env` (`root:root`, `0644`) | Biến môi trường cho các systemd service của Hadoop (`HADOOP_LOG_DIR`, `HADOOP_PID_DIR`). |
| `spark-defaults.conf` | `/opt/cna/releases/spark/conf/spark-defaults.conf` | Cấu hình mặc định của Spark 3.5.10 chạy trên YARN (`1 executor x 2 cores x 2048m`, KryoSerializer, event logs tại `hdfs://localhost:9000/spark-logs`, bind loopback `127.0.0.1`). |
| `airflow-pools.json` | PostgreSQL metadata DB (`airflow pools list`) | Cấu hình pool `spark_pool` (`slots=1`) nhằm tuần tự hóa Spark-on-YARN trên EC2 2 vCPU. |
| `airflow-connections.json` | PostgreSQL metadata DB (`airflow connections list`) | 4 kết nối nội bộ Airflow tới HDFS (`9000`), YARN RM (`8088`), Spark History (`18080`) và Dashboard (`8090`). |
| `hadoop/core-site.xml` | `/home/hadoop/hadoop-3.5.0/etc/hadoop/core-site.xml` | Khai báo `fs.defaultFS=hdfs://localhost:9000` và `hadoop.proxyuser.airflow` cho nhóm `cna-dev`. |
| `hadoop/hdfs-site.xml` | `/home/hadoop/hadoop-3.5.0/etc/hadoop/hdfs-site.xml` | Cấu hình HDFS single-node (`dfs.replication=1`, bật `dfs.permissions.enabled=true`, bind Web UI `127.0.0.1:9870`). |
| `hadoop/yarn-site.xml` | `/home/hadoop/hadoop-3.5.0/etc/hadoop/yarn-site.xml` | Giới hạn tài nguyên NodeManager (`4096 MB RAM`, `3 vcores`), CapacityScheduler, log aggregation giữ 3 ngày, ngưỡng disk `85%`, bind Web UI `127.0.0.1:8088`. |
| `systemd/cna-airflow-*.service` & `.timer` | `/etc/systemd/system/cna-airflow-*` | Định nghĩa 3 dịch vụ Airflow 3.4.0 (`apiserver`, `scheduler`, `dag-processor`) và timer dọn log cũ hơn 14 ngày. |

## Hướng dẫn kết nối tới Airflow UI (Private via AWS SSM)

Airflow API Server chỉ lắng nghe trên `127.0.0.1:8080` (không mở public port).

1. **Cài Session Manager Plugin (một lần trên Windows)**:
   ```powershell
   winget install --id Amazon.SessionManagerPlugin -e
   ```
   Sau khi cài xong, mở lại PowerShell mới để nạp `PATH`.
2. **Xác thực AWS CLI với IAM User có MFA** (ví dụ `duy`, region `ap-southeast-1`).
3. **Mở đường hầm SSM Port Forwarding cho Airflow UI (cổng `8080`)**:
   ```powershell
   aws ssm start-session `
     --region ap-southeast-1 `
     --target <EC2_INSTANCE_ID> `
     --document-name AWS-StartPortForwardingSession `
     --parameters "portNumber=8080,localPortNumber=8080"
   ```
   *(Hoặc dạng JSON đã escape cho Windows PowerShell 5.1: `--parameters '{\"portNumber\":[\"8080\"],\"localPortNumber\":[\"8080\"]}'`)*
4. **Truy cập trên trình duyệt**: `http://127.0.0.1:8080`
   - Tài khoản: `duy` (role `admin`), `bao`/`hieu`/`tuan`/`phong` (role `user`).
   - Mật khẩu quản lý bảo mật trong `/opt/cna/config/secrets/airflow_users.json` trên EC2 (không commit vào Git).
5. **Mở đường hầm bổ sung khi cần (trong terminal khác)**:
   - Dashboard (cổng `8090`): thay `8080` bằng `8090`
   - YARN UI (cổng `8088`), HDFS NameNode UI (cổng `9870`), Spark History Server (cổng `18080`)

## Ranh giới tin cậy khi thực thi DAG

- app_dir không còn là tham số có thể thay đổi khi trigger DAG. DAG luôn chạy source tại /opt/cna/releases/app/citation-network-analytics.
- Tài khoản dịch vụ airflow không được sở hữu hoặc có quyền ghi vào deployment directory, các thư mục cha, scripts/ và airflow/dags/. Runtime preflight kiểm tra quyền truy cập hiệu lực và từ chối symlink/writable code paths.
- Cài đặt/cập nhật source phải do release owner hoặc quy trình deployment được kiểm soát thực hiện; không triển khai source từ /opt/cna/shared hoặc workspace thành viên.
- RAW_DIR chỉ được phép nằm dưới /opt/cna/shared/data/raw; đường dẫn symlink hoặc trỏ ra ngoài vùng dữ liệu thô bị từ chối. SHARED_ROOT được pin vào /opt/cna/shared.
- Các tham số numeric được ràng buộc bằng JSON Schema của Airflow; pagerank_tol phải hữu hạn và nằm trong (0, 1].