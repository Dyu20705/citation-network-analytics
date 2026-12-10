# Sổ tay Vận hành EC2 cho CNA

> **Phạm vi:** Quy trình vận hành nhằm duy trì môi trường phát triển EC2 dùng chung đơn nút (`<EC2_INSTANCE_ID>`, `ap-southeast-1`). Đây là máy chủ phát triển dùng chung, không phải cụm production hay cụm sẵn sàng cao (HA).

## 1. Các script vận hành

Repository theo dõi các script kiểm chứng vận hành trong thư mục `ops/ec2/`:

| Script | Mục đích | Mã thoát kỳ vọng |
|---|---|---|
| `ops/ec2/preflight.sh` | Kiểm kê trực tiếp OS, CPU, RAM, đĩa, cổng mạng và phiên bản phần mềm | `0` |
| `ops/ec2/healthcheck.sh` | Kiểm tra sức khỏe toàn bộ nền tảng (được cài trên host tại `/opt/cna/scripts/cna-healthcheck`) | `0` nếu khỏe mạnh, `1` nếu có bất kỳ kiểm tra nào thất bại |
| `ops/ec2/verify-hdfs.sh` | Kiểm chứng NameNode/DataNode, chế độ safe mode OFF, các thư mục `/cna/*`, ghi/đọc/dọn dẹp và Web UI | `0` |
| `ops/ec2/verify-yarn.sh` | Kiểm chứng RM/NM đang hoạt động, 1 nút `RUNNING`, trạng thái hàng đợi và Web UI | `0` |
| `ops/ec2/verify-spark.sh [client\|cluster]` | Kiểm chứng smoke job Spark-on-YARN + History Server | `0` |
| `ops/ec2/verify-airflow.sh` | Kiểm chứng PostgreSQL, các unit `systemd` của Airflow, `/api/v2/monitor/health` và cấu hình bind loopback | `0` |

## 2. Thứ tự khởi động dịch vụ & Quản lý qua systemd

Toàn bộ dịch vụ nền tảng được quản lý nguyên bản bằng `systemd` và được bật tự khởi động cùng hệ thống. Thành viên phát triển **tuyệt đối không** tự tay chạy `start-dfs.sh`, `start-yarn.sh`, `airflow standalone` hoặc `spark-class`.

Thứ tự khởi động / khôi phục:
1. `postgresql.service`
2. `cna-hdfs-namenode.service` -> `cna-hdfs-datanode.service`
3. `cna-yarn-resourcemanager.service` -> `cna-yarn-nodemanager.service`
4. `cna-spark-history.service`
5. `cna-airflow-apiserver.service` -> `cna-airflow-scheduler.service` & `cna-airflow-dag-processor.service`

Các lệnh quản trị thường dùng (chỉ chạy với quyền quản trị `root` / `ubuntu`):

```bash
# Kiểm tra trạng thái toàn bộ dịch vụ nền tảng
systemctl status \
  postgresql \
  cna-hdfs-namenode cna-hdfs-datanode \
  cna-yarn-resourcemanager cna-yarn-nodemanager \
  cna-spark-history \
  cna-airflow-apiserver cna-airflow-scheduler cna-airflow-dag-processor \
  --no-pager

# Xem log của từng dịch vụ
journalctl -u cna-airflow-apiserver -n 100 --no-pager
journalctl -u cna-yarn-resourcemanager -n 100 --no-pager
journalctl -u cna-hdfs-namenode -n 100 --no-pager
```

## 3. Giám sát sức khỏe & Tài nguyên hằng ngày

Chạy từ bất kỳ tài khoản lập trình viên nào:

```bash
/opt/cna/scripts/cna-healthcheck
```

Các lệnh chẩn đoán nhanh:

```bash
free -h && vmstat 1 3
df -h / && hdfs dfsadmin -report | head -n 20
yarn node -list && yarn application -list
ss -tulnp | grep -E ':(5432|8042|8080|8088|9000|9870|18080)\b'
curl -s http://127.0.0.1:8080/api/v2/monitor/health
```

## 4. Xoay vòng log & Vệ sinh dung lượng đĩa

Do ổ đĩa EBS gốc có dung lượng `30 GiB` (`29 GiB` khả dụng), chính sách lưu giữ tự động được áp dụng nghiêm ngặt:

- **journald:** `/etc/systemd/journald.conf.d/cna-journal.conf` giới hạn kích thước journal ở mức `SystemMaxUse=256M`, `SystemKeepFree=4G`, `MaxRetentionSec=14day`.
- **Log Hadoop & Spark:** `/etc/logrotate.d/cna-platform` xoay vòng `/opt/cna/logs/hadoop/*`, `/opt/cna/logs/spark/*` và `/opt/cna/logs/*.log` hằng ngày (7 bản xoay vòng, có nén, kích thước tối đa 50 MiB).
- **Tổng hợp log YARN:** `yarn.log-aggregation.retain-seconds=259200` (3 ngày) và `yarn.nodemanager.disk-health-checker.max-disk-utilization-per-disk-percentage=85.0`.
- **Spark History Server:** Đã bật trình dọn dẹp (`interval=1d`, `maxAge=7d`, `retainedApplications=25`).
- **Log tác vụ Airflow:** `cna-airflow-log-cleanup.timer` chạy hằng ngày để xóa các tệp trong `/opt/cna/airflow/logs` cũ hơn 14 ngày.
- **Ngưỡng cảnh báo healthcheck:** `/opt/cna/scripts/cna-healthcheck` trả về lỗi khi phân vùng `/` đạt mức sử dụng `>= 80%`.

## 5. Triển khai có kiểm soát mã nguồn & DAG đã được review

Sau khi một PR được review và merge vào `main`:
1. Quản trị viên fetch commit SHA đã được review.
2. Quản trị viên triển khai các tệp DAG vào `/opt/cna/releases/dags` với quyền sở hữu `root:cna-dev` và mode `0644`.
3. Quản trị viên cập nhật `/opt/cna/releases/app/citation-network-analytics` với quyền sở hữu `root:cna-dev` và mode `a+rX,go-w`.
4. Kiểm chứng quá trình phân tích cú pháp DAG bằng `journalctl -u cna-airflow-dag-processor -n 50 --no-pager` và xác nhận không có lỗi import.
5. Không bao giờ triển khai các nhánh PR fork chưa được review hoặc thay đổi Data Contract v1.0.0 khi chưa có phê duyệt của Project Lead.

## 6. Quản lý thông tin xác thực Airflow

- Mật khẩu sinh riêng cho từng người dùng được lưu tại `/opt/cna/config/secrets/airflow_users.json` (`airflow:airflow`, `0600`).
- Các secret khi vận hành Airflow (mật khẩu PostgreSQL, khóa Fernet, JWT secret, API secret) được lưu tại `/opt/cna/config/secrets/airflow.env` (`root:airflow`, `0640`).
- **Tuyệt đối không** sao chép, commit hoặc in nội dung các tệp này vào thư mục dùng chung, bản ghi terminal hay PR.
- Để bàn giao thông tin đăng nhập Airflow ban đầu một cách an toàn, chủ dự án gửi riêng từng mật khẩu qua kênh riêng tư (out-of-band) cho từng thành viên tương ứng.

## 7. Dừng, khởi động & Khởi động lại EC2

1. Trước khi dừng (stop) hoặc khởi động lại (reboot) EC2, xác nhận không có job YARN/Spark hay lượt chạy Airflow DAG nào đang thực thi:
   ```bash
   yarn application -list -appStates ACCEPTED,RUNNING
   ```
2. Dừng máy ảo khi cả nhóm không phát triển để giảm thiểu chi phí compute trên AWS.
3. Sau khi khởi động hoặc reboot EC2, chờ khoảng ~90 giây để các dịch vụ `systemd` khởi tạo xong rồi chạy `/opt/cna/scripts/cna-healthcheck`.
4. Không bao giờ chạy `hdfs namenode -format` trên cụm đã được format — thao tác này sẽ phá hủy toàn bộ metadata namespace hiện có của HDFS.

## 8. Bảng tra cứu xử lý sự cố nhanh

| Triệu chứng | Nguyên nhân thường gặp | Hành động xử lý |
|---|---|---|
| Spark job dừng mãi ở trạng thái `ACCEPTED` | Đang có một Spark job khác ở trạng thái `RUNNING` (chính sách tối đa 1 job đồng thời) | Chờ job đang chạy hoàn tất; kiểm tra bằng `yarn application -list` |
| Báo `Permission denied` khi ghi vào `/opt/cna/releases/dags` | Thư mục triển khai được bảo vệ | Hành vi đúng thiết kế; mở PR để triển khai có kiểm soát |
| Báo `Permission denied` trên thư mục gốc HDFS `/` | Cơ chế chặn quyền không phải superuser | Ghi dữ liệu vào `/cna/staging`, `/cna/...` hoặc `/user/<username>` |
| Bị từ chối SSM `start-session` | Chưa kích hoạt MFA hoặc thiếu thẻ tag `SSMSessionRunAs` | Đăng ký MFA trên IAM Console và đăng nhập phiên có MFA |
| Không truy cập được Airflow UI tại `127.0.0.1:8080` | Chưa mở đường hầm SSM port-forwarding hoặc `cna-airflow-apiserver` đang dừng | Khởi tạo phiên SSM port-forwarding; kiểm tra `systemctl status cna-airflow-apiserver` |
