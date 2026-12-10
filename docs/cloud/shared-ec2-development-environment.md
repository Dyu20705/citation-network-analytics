# Môi trường Phát triển EC2 Dùng chung của CNA

> **Phạm vi & Định vị:** Tài liệu này mô tả một **môi trường phát triển dùng chung đơn nút, tối ưu theo tài nguyên** cho năm thành viên cộng tác trên cùng một máy ảo AWS EC2 (`<EC2_INSTANCE_ID>`). Đây **không phải** cụm production hay cụm sẵn sàng cao (HA).

Đối với quy trình vận hành ứng dụng sau khi onboarding, hãy làm theo [Sổ tay Pipeline End-to-End cho 5 Thành viên](five-member-pipeline-runbook.md). Tài liệu đó trình bày chi tiết các bước bàn giao dữ liệu thô, đồ thị HDFS, phân tích đồ thị và tiến hóa, cùng các giới hạn hiện đang chặn việc chạy toàn bộ bộ dữ liệu và điều phối Airflow hoàn chỉnh.

## 1. Tổng quan Môi trường

| Thuộc tính | Giá trị đã xác minh |
|---|---|
| AWS Account | `<AWS_ACCOUNT_ID>` |
| AWS Region / AZ | `ap-southeast-1` / `ap-southeast-1a` (`apse1-az2`) |
| EC2 Instance ID / Tên | `<EC2_INSTANCE_ID>` (`bigdata`) |
| Loại máy ảo (Instance Type) | `m7i-flex.large` (`x86_64`, Intel Xeon Platinum 8488C, 2 vCPU) |
| RAM / Swap | `7,776 MiB` (`7.6 GiB`) RAM / `0 B` Swap |
| Ổ đĩa EBS gốc | `<EBS_VOLUME_ID>` — `30 GiB gp3` (3000 IOPS, 125 MB/s, `Encrypted: false`) |
| Hệ điều hành | Ubuntu `24.04.5 LTS` (Noble Numbat), kernel `7.0.0-1018-aws` |
| Security Group | `<SECURITY_GROUP_ID>` (`launch-wizard-1`) — đã thu hồi quyền ingress công khai trên TCP 9870 và 8088; các giao diện quản trị chỉ truy cập nội bộ |
| Instance Profile | `EC2-SSM-Role` (`AmazonSSMManagedInstanceCore`) |
| Metadata Service | Bắt buộc IMDSv2 (`HttpTokens=required`, `HttpPutResponseHopLimit=2`) |

## 2. Quyền truy cập Nhóm & Ánh xạ Danh tính

Cả năm thành viên phát triển cùng thuộc nhóm IAM `CNA-Project-Team` (`CNA-Project-Team-Policy`, `CNA-Enforce-MFA-For-Users`, `SignInLocalDevelopmentAccess`) và kết nối thông qua AWS Systems Manager Session Manager với chế độ **Run As** được bật (`SSM-SessionManagerRunShell` cấu hình `runAsEnabled: true`, `runAsDefaultUser: ""`).

| Người dùng IAM | Thẻ `SSMSessionRunAs` | Người dùng Linux / UID | Nhóm | Thư mục Home | Thư mục Workspace | Vai trò Airflow |
|---|---|---|---|---|---|---|
| `duy` | `duy` | `duy` (`1001`) | `cna-dev` | `/home/duy` (`0750`) | `/opt/cna/workspaces/duy` (`0750`) | `admin` |
| `bao` | `bao` | `bao` (`1003`) | `cna-dev` | `/home/bao` (`0750`) | `/opt/cna/workspaces/bao` (`0750`) | `user` |
| `hieu` | `hieu` | `hieu` (`1004`) | `cna-dev` | `/home/hieu` (`0750`) | `/opt/cna/workspaces/hieu` (`0750`) | `user` |
| `tuan` | `tuan` | `tuan` (`1005`) | `cna-dev` | `/home/tuan` (`0750`) | `/opt/cna/workspaces/tuan` (`0750`) | `user` |
| `phong` | `phong` | `phong` (`1006`) | `cna-dev` | `/home/phong` (`0750`) | `/opt/cna/workspaces/phong` (`0750`) | `user` |

Các ranh giới bảo mật được áp dụng bắt buộc:
- Không thành viên phát triển nào thuộc nhóm `sudo` hoặc `docker` (`duy` đã được gỡ khỏi `sudo`).
- Không cho phép truy cập shell dùng chung qua `ssm-user` (`runAsDefaultUser` để trống).
- Không lưu trữ GitHub PAT dùng chung hay khóa bí mật SSH dùng chung trên máy ảo.

## 3. Bố cục Thư mục (`/opt/cna`)

```text
/opt/cna/
├── airflow/                 # airflow:airflow (0750) — AIRFLOW_HOME (logs, plugins)
├── config/                  # root:cna-dev    (0755) — cna-env.sh, hadoop.env, bản sao lưu
│   └── secrets/             # root:airflow    (0750) — airflow.env (0640), airflow_users.json (0600 airflow)
├── environments/            # root:cna-dev    (0755, go-w) — các venv Python 3.11 quản lý tập trung
│   ├── project-py311/       # Python 3.11.18 + pytest 9.2.0 + PyYAML 6.0.4 + pyspark 3.5.10
│   └── airflow-3.4/         # Python 3.11.18 + apache-airflow[postgres]==3.4.0 (ràng buộc chính thức)
├── logs/                    # root:cna-dev    (0755) — log tập trung của Hadoop/Spark/Airflow
├── releases/                # root:cna-dev    (0755, go-w) — vùng triển khai được bảo vệ
│   ├── app/                 # Đường dẫn staging bản phát hành đã review (chỉ đọc)
│   ├── dags/                # Thư mục DAG Airflow được bảo vệ (thành viên nhóm không có quyền ghi)
│   ├── hadoop -> /home/hadoop/hadoop-3.5.0
│   └── spark  -> /opt/cna/releases/spark-3.5.10-bin-hadoop3
├── reports/                 # root:cna-dev    (0755) — preflight-baseline.md
├── scripts/                 # root:cna-dev    (0755) — cna-healthcheck, spark-smoke-test.py
├── shared/                  # root:cna-dev    (2775) — thư mục cộng tác dùng chung có setgid
└── workspaces/              # root:cna-dev    (0755) — không gian checkout tách biệt theo từng thành viên
    ├── duy/                 # duy:duy         (0750)
    ├── bao/                 # bao:bao         (0750)
    ├── hieu/                # hieu:hieu       (0750)
    ├── tuan/                # tuan:tuan       (0750)
    └── phong/               # phong:phong     (0750)
```

## 4. Quy trình Onboarding cho Thành viên Phát triển

### Bước 1: Đăng ký MFA và Kết nối qua AWS SSM

1. Đăng nhập vào AWS Management Console bằng tài khoản IAM của bạn (`duy`, `bao`, `hieu`, `tuan` hoặc `phong`), đổi mật khẩu ban đầu nếu được yêu cầu và đăng ký thiết bị MFA ảo.
2. Xác thực AWS CLI trên máy cá nhân (bắt buộc có MFA theo chính sách `CNA-Enforce-MFA-For-Users`).
3. Khởi tạo phiên SSM tương tác (tự động ánh xạ sang tài khoản Linux của bạn qua thẻ `SSMSessionRunAs` và cấu hình đăng nhập bash `/etc/profile.d/cna-dev.sh`):

```bash
aws ssm start-session \
  --region ap-southeast-1 \
  --target <EC2_INSTANCE_ID>
```

Kiểm chứng danh tính và môi trường đã cấu hình sẵn:

```bash
whoami && id && umask
/opt/cna/scripts/cna-healthcheck
```

### Bước 2: Clone Repository vào Workspace Cá nhân

Sử dụng danh tính GitHub cá nhân của bạn (khóa SSH cá nhân trong `~/.ssh` với quyền `chmod 600` hoặc GitHub CLI / credential helper riêng trong thư mục home của bạn). Tuyệt đối không đặt thông tin xác thực trong `/opt/cna/shared`.

```bash
cd /opt/cna/workspaces/"$(whoami)"
git clone git@github.com:Dyu20705/citation-network-analytics.git
cd citation-network-analytics
```

**Không** tạo thêm một thư mục `.venv` trùng lặp bên trong workspace EC2 của bạn. Shell đăng nhập đã tự động đưa `/opt/cna/environments/project-py311/bin`, `$SPARK_HOME/bin`, `$HADOOP_HOME/bin` và `/opt/cna/scripts` vào `PATH`, đồng thời thiết lập sẵn `JAVA_HOME`, `HADOOP_CONF_DIR`, `YARN_CONF_DIR` và `PYSPARK_PYTHON`.

### Bước 3: Chạy Kiểm thử và Spark Smoke Job

```bash
# Bộ kiểm thử gọn nhẹ + kiểm thử Spark trên dữ liệu tổng hợp của repository
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py \
  tests/graph/test_validation.py \
  tests/graph/test_stats.py \
  tests/graph/test_pipeline_integration.py

# Kiểm thử smoke Spark-on-YARN tương tác (chế độ client)
spark-submit --master yarn --deploy-mode client \
  /opt/cna/scripts/spark-smoke-test.py \
  --output "hdfs://localhost:9000/cna/staging/smoke-$(whoami)"
```

### Bước 4: Truy cập các Web UI Nội bộ qua SSM Port Forwarding

Toàn bộ giao diện quản trị chỉ lắng nghe nghiêm ngặt trên `127.0.0.1` và không bao giờ mở công khai ra Internet. Mở đường hầm từ máy trạm của bạn:

| Dịch vụ | Cổng từ xa | Ví dụ lệnh tại máy trạm | URL cục bộ |
|---|---:|---|---|
| Airflow 3.4.0 UI | `8080` | `aws ssm start-session --region ap-southeast-1 --target <EC2_INSTANCE_ID> --document-name AWS-StartPortForwardingSession --parameters '{"portNumber":["8080"],"localPortNumber":["8080"]}'` | `http://127.0.0.1:8080` |
| HDFS NameNode UI | `9870` | `... --parameters '{"portNumber":["9870"],"localPortNumber":["9870"]}'` | `http://127.0.0.1:9870` |
| YARN ResourceManager UI | `8088` | `... --parameters '{"portNumber":["8088"],"localPortNumber":["8088"]}'` | `http://127.0.0.1:8088` |
| Spark History Server UI | `18080` | `... --parameters '{"portNumber":["18080"],"localPortNumber":["18080"]}'` | `http://127.0.0.1:18080` |

### Bước 5: Quy trình Đưa Mã nguồn & DAG lên Triển khai

```text
/opt/cna/workspaces/<dev>/citation-network-analytics (nhánh tính năng)
        │
        ▼
GitHub Pull Request + CI + Code Review
        │
        ▼
Commit đã merge vào main
        │
        ▼
Triển khai có kiểm soát bởi root/admin vào /opt/cna/releases/app và /opt/cna/releases/dags
```

Thành viên phát triển không thể tự chỉnh sửa trực tiếp `/opt/cna/releases/dags` hoặc `/opt/cna/environments/*`.
