# Sổ tay Thao tác Demo Giảng viên (Lecturer Demo Operations Cheatsheet)

> **Tài liệu vận hành trực tiếp (copy-paste) dành cho Project Lead (`duy`) khi trình diễn dự án Citation Network Analytics.**
>
> - **Phạm vi hạ tầng:** Máy chủ phát triển AWS EC2 đơn nút dùng chung `i-0af4810ea7adb57f8` (`Name=bigdata`, `m7i-flex.large`, region `ap-southeast-1`). Đây là **môi trường phát triển đơn nút**, **không phải** cụm production hay cụm sẵn sàng cao (HA) `[VERIFIED_LIVE]`.
> - **Môi trường máy trạm:** Các lệnh cục bộ viết cho **Bash trên Debian/WSL2** (tương thích hoàn toàn trên Linux/macOS).
> - **Thời điểm xác minh Cloud gần nhất:** `2026-12-10T08:24:46Z` – `2026-12-10T08:29:29Z` (tức `15:24` – `15:29` GMT+7 ngày `10/12/2026`) qua AWS CLI & AWS Systems Manager (SSM) `[VERIFIED_LIVE]`.
> - **Mã commit tham chiếu:** `origin/main` = `243269c` (PR #54) `[VERIFIED_REPOSITORY]`; bản triển khai trên EC2 `/opt/cna/releases/app/citation-network-analytics` = `bac12cc` `[VERIFIED_LIVE]`.

### Quy ước nhãn bằng chứng sử dụng trong tài liệu

| Nhãn | Ý nghĩa |
|---|---|
| `VERIFIED_LIVE` | Quan sát trực tiếp trên AWS EC2 / HDFS / YARN / Spark History / Airflow trong đợt xác minh `2026-12-10T08:24Z–08:29Z`. |
| `VERIFIED_REPOSITORY` | Xác nhận trực tiếp từ mã nguồn, báo cáo, hoặc kiểm thử hiện có trong repository. |
| `HISTORICAL_EVIDENCE` | Dựa trên báo cáo/lượt chạy lịch sử trước đó, không phải trạng thái thực thi mới nhất trên cloud. |
| `NOT_IMPLEMENTED` | Chưa được triển khai hoặc chưa có bằng chứng chạy trên cloud. |
| `NOT_VERIFIED` | Chưa kiểm chứng trực tiếp trong phiên này (nêu rõ điều kiện cần để xác minh). |

### Nguyên tắc an toàn khi demo (BẮT BUỘC)

- **Chế độ chỉ đọc (read-only):** Trong buổi demo, chỉ đọc dữ liệu/báo cáo, mở đường hầm SSM port-forwarding, và (nếu cần) bật/tắt tiến trình tạm phía user-space (Dashboard HTTP, HTTP server tạm xem ảnh SVG).
- **TUYỆT ĐỐI KHÔNG CHẠY:** `hdfs namenode -format`, `start-dfs.sh`, `start-yarn.sh`, `airflow standalone`, `airflow db migrate`, hoặc xóa/ghi đè dữ liệu trong `/cna/processed/`, `/cna/graph/v1/runs/`, `/cna/analytics/runs/`.
- **KHÔNG** khởi động lại các dịch vụ `systemd` đang khỏe mạnh, **KHÔNG** chạy lại pipeline AMiner V10 hay PageRank toàn bộ đồ thị trong lúc trình bày (mất ~27 phút), và **KHÔNG** in/mở các tệp bí mật trong `/opt/cna/config/secrets/`.

---

## 1. Quick Start — 2 phút trước buổi demo

Thực hiện đúng 6 bước ngắn gọn sau trước khi giảng viên bắt đầu chấm:

### Bước 1 — Kiểm tra AWS CLI & trạng thái EC2/SSM *(WSL2 Debian cục bộ)*

```bash
aws sts get-caller-identity
aws ssm describe-instance-information \
  --region ap-southeast-1 \
  --filters "Key=InstanceIds,Values=i-0af4810ea7adb57f8" \
  --query "InstanceInformationList[0].{Id:InstanceId,Ping:PingStatus,OS:PlatformName,Ver:PlatformVersion}" \
  --output table
```

Kỳ vọng: `Ping = Online`, `Id = i-0af4810ea7adb57f8`, `OS = Ubuntu`, `Ver = 24.04` `[VERIFIED_LIVE]`.

### Bước 2 — Mở 1 cửa sổ terminal điều khiển EC2 *(WSL2 Debian cục bộ)*

```bash
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8
```

### Bước 3 — Kiểm tra sức khỏe toàn bộ nền tảng trong 5 giây *(EC2 SSM shell)*

```bash
whoami && id
/opt/cna/scripts/cna-healthcheck
```

Kỳ vọng: `OVERALL STATUS: HEALTHY` (9/9 dịch vụ `systemd` `active`, đĩa `/` ở `51% < 80%`, HDFS safe mode `OFF`, 1 YARN NodeManager `RUNNING`, Airflow `metadatabase`/`scheduler`/`dag_processor` `healthy`) `[VERIFIED_LIVE]`.

### Bước 4 — Mở các cửa sổ SSM port-forwarding cho 4 Web UI nền tảng *(mỗi lệnh 1 tab WSL2 Debian cục bộ)*

```bash
# Tab 2 — Airflow UI (http://127.0.0.1:18080)
aws ssm start-session --region ap-southeast-1 --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8080"],"localPortNumber":["18080"]}'

# Tab 3 — HDFS NameNode UI (http://127.0.0.1:19870)
aws ssm start-session --region ap-southeast-1 --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["9870"],"localPortNumber":["19870"]}'

# Tab 4 — YARN ResourceManager UI (http://127.0.0.1:18088)
aws ssm start-session --region ap-southeast-1 --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8088"],"localPortNumber":["18088"]}'

# Tab 5 — Spark History Server UI (http://127.0.0.1:18180)
aws ssm start-session --region ap-southeast-1 --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["18080"],"localPortNumber":["18180"]}'
```

### Bước 5 — Khởi chạy Project Dashboard (chế độ báo cáo đã commit) *(Tab 6 — WSL2 Debian cục bộ tại thư mục repo)*

> Vì trên cloud hiện **chưa có** lượt chạy Stage D Evolution (`/cna/evolution/runs` trống, `/cna/evolution/latest.json` không tồn tại `[VERIFIED_LIVE]`) và bản snapshot `/opt/cna/releases/app/citation-network-analytics` (`bac12cc`) trên EC2 không chứa tệp báo cáo đã commit, cách nhanh và chắc chắn nhất là chạy Dashboard từ bản checkout Git cục bộ trên cổng `18090` (không xung đột Airflow `18080`).

```bash
cd /mnt/d/Src/citation-network-analytics
python3 -m scripts.evolution.dashboard --check
python3 -m scripts.evolution.dashboard --port 18090
```

Mở trình duyệt: `http://127.0.0.1:18090` `[VERIFIED_REPOSITORY]`.

### Bước 6 — Sinh sẵn ảnh SVG mẫu đồ thị trích dẫn trên EC2 *(trong EC2 SSM shell)*

```bash
DEMO_DIR=$(mktemp -d /tmp/cna-demo-svg-XXXXXX)
echo "DEMO_DIR=$DEMO_DIR"
cd /opt/cna/releases/app/citation-network-analytics
python -m scripts.graph.preview \
  --run-dir 'hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd' \
  --output "$DEMO_DIR/citation-sample.svg" \
  --limit 8
python -m http.server 8091 --bind 127.0.0.1 --directory "$DEMO_DIR"
```

Mở thêm 1 tab WSL2 để xem ảnh SVG trên trình duyệt (`http://127.0.0.1:18091/citation-sample.svg`):

```bash
aws ssm start-session --region ap-southeast-1 --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8091"],"localPortNumber":["18091"]}'
```

---

## 2. Tổng quan hệ thống

Kiến trúc thực tế tuân thủ [ADR-0001](../adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md) (**chuẩn hóa trên Python/SQLite + HDFS + YARN + Apache Spark**, đã gỡ bỏ hoàn toàn Java MapReduce, không dùng Docker/Oozie). Sơ đồ dưới đây phản ánh chính xác những gì **đã triển khai và đã thực thi thực tế trên EC2** tính đến `2026-12-10T08:29Z`:

```text
AMiner DBLP-Citation-network V10 (Full Dataset)
        │
        ▼
[Stage A — Data Engineering]  (VERIFIED_LIVE trên EC2: 2026-12-07)
  Python 3.11.18 streaming parser + SQLite disk index (scripts/prepare_graph_data.py)
  → 3,079,007 bài báo · 25,166,994 cạnh nội bộ · 0 lỗi parse · 0 quarantine
        │
        ▼
[HDFS — Hadoop 3.5.0]  (VERIFIED_LIVE trên EC2: hdfs://localhost:9000)
  /cna/processed/aminer-dblp-v10-v1.0.0-20261207/ (papers_clean.jsonl 3.3G + citation_edges_internal.jsonl 2.8G)
        │
        ▼
[Stage B — Spark Graph Construction trên YARN]  (VERIFIED_LIVE trên EC2: 2026-12-07)
  PySpark 3.5.10 (app: application_1796603992104_0007, 905.6s, SUCCESS / PASS)
  → /cna/graph/v1/runs/run_id=20261207T064038Z-...-0182f2f00cfd/ (27 node parts + 23 edge parts)
  → Chiều trích dẫn đã phê duyệt: citing_paper_id ──> cited_paper_id
        │
        ▼
[Stage C — PySpark Graph Analytics trên YARN]  (VERIFIED_LIVE trên EC2: 2026-12-10)
  PySpark 3.5.10 (app: application_1796733313458_0004, 1,619.2s, 360/360 Spark jobs SUCCEEDED)
  → Degree (in/out/total, 353,474 isolated) + PageRank CONVERGED (iter=50, L1=8.84e-7 < 1e-6)
  → /cna/analytics/runs/20261210T061206Z-...-8ed88761ad5e/paper_metrics (64 Parquet parts + _SUCCESS)
  → /cna/analytics/latest.json + /opt/cna/shared/reports/analytics/20261207T064038Z-.../
        │
        ├─────────────────────────────────────────────────────────────┐
        ▼                                                             ▼
[Stage D — Evolution trên Cloud]                             [Dashboard & Trực quan hóa hiện có]
  Mã nguồn + test đã có (VERIFIED_REPOSITORY)                 • Graph Preview SVG mẫu (VERIFIED_LIVE trên EC2)
  NHƯNG CHƯA CHẠY FULL CLOUD (NOT_IMPLEMENTED/NOT_YET_RUN)      scripts.graph.preview đọc trực tiếp từ HDFS
  (/cna/evolution/runs rỗng; latest.json chưa tồn tại)        • Dashboard báo cáo đã commit (VERIFIED_REPOSITORY)
                                                                scripts.evolution.dashboard (chế độ Git reports)

[Lớp Điều phối — Apache Airflow 3.4.0 + PostgreSQL 16.16]  (VERIFIED_LIVE trên EC2)
  • Dịch vụ nền tảng khỏe mạnh (apiserver, scheduler, dag-processor active; 0 import errors)
  • cna_platform_smoke_test: DAG kiểm thử nền tảng (đã chạy 1 lần success ngày 2026-12-03)
  • cna_citation_pipeline: đã đặt tệp trên EC2 (/opt/cna/releases/dags/) nhưng 0 lượt chạy & CHƯA commit lên origin/main
```

---

## 3. Kết nối Cloud (AWS EC2 & SSM)

### 3.1. Xác định chính xác máy chủ EC2 đích *(WSL2 Debian cục bộ)*

Không cần nhớ thủ công hay đoán Instance ID; có thể tra cứu xác định theo tag `Name=bigdata` hoặc dùng trực tiếp ID đã xác minh `i-0af4810ea7adb57f8` `[VERIFIED_LIVE]`:

```bash
# Kiểm tra danh tính AWS CLI hiện tại (yêu cầu phiên đã xác thực MFA)
aws sts get-caller-identity

# Tự động lấy Instance ID theo tag Name=bigdata (trả về đúng 1 ID duy nhất)
export CNA_EC2_ID=$(aws ec2 describe-instances \
  --region ap-southeast-1 \
  --filters "Name=tag:Name,Values=bigdata" "Name=instance-state-name,Values=running" \
  --query "Reservations[].Instances[].InstanceId" \
  --output text)
echo "CNA_EC2_ID=$CNA_EC2_ID"

# Xác nhận SSM Managed Node đang Online
aws ssm describe-instance-information \
  --region ap-southeast-1 \
  --filters "Key=InstanceIds,Values=${CNA_EC2_ID}" \
  --query "InstanceInformationList[].{Id:InstanceId,Ping:PingStatus,IP:IPAddress,OS:PlatformName,Ver:PlatformVersion,Agent:AgentVersion}" \
  --output table
```

**Giá trị đã xác minh (`2026-12-10T08:24Z`) `[VERIFIED_LIVE]`:**
- Instance ID: `i-0af4810ea7adb57f8`
- Tag `Name`: `bigdata` · Instance Type: `m7i-flex.large` · AZ: `ap-southeast-1a`
- Private IP / Hostname: `172.31.37.189` / `ip-172-31-37-189.ap-southeast-1.compute.internal`
- SSM PingStatus: `Online` · SSM Agent: `3.3.4793.0`

### 3.2. Mở phiên terminal SSM tương tác *(WSL2 Debian cục bộ)*

```bash
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8
```

### 3.3. Xác minh danh tính Linux và kiểm tra sức khỏe nền tảng *(EC2 SSM shell)*

```bash
whoami && id && umask
/opt/cna/scripts/cna-healthcheck
```

### 3.4. Thoát phiên SSM an toàn *(EC2 SSM shell)*

```bash
exit
```

*(Thoát phiên SSM chỉ đóng shell tương tác, không ảnh hưởng tới các dịch vụ `systemd` trên EC2.)*

### 3.5. Quy trình khởi động thủ công nếu EC2 đang `stopped` *(TÙY CHỌN — CHỈ DÙNG KHI MÁY ĐANG TẮT)*

> **CẢNH BÁO CHI PHÍ AWS:** Chỉ chạy lệnh bên dưới nếu `aws ec2 describe-instances` báo `State = stopped`. Khởi động EC2 sẽ phát sinh phí compute (`m7i-flex.large`, region `ap-southeast-1`). **Không** tự động chạy trong kịch bản thông thường; nhớ dừng máy (chỉ khi không có job YARN/Airflow chạy) sau khi hoàn tất bảo vệ nếu nhóm muốn tiết kiệm chi phí.

```bash
# Kiểm tra trạng thái trước
aws ec2 describe-instances \
  --region ap-southeast-1 \
  --instance-ids i-0af4810ea7adb57f8 \
  --query "Reservations[0].Instances[0].State.Name" --output text

# CHỈ CHẠY NẾU TRẠNG THÁI LÀ "stopped":
aws ec2 start-instances --region ap-southeast-1 --instance-ids i-0af4810ea7adb57f8
aws ec2 wait instance-running --region ap-southeast-1 --instance-ids i-0af4810ea7adb57f8
# Chờ thêm ~90 giây để 9 dịch vụ systemd tự khởi động, sau đó kiểm tra SSM Online và chạy cna-healthcheck
```

---

## 4. Trình khởi chạy Web UI (UI Launcher)

Mọi giao diện quản trị trên EC2 đều ràng buộc chặt vào loopback `127.0.0.1` (`[VERIFIED_LIVE]` qua `ss -tulnp`), **không mở công khai ra Internet**. Sử dụng cổng cục bộ riêng biệt (`18080`, `19870`, `18088`, `18180`, `18090`, `18091`) để tránh hoàn toàn xung đột cổng (đặc biệt giữa Airflow `8080` và Dashboard).

| Dịch vụ | Cổng trên EC2 | Cổng cục bộ | URL mở trên trình duyệt | Trạng thái xác minh | Nội dung trình diễn cho giảng viên |
|---|---:|---:|---|---|---|
| **Airflow 3.4.0 UI** | `8080` | `18080` | `http://127.0.0.1:18080` | `VERIFIED_LIVE` (HTTP `200`) | 2 DAG đã nạp (`cna_platform_smoke_test`, `cna_citation_pipeline`), 0 import errors, lịch sử chạy smoke test |
| **HDFS NameNode UI** | `9870` | `19870` | `http://127.0.0.1:19870` | `VERIFIED_LIVE` (HTTP `302` → UI) | Overview dung lượng (`76.45 GB` configured, `13.04 GB` DFS Used), 1 Live DataNode, duyệt cây thư mục `/cna` |
| **YARN ResourceManager UI** | `8088` | `18088` | `http://127.0.0.1:18088` | `VERIFIED_LIVE` (HTTP `302` → UI) | 1 Active NodeManager (`3072 MiB` / `2 vcores`), hàng đợi Capacity Scheduler, trạng thái tài nguyên hiện tại |
| **Spark History Server UI** | `18080` | `18180` | `http://127.0.0.1:18180` | `VERIFIED_LIVE` (HTTP `200`) | Lịch sử các Spark job đã hoàn tất: Stage C (`application_1796733313458_0004`, 360/360 jobs) & Stage B (`application_1796603992104_0007`) |
| **Project Dashboard** *(chế độ Git reports — cục bộ)* | — *(chạy local)* | `18090` | `http://127.0.0.1:18090` | `VERIFIED_REPOSITORY` (HTTP `200`) | KPI toàn kho (`3,079,007` papers / `25,166,994` edges), histogram bậc, bảng Top 20 (`n_citation_source`, `in_degree`, `pagerank`), bảng nguồn gốc |
| **Project Dashboard** *(tùy chọn chạy từ EC2)* | `8090` | `18090` | `http://127.0.0.1:18090` | `NOT_VERIFIED` *(cần clone `main` vào workspace `duy` hoặc chạy Stage D)* | Chỉ dùng nếu muốn chuyển tiếp từ EC2 thay vì chạy trực tiếp trên WSL2 |
| **Citation Graph Preview SVG** *(HTTP server tạm)* | `8091` | `18091` | `http://127.0.0.1:18091/citation-sample.svg` | `VERIFIED_LIVE` (sinh SVG thành công `4.7K`) | Ảnh SVG **mẫu 8 cạnh** có hướng `citing_paper_id → cited_paper_id` từ lượt chạy đồ thị thật trên HDFS |

### Lệnh mở từng đường hầm SSM *(mỗi đường hầm mở trên 1 cửa sổ terminal WSL2 riêng)*

```bash
# 1. Airflow UI -> mở http://127.0.0.1:18080
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8080"],"localPortNumber":["18080"]}'
```

```bash
# 2. HDFS NameNode UI -> mở http://127.0.0.1:19870
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["9870"],"localPortNumber":["19870"]}'
```

```bash
# 3. YARN ResourceManager UI -> mở http://127.0.0.1:18088
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8088"],"localPortNumber":["18088"]}'
```

```bash
# 4. Spark History Server UI -> mở http://127.0.0.1:18180
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["18080"],"localPortNumber":["18180"]}'
```

```bash
# 5. (Tùy chọn) Citation Graph Preview SVG -> mở http://127.0.0.1:18091/citation-sample.svg
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8091"],"localPortNumber":["18091"]}'
```

```bash
# 6. (Chỉ dùng nếu chạy Dashboard trên EC2 cổng 8090) -> mở http://127.0.0.1:18090
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8090"],"localPortNumber":["18090"]}'
```

> **Cách đóng đường hầm an toàn:** Nhấn `Ctrl+C` trong cửa sổ terminal tương ứng. Thao tác này chỉ đóng kênh port-forwarding trên máy trạm, **không làm dừng bất kỳ dịch vụ nào trên EC2**.

---

## 5. Bộ lệnh Demo trực tiếp (Live Demo Command Deck)

### 5.1. Sức khỏe hệ thống (System Health)

#### Lệnh 5.1.1 — Chạy kiểm tra sức khỏe tổng hợp toàn nền tảng
- **Mục đích:** Chứng minh toàn bộ 9 dịch vụ nền tảng, RAM/đĩa, HDFS, YARN, Spark History và Airflow đều đang khỏe mạnh.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  /opt/cna/scripts/cna-healthcheck
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - `Root filesystem usage is 51% (< 80% threshold)` (`39G / 77G`, trống `38G`).
  - `9/9` dịch vụ `systemd` báo `is active`.
  - `HDFS safe mode is OFF`, `YARN reports 1 RUNNING NodeManager(s)`, `Spark History Server ... HTTP 200`, `Airflow API ... metadatabase, scheduler, dag_processor healthy`.
  - Dòng cuối cùng: `OVERALL STATUS: HEALTHY` (mã thoát `0`).
- **Giải thích cho giảng viên:** *"Nhóm viết sẵn script healthcheck hợp nhất kiểm tra tự động từ OS, PostgreSQL, HDFS, YARN, Spark History đến Airflow API chỉ trong một lệnh."*

#### Lệnh 5.1.2 — Xem trạng thái 9 systemd units và cấu hình bind loopback
- **Mục đích:** Chứng minh mọi dịch vụ chạy native qua `systemd` (không dùng Docker/script khởi động tay) và các cổng quản trị chỉ bind `127.0.0.1`.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  systemctl status \
    postgresql \
    cna-hdfs-namenode cna-hdfs-datanode \
    cna-yarn-resourcemanager cna-yarn-nodemanager \
    cna-spark-history \
    cna-airflow-apiserver cna-airflow-scheduler cna-airflow-dag-processor \
    --no-pager
  ss -tulnp | grep -E ':(5432|8042|8080|8088|9000|9870|18080)\b'
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:** Cả 9 unit ở trạng thái `active (running)`; mọi cổng `5432`, `8042`, `8080`, `8088`, `9000`, `9870`, `18080` đều lắng nghe trên `127.0.0.1` (hoặc `[::ffff:127.0.0.1]:18080`), không có `0.0.0.0`.
- **Giải thích cho giảng viên:** *"Mọi dịch vụ Big Data được quản lý bằng systemd để tự phục hồi sau reboot, và toàn bộ UI nội bộ chỉ bind loopback, truy cập an toàn qua AWS SSM thay vì mở port public."*

#### Lệnh 5.1.3 — Kiểm tra nhanh HTTP status các Web UI nội bộ từ EC2
- **Mục đích:** Xác nhận 4 Web UI phản hồi đúng ngay tại host trước khi kiểm tra trình duyệt.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  printf "Airflow UI:      %s\n" "$(curl -sS -o /dev/null -w '%{http_code}' http://127.0.0.1:8080/)"
  printf "HDFS NameNode:   %s\n" "$(curl -sS -o /dev/null -w '%{http_code}' http://127.0.0.1:9870/)"
  printf "YARN RM:         %s\n" "$(curl -sS -o /dev/null -w '%{http_code}' http://127.0.0.1:8088/)"
  printf "Spark History:   %s\n" "$(curl -sS -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/)"
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:** Airflow `200`, HDFS NameNode `302`, YARN RM `302`, Spark History `200`.
- **Giải thích cho giảng viên:** *"HDFS và YARN trả 302 để chuyển hướng về trang UI chính (`dfshealth.html`, `/cluster`); Airflow và Spark History trả trực tiếp 200."*

---

### 5.2. Hadoop / HDFS

#### Lệnh 5.2.1 — Kiểm tra sức khỏe HDFS, Safe Mode và dung lượng DataNode
- **Mục đích:** Trình diễn trạng thái filesystem HDFS, số block lỗi = 0 và dung lượng lưu trữ thực tế.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  hdfs dfsadmin -safemode get
  hdfs dfsadmin -report | head -n 30
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - `Safe mode is OFF`
  - `Configured Capacity: 76.45 GB`, `Present Capacity: 50.64 GB`, `DFS Used: 13.04 GB (25.75%)`, `DFS Remaining: 37.60 GB`
  - `Under replicated blocks: 0`, `Corrupt replicas: 0`, `Missing blocks: 0`.
- **Giải thích cho giảng viên:** *"HDFS 3.5.0 đang chạy ổn định, lưu khoảng 13 GB dữ liệu dự án (dữ liệu chuẩn hóa + đồ thị + analytics + Spark logs), không có block hỏng hay thiếu."*

#### Lệnh 5.2.2 — Duyệt cấu trúc thư mục dự án trên HDFS
- **Mục đích:** Cho giảng viên thấy bố cục lưu trữ rõ ràng theo từng giai đoạn (Stage A → B → C → D) và Spark event logs.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  hdfs dfs -ls -h /cna
  hdfs dfs -ls -h /cna/processed/aminer-dblp-v10-v1.0.0-20261207
  hdfs dfs -ls -h /cna/graph/v1/runs
  hdfs dfs -ls -h /cna/analytics
  hdfs dfs -ls -h /cna/analytics/runs
  hdfs dfs -ls -h /cna/evolution/runs
  ```
- **Kết quả kỳ vọng & ý nghĩa từng thư mục `[VERIFIED_LIVE]`:**
  - `/cna/processed/aminer-dblp-v10-v1.0.0-20261207`: Gói bàn giao chuẩn hóa Stage A (`papers_clean.jsonl` `3.3 G`, `citation_edges_internal.jsonl` `2.8 G`, `manifest.json` `2.9 K`, `reference_targets_unresolved.jsonl` `0 B`).
  - `/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd`: Lượt dựng đồ thị Stage B đã công bố bất biến (27 node parts + 23 edge parts).
  - `/cna/analytics/latest.json` và `/cna/analytics/runs/`: Có 2 lượt chạy; lượt mới nhất `20261210T061206Z-bac12cc9ec48-4728fa80-bb7a-493b-a6d4-8ed88761ad5e` (`CONVERGED`) chứa `paper_metrics/` (64 tệp `.snappy.parquet` + `_SUCCESS`).
  - `/cna/evolution/runs`: Hiện **trống** (chưa có lượt chạy Stage D trên cloud).
- **Giải thích cho giảng viên:** *"Mỗi giai đoạn lưu vào vùng bất biến riêng trên HDFS và bàn giao bằng manifest JSON kèm checksum, tuyệt đối không ghi đè dữ liệu cũ."*

#### Lệnh 5.2.3 — Đọc trực tiếp Graph Manifest, Graph Validation và Graph Stats từ HDFS
- **Mục đích:** Chứng minh kiểm định chất lượng đồ thị toàn bộ V10 (`3,079,007` nút, `25,166,994` cạnh, `0` lỗi).
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  GRAPH_RUN="hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd"
  hdfs dfs -cat "$GRAPH_RUN/reports/graph_stats.json"
  hdfs dfs -cat "$GRAPH_RUN/reports/graph_validation.json"
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - `validation_status: "SUCCESS"`, `integrity_status: "PASS"`
  - `node_count: 3079007`, `valid_edge_count: 25166994`, `published_edge_count: 25166994`, `unresolved_reference_count: 0`
  - `density: 2.654667507029853e-06`
  - Toàn bộ 11 bộ đếm lỗi (`duplicate_node_count`, `self_loop_count`, `duplicate_edge_count`, `dangling_source_count`, `dangling_target_count`, ...) đều bằng `0`.
- **Giải thích cho giảng viên:** *"Trước khi công bố đồ thị sang `runs/`, PySpark kiểm định đủ 11 bất biến toàn vẹn; bất kỳ tự khuyên, cạnh trùng hay đầu mút treo nào sẽ chuyển lượt chạy vào `failed/` thay vì công bố."*

---

### 5.3. YARN

#### Lệnh 5.3.1 — Kiểm tra NodeManager và danh sách ứng dụng đang hoạt động trên YARN
- **Mục đích:** Cho thấy YARN ResourceManager và NodeManager đang sẵn sàng và không có job treo/chạy ngầm.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  yarn node -list
  yarn application -list
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - `Total Nodes:1` → `ip-172-31-37-189.ap-southeast-1.compute.internal:37955` trạng thái `RUNNING`, `0` container đang chạy.
  - `yarn application -list`: `Total number of applications ...: 0` (hệ thống đang rảnh, an toàn cho demo).
- **Giải thích cho giảng viên:** *"Trên máy đơn nút 2 vCPU / 7.6 GiB RAM, YARN NodeManager được giới hạn 3072 MiB / 2 vcores và Capacity Scheduler chỉ cho chạy tối đa 1 Spark job mỗi lần để tránh OOM."*

> **Lưu ý quan trọng khi demo YARN `[VERIFIED_LIVE]`:** Do YARN ResourceManager không cấu hình Timeline Server, lệnh `yarn application -list -appStates ALL` và `yarn application -status application_1796733313458_0004` sẽ báo `0` ứng dụng / không tồn tại sau khi RM khởi động lại. Để xem lịch sử ứng dụng Spark đã hoàn tất, **luôn dùng Spark History Server** (Mục 5.4 bên dưới).

---

### 5.4. Spark & Spark History

#### Lệnh 5.4.1 — Liệt kê các Spark event logs bền vững trên HDFS
- **Mục đích:** Chứng minh toàn bộ lịch sử thực thi Spark (Stage B, Stage C, các lượt UAT) được lưu bền vững trên HDFS tại `/spark-logs`.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  hdfs dfs -ls -h /spark-logs | tail -n 15
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:** Tổng cộng `32` tệp event log, nổi bật gồm:
  - `/spark-logs/application_1796733313458_0004` (`76.0 M`, user `tuan`, `2026-12-10 06:39`) — **Stage C Analytics hội tụ (authoritative)**
  - `/spark-logs/application_1796733313458_0002` (`126.4 M`, user `tuan`, `2026-12-09 05:24`) — Stage C trước tối ưu (20 vòng, chưa hội tụ)
  - `/spark-logs/application_1796603992104_0007` (`5.8 M`, user `hieu`, `2026-12-07 06:55`) — **Stage B Full Graph Validation**
- **Giải thích cho giảng viên:** *"Khi Spark chạy trên YARN, mọi sự kiện job/stage/task được ghi bền vững vào `hdfs:///spark-logs`; Spark History Server đọc trực tiếp thư mục này nên lịch sử không bao giờ mất ngay cả khi YARN RM khởi động lại."*

#### Lệnh 5.4.2 — Tra cứu chi tiết 2 ứng dụng Spark chính thức qua Spark History REST API
- **Mục đích:** Cho thấy bằng chứng trực tiếp từ Spark History Server cho Stage B (`application_1796603992104_0007`) và Stage C (`application_1796733313458_0004`), bao gồm tỷ lệ `360/360` Spark jobs thành công.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  # Thông tin chi tiết Stage C (Analytics hội tụ)
  curl -sS http://127.0.0.1:18080/api/v1/applications/application_1796733313458_0004 | python -m json.tool

  # Đếm số Spark jobs SUCCEEDED vs FAILED của Stage C
  curl -sS http://127.0.0.1:18080/api/v1/applications/application_1796733313458_0004/jobs \
    | python -c "import json,sys; j=json.load(sys.stdin); print('total_jobs:', len(j), 'succeeded:', sum(x['status']=='SUCCEEDED' for x in j), 'failed:', sum(x['status']!='SUCCEEDED' for x in j))"

  # Thông tin chi tiết Stage B (Dựng & kiểm định đồ thị)
  curl -sS http://127.0.0.1:18080/api/v1/applications/application_1796603992104_0007 | python -m json.tool
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - `application_1796733313458_0004`: `sparkUser: "tuan"`, `completed: true`, `appSparkVersion: "3.5.10"`, `duration: 1617810 ms` (~27 phút), **`total_jobs: 360 succeeded: 360 failed: 0`**.
  - `application_1796603992104_0007`: `name: "DirectedCitationGraphValidation"`, `sparkUser: "hieu"`, `completed: true`, `duration: 903964 ms` (~15 phút).
- **Giải thích cho giảng viên:** *"Mở Spark History UI tại `http://127.0.0.1:18180` và bấm vào `application_1796733313458_0004` để thấy đầy đủ DAG thực thi của 360 Spark jobs (50 vòng PageRank + Degree + Comparison) hoàn tất 100% không có job lỗi."*

---

### 5.5. Apache Airflow

> **Báo cáo trung thực về trạng thái Airflow (`2026-12-10T08:24Z`) `[VERIFIED_LIVE]`:**
> 1. Nền tảng Airflow `3.4.0` (PostgreSQL `16.16`) đang **chạy khỏe mạnh** (`0` import errors).
> 2. Trên EC2 `/opt/cna/releases/dags/` hiện có **2 tệp DAG** (đều ở trạng thái `is_paused=true`, đã parse thành công):
>    - `cna_platform_smoke_test.py` (`dag_id="cna_platform_smoke_test"`): DAG kiểm thử hạ tầng (4 task: `check_python_runtime → check_hdfs_connectivity → submit_synthetic_spark_job → verify_spark_output`). Đã chạy thực tế trên cloud ngày `2026-12-03`: 1 lần `failed` (`14:14Z`) và 1 lần **`success`** (`14:23Z–14:24Z`). **Đây là smoke test hạ tầng, KHÔNG phải pipeline nghiên cứu.**
>    - `cna_citation_pipeline.py` (`dag_id="cna_citation_pipeline"`): DAG điều phối end-to-end (8 task từ `preflight_check` đến `publish_run_lineage_summary`) đã được đặt tệp lên EC2 ngày `2026-12-10 06:09Z` và parse không lỗi, **NHƯNG có `0` lượt chạy (`dag_run` trống) và CHƯA được commit/merge lên `origin/main`**.
> 3. **Tuyệt đối không tuyên bố** rằng toàn bộ pipeline nghiên cứu full V10 đã chạy tự động qua Airflow (các Stage A, B, C hiện tại được chạy tuần tự qua CLI và có đầy đủ manifest truy vết).

#### Lệnh 5.5.1 — Kiểm tra sức khỏe Airflow API v2
- **Mục đích:** Xác minh `metadatabase`, `scheduler` và `dag_processor` của Airflow đều đang `healthy`.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  curl -sS http://127.0.0.1:8080/api/v2/monitor/health | python -m json.tool
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - `metadatabase.status = "healthy"`
  - `scheduler.status = "healthy"` (heartbeat mới nhất cách vài giây)
  - `dag_processor.status = "healthy"`
  - `triggerer.detailed_status = "down"` *(cố ý không bật để tiết kiệm ~200 MiB RAM vì không dùng deferrable operator — hoàn toàn bình thường)*.
- **Giải thích cho giảng viên:** *"Airflow 3.4.0 dùng PostgreSQL 16 làm metadata DB; ba thành phần cốt lõi đều healthy. Triggerer được tắt có chủ đích để tối ưu RAM cho máy chủ đơn nút."*

#### Lệnh 5.5.2 — Kiểm tra danh sách tệp DAG đã triển khai trên EC2 *(chỉ đọc, không đụng secret)*
- **Mục đích:** Cho thấy các tệp DAG nằm trong thư mục được bảo vệ `/opt/cna/releases/dags` (chỉ `root` được ghi, nhóm `cna-dev` chỉ đọc) và cấu trúc task thực tế.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  ls -la /opt/cna/releases/dags
  grep -nE 'dag_id=|task_id=' /opt/cna/releases/dags/*.py
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - Hai tệp `cna_platform_smoke_test.py` (`2,324` bytes, 4 task) và `cna_citation_pipeline.py` (`30,608` bytes, 8 task).
- **Giải thích cho giảng viên:** *"Thư mục DAG được khóa quyền `root:cna-dev 0644` để lập trình viên không sửa nóng DAG ngoài quy trình PR. Hiện `cna_platform_smoke_test` đã xác minh luồng Airflow→HDFS→Spark→YARN, còn `cna_citation_pipeline` đã nạp hợp lệ (0 lỗi import) nhưng chưa chạy thực thi."*

> **Lưu ý về CLI `airflow dags list` đối với tài khoản `duy` `[VERIFIED_LIVE]`:** Tài khoản lập trình viên (`duy`, không có `sudo`) cố ý không có quyền đọc `/opt/cna/config/secrets/airflow.env` (chứa chuỗi kết nối PostgreSQL). Do đó, nếu `duy` gõ trực tiếp `airflow dags list` sẽ bị lỗi `Database migration required` (do Airflow rơi về SQLite cục bộ trống). **Không bao giờ chạy `airflow db migrate`!** Hãy xem danh sách DAG, Graph, Runs và Import Errors trực tiếp qua **Airflow Web UI** (`http://127.0.0.1:18080`).

#### Quy trình đăng nhập Airflow Web UI
1. Mở đường hầm SSM cổng `8080 → 18080` (Mục 4).
2. Truy cập `http://127.0.0.1:18080` trên trình duyệt.
3. Đăng nhập bằng tài khoản `duy` (vai trò `admin`) và mật khẩu cá nhân đã được bàn giao riêng (out-of-band) từ bước thiết lập nền tảng. *(Không bao giờ lưu, sao chép hay in mật khẩu từ `/opt/cna/config/secrets/airflow_users.json` ra terminal hay tài liệu.)*

---

### 5.6. Project Dashboard

#### Thực trạng nguồn dữ liệu Dashboard (`2026-12-10T08:29Z`)
- **Chế độ Cloud Stage D Evolution (`--latest hdfs://localhost:9000/cna/evolution/latest.json`):** **CHƯA KHẢ DỤNG** `[VERIFIED_LIVE]`. Kiểm tra trực tiếp trên HDFS cho thấy `/cna/evolution/runs` rỗng và `/cna/evolution/latest.json` không tồn tại. Không giả lập hay gọi nhầm sang dữ liệu mẫu.
- **Chế độ Báo cáo đã commit (`RepositoryReportStore`):** **KHẢ DỤNG & ĐÃ KIỂM CHỨNG** `[VERIFIED_REPOSITORY]` (HTTP `200`, `17,394` bytes HTML + `/api/meta` HTTP `200`).
  - **Cảnh báo quan trọng khi chạy trên EC2 `[VERIFIED_LIVE]`:** Bản phát hành `/opt/cna/releases/app/citation-network-analytics` (`bac12cc`) trên EC2 bị lỗi `git cat-file blob ... returned non-zero exit status 128` vì commit snapshot cũ đó không chứa `reports/analytics/degree_distribution.json`. Do đó, **hãy chạy Dashboard trực tiếp trên máy trạm cục bộ** (hoặc từ một bản `git clone` nhánh `main` đầy đủ trong `/opt/cna/workspaces/duy/citation-network-analytics`).
  - **Minh bạch nội dung hiển thị:** Chế độ này đọc trực tiếp 4 Git blob đã commit từ `HEAD` (`reports/analytics/degree_distribution.json`, `ranking_comparison.md`, `analytics_execution_report.md`, `reports/graph/graph_manifest.json`) — **không phải** lượt chạy Evolution trực tiếp từ HDFS. Trên `origin/main` (`243269c`), báo cáo `reports/analytics/*` là mốc Local Spark ngày `2026-12-01` (`NOT_CONVERGED`, 10 vòng); còn kết quả PageRank hội tụ trên cloud (`2026-12-10`, `CONVERGED`, 50 vòng) xem trực tiếp tại Mục 5.8 và `results/cloud_snapshot_20261210/`. *(Lưu ý: `RepositoryReportStore` chỉ nhận thay đổi sau khi các tệp báo cáo được commit vào Git `HEAD`.)*

#### Lệnh 5.6.1 — Kiểm tra và khởi chạy Dashboard chế độ báo cáo đã commit *(Khuyến nghị — WSL2 Debian cục bộ)*
- **Mục đích:** Mở giao diện Web Dashboard (thuần thư viện chuẩn Python, không cần Spark) để giảng viên tương tác trực tiếp với biểu đồ phân phối bậc và bảng xếp hạng Top 20.
- **Nơi chạy:** WSL2 Debian cục bộ (tại thư mục repository).
- **Lệnh:**
  ```bash
  cd /mnt/d/Src/citation-network-analytics
  python3 -m scripts.evolution.dashboard --check
  python3 -m scripts.evolution.dashboard --port 18090
  ```
- **Xác minh sẵn sàng (mở tab WSL2 khác hoặc xem trình duyệt):**
  ```bash
  curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18090/
  curl -sS http://127.0.0.1:18090/api/meta | python3 -m json.tool | head -n 25
  ```
- **Kết quả kỳ vọng `[VERIFIED_REPOSITORY]`:**
  - `--check` in `Ready: <analytics_run_id>` (mã thoát `0`).
  - Khởi chạy in `Dashboard: http://127.0.0.1:18090`, trả HTTP `200`, mở trình duyệt tại `http://127.0.0.1:18090`.
- **Dừng an toàn:** Nhấn `Ctrl+C` trong cửa sổ đang chạy dashboard.
- **Giải thích cho giảng viên:** *"Dashboard chạy bằng thư viện chuẩn Python, không cần Spark khi phục vụ web. Hiện đang chạy chế độ đọc báo cáo đã commit trên Git kèm bảng truy vết SHA-256 (do Stage D Evolution trên HDFS chưa chạy bản full). Dashboard cho phép đổi giữa in-degree/out-degree/total-degree, thang tuyến tính/log(1+n), và lọc Top 20 bài báo theo 3 tiêu chí."*

#### Lệnh 5.6.2 — (Tùy chọn) Kiểm tra lệnh Cloud-backed Evolution khi Stage D đã chạy xong sau này
- **Mục đích:** Chỉ dùng **sau khi** Stage D chạy thành công và ghi `/cna/evolution/latest.json` trên HDFS.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  python -m scripts.evolution.dashboard \
    --check \
    --latest 'hdfs://localhost:9000/cna/evolution/latest.json'
  # Chỉ chạy dòng dưới nếu --check trả về "Ready: ...":
  python -m scripts.evolution.dashboard \
    --latest 'hdfs://localhost:9000/cna/evolution/latest.json' \
    --port 8090
  ```
- **Trạng thái hiện tại:** `NOT_IMPLEMENTED` / `NOT_YET_RUN` trên cloud (sẽ báo lỗi không tìm thấy `latest.json` nếu chạy vào lúc `2026-12-10T08:29Z`).

---

### 5.7. Trực quan hóa đồ thị trích dẫn (Citation Graph Visualization)

> **Lưu ý minh bạch:** `scripts.graph.preview` đọc streaming tối đa `--limit` cạnh đầu tiên (mặc định `8`, tối đa `12`) để vẽ **ảnh mẫu minh họa cấu trúc và chiều trích dẫn** (`citing_paper_id → cited_paper_id`), **KHÔNG phải** toàn bộ đồ thị 25.17 triệu cạnh. Toàn bộ kích thước đồ thị (`3,079,007` nút, `25,166,994` cạnh) được in trên tiêu đề ảnh từ `graph_manifest.json` đã kiểm định.

#### Lệnh 5.7.1 — Sinh ảnh SVG mẫu 8 cạnh trực tiếp từ lượt chạy HDFS thật trên EC2
- **Mục đích:** Tạo nhanh (2–3 giây, không tốn tài nguyên Spark) tệp SVG đồ thị có hướng từ dữ liệu thật đã công bố trên HDFS.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  DEMO_DIR=$(mktemp -d /tmp/cna-demo-svg-XXXXXX)
  echo "DEMO_DIR=$DEMO_DIR"
  cd /opt/cna/releases/app/citation-network-analytics
  python -m scripts.graph.preview \
    --run-dir 'hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd' \
    --output "$DEMO_DIR/citation-sample.svg" \
    --limit 8
  ls -lh "$DEMO_DIR/citation-sample.svg"
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - In ra: `Saved graph preview: /tmp/cna-demo-svg-XXXXXX/citation-sample.svg`
  - Tệp SVG kích thước ~`4.7K`, bắt đầu bằng `<?xml version='1.0' encoding='utf-8'?><svg ...><title id="title">Đồ thị trích dẫn có hướng</title>...`.
- **Giải thích cho giảng viên:** *"Đây là mẫu 8 cạnh có hướng đọc streaming trực tiếp từ part file đầu tiên của lượt chạy Spark trên HDFS, kèm tổng số cạnh thực `25.166.994` đọc từ manifest. Mũi tên `A → B` biểu thị bài báo A trích dẫn bài báo B (`citing_paper_id → cited_paper_id`), giữ nguyên ID chuỗi."*

#### Lệnh 5.7.2 — Phục vụ riêng thư mục ảnh SVG qua HTTP nội bộ loopback + SSM tunnel
- **Mục đích:** Mở trực tiếp tệp SVG trên trình duyệt máy trạm mà không công khai ra Internet.
- **Nơi chạy:**
  - Bước A — EC2 SSM shell:
    ```bash
    python -m http.server 8091 --bind 127.0.0.1 --directory "$DEMO_DIR"
    ```
  - Bước B — Tab WSL2 Debian cục bộ:
    ```bash
    aws ssm start-session \
      --region ap-southeast-1 \
      --target i-0af4810ea7adb57f8 \
      --document-name AWS-StartPortForwardingSession \
      --parameters '{"portNumber":["8091"],"localPortNumber":["18091"]}'
    ```
- **Kết quả kỳ vọng:** Mở trình duyệt tại `http://127.0.0.1:18091/citation-sample.svg` hiển thị ảnh vector sắc nét; rê chuột vào từng nút hoặc mũi tên sẽ thấy `paper_id` đầy đủ và quan hệ `source → target`.
- **Giải thích cho giảng viên:** *"Thư mục tạm chỉ được phục vụ trên `127.0.0.1:8091` và đi qua kênh mã hóa AWS SSM; xong demo sẽ tắt server và xóa thư mục tạm."*

#### Tùy chọn chuẩn bị trước buổi demo: Biểu đồ luồng toàn bộ đồ thị theo giai đoạn năm (`scripts.graph.overview`)
- `scripts.graph.overview` chạy một **Spark job toàn đồ thị** (join toàn bộ 25.17M cạnh với 3.08M nút theo nhóm năm xuất bản).
- **KHÔNG chạy trong giờ demo trực tiếp** để tránh chiếm toàn bộ YARN/CPU/RAM. Nếu muốn có sẵn ảnh tổng quan toàn đồ thị, hãy chạy chuẩn bị trước buổi bảo vệ (sau khi xác nhận `yarn application -list` trống và đĩa `/` còn dư):
  ```bash
  # CHỈ CHẠY CHUẨN BỊ TRƯỚC DEMO, KHÔNG CHẠY TRONG GIỜ DEMO:
  python -m scripts.graph.overview \
    --run-dir 'hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd' \
    --output "/tmp/citation-overview-full.svg"
  ```
- Trạng thái trên cloud: `NOT_VERIFIED` trực tiếp trên EC2 (mã nguồn đã có tại `scripts/graph/overview.py` `[VERIFIED_REPOSITORY]`).

---

### 5.8. Kết quả phân tích đồ thị & PageRank (Analytics Results)

#### Lệnh 5.8.1 — Đọc con trỏ authoritative `/cna/analytics/latest.json` và kiểm tra đầu ra Parquet
- **Mục đích:** Chứng minh PageRank đã hội tụ (`CONVERGED`) trên toàn bộ 3,079,007 bài báo và đã công bố Parquet trên HDFS.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  hdfs dfs -cat /cna/analytics/latest.json
  hdfs dfs -ls -h /cna/analytics/runs/20261210T061206Z-bac12cc9ec48-4728fa80-bb7a-493b-a6d4-8ed88761ad5e/paper_metrics | head -n 12
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - `run_id`: `20261210T061206Z-bac12cc9ec48-4728fa80-bb7a-493b-a6d4-8ed88761ad5e`
  - `status`: `"SUCCESS"`, `pagerank_convergence_status`: `"CONVERGED"`, `warnings`: `[]`
  - `node_count`: `3079007`, `edge_count`: `25166994`, `output_format`: `"parquet"`
  - `source_run_id`: `20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd`
  - `paper_metrics/` có `_SUCCESS` và 64 tệp `part-*.snappy.parquet` (~2.0–2.1 MiB/part).
- **Giải thích cho giảng viên:** *"Con trỏ `latest.json` ghim chặt lượt chạy Stage C hội tụ với đúng `source_run_id` của đồ thị Stage B, đầu ra `paper_metrics` lưu dạng Parquet nén Snappy."*

#### Lệnh 5.8.2 — Xem báo cáo thực thi Stage C, phân phối bậc và bảng Top 20 bài báo có ảnh hưởng nhất
- **Mục đích:** Cho giảng viên thấy trực tiếp các bất biến bậc, thông số hội tụ PageRank, hệ số tương quan Pearson và bảng Top 20 bài báo kinh điển.
- **Nơi chạy:** EC2 SSM shell.
- **Lệnh:**
  ```bash
  ANALYTICS_DIR="/opt/cna/shared/reports/analytics/20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd"

  # 1. Báo cáo thực thi hội tụ PageRank
  cat "$ANALYTICS_DIR/analytics_execution_report.md"

  # 2. Tóm tắt phân phối bậc (in_degree / out_degree) và bất biến
  python -c "import json; d=json.load(open('$ANALYTICS_DIR/degree_distribution.json')); print(json.dumps({'counts': d['counts'], 'invariants': d['invariants'], 'in_degree': d['distributions']['in_degree']['summary'], 'out_degree': d['distributions']['out_degree']['summary']}, indent=2))"

  # 3. So sánh xếp hạng Top 20 (n_citation_source vs in_degree vs pagerank)
  sed -n '1,105p' "$ANALYTICS_DIR/ranking_comparison.md"
  ```
- **Kết quả kỳ vọng `[VERIFIED_LIVE]`:**
  - `sum(in_degree) == sum(out_degree) == 25,166,994` (`True`), `isolated_count = 353,474` (`11.4801%`), `dangling_out = 574,884`.
  - `in_degree`: `mean = 8.17`, `p50 = 1`, `p90 = 17`, `p99 = 101`, `max = 16,229`.
  - `out_degree`: `mean = 8.17`, `p50 = 6`, `p90 = 19`, `p99 = 41`, `max = 1,532`.
  - PageRank: `damping=0.85`, `tol=1e-6`, **`CONVERGED` tại vòng `50`** (`final_l1_diff = 8.840672e-07`, `rank_sum = 1.00000000`), tổng thời gian `1,619.189s` (~27 phút).
  - Tương quan Pearson: `n_citation_source vs in_degree = 0.8692`, `in_degree vs pagerank = 0.5055`, `n_citation_source vs pagerank = 0.4802`.
  - Top #1 theo từng tiêu chí:
    - `n_citation_source`: *Genetic Algorithms in Search, Optimization and Machine Learning* (`1989`, `73,362` nguồn / `13,267` nội bộ).
    - `in_degree`: *Distinctive Image Features from Scale-Invariant Keypoints* (SIFT, `2004`, `16,229` cạnh nội bộ).
    - `pagerank`: *Finite automata and their decision problems* (Rabin & Scott, `1959`, `PR = 1.2893e-03`).
- **Giải thích cho giảng viên:** *"So sánh 3 bảng xếp hạng cho thấy rõ khác biệt học thuật: `n_citation_source` chứa cả trích dẫn bên ngoài bộ V10, `in_degree` đếm bình đẳng mọi trích dẫn nội bộ, còn `PageRank` đề cao các công trình nền tảng kinh điển (như Rabin & Scott 1959, Aho–Hopcroft–Ullman 1974, Cook 1971, Diffie–Hellman 1976) được trích dẫn gián tiếp qua các chuỗi bài uy tín."*

---

## 6. Kịch bản trình diễn khuyến nghị (5–10 phút)

Thực hiện theo đúng thứ tự ưu tiên bằng chứng trực quan sau để kiểm soát nhịp buổi bảo vệ:

| Thời gian | Bước | Thao tác thực tế | Điểm nhấn nói với giảng viên |
|---|---|---|---|
| **0:00 – 1:00** | **1. Môi trường Cloud EC2** | Mở EC2 SSM shell, chạy `whoami` và `/opt/cna/scripts/cna-healthcheck` | Chứng minh hệ thống chạy thật trên AWS EC2 `ap-southeast-1` (`i-0af4810ea7adb57f8`), kết nối bảo mật qua SSM (không mở port public), 9/9 dịch vụ `systemd` healthy, đĩa còn trống `38G/77G`. |
| **1:00 – 2:15** | **2. Hadoop / HDFS** | Mở HDFS NameNode UI (`http://127.0.0.1:19870`) → tab *Overview* & *Utilities → Browse the file system* (`/cna`); chạy `hdfs dfsadmin -safemode get` và `hdfs dfs -ls -h /cna/processed/aminer-dblp-v10-v1.0.0-20261207` | Chứng minh dữ liệu full AMiner V10 (`3.3 GB` nodes + `2.8 GB` edges) và các lượt chạy đồ thị/analytics đang nằm thật trên HDFS (`13.04 GB` DFS Used, 0 block lỗi). |
| **2:15 – 3:00** | **3. YARN ResourceManager** | Mở YARN UI (`http://127.0.0.1:18088`) → *Nodes*; chạy `yarn node -list` | Giải thích cơ chế quản trị tài nguyên đơn nút: `3072 MiB / 2 vcores`, tối đa 1 Spark job đồng thời để đảm bảo ổn định RAM. |
| **3:00 – 4:15** | **4. Spark Execution History** | Mở Spark History UI (`http://127.0.0.1:18180`) → bấm vào `application_1796733313458_0004` (Stage C) và `application_1796603992104_0007` (Stage B) | Chứng minh Spark-on-YARN đã chạy thực sự trên toàn bộ 3.08M nút / 25.17M cạnh: Stage C hoàn tất **360/360 jobs** trong 27 phút, Stage B hoàn tất trong 15 phút. |
| **4:15 – 5:45** | **5. Graph Analytics & PageRank** | Chạy `hdfs dfs -cat /cna/analytics/latest.json` và xem `analytics_execution_report.md` + `ranking_comparison.md` (Lệnh 5.8.1 & 5.8.2) | Nhấn mạnh bằng chứng hội tụ PageRank: **`CONVERGED`** sau **50 vòng** (`L1 = 8.84e-7 < 1e-6`, `rank_sum = 1.0`), đối chiếu `in_degree` vs `PageRank` vs `n_citation_source`. |
| **5:45 – 6:45** | **6. Đồ thị trích dẫn (SVG mẫu)** | Mở trình duyệt `http://127.0.0.1:18091/citation-sample.svg` (đã sinh bằng `scripts.graph.preview --limit 8`) | Chỉ rõ chiều mũi tên `citing_paper_id → cited_paper_id`, rê chuột hiện `paper_id` đầy đủ, và **nói rõ đây là mẫu 8 cạnh** trích streaming từ lượt chạy 25.17M cạnh. |
| **6:45 – 7:45** | **7. Apache Airflow (trung thực)** | Mở Airflow UI (`http://127.0.0.1:18080`) + chạy `curl -sS http://127.0.0.1:8080/api/v2/monitor/health` | Cho thấy Airflow `3.4.0` khỏe mạnh, 0 lỗi import. **Nói trung thực:** `cna_platform_smoke_test` đã chạy `success` xác minh tích hợp Airflow→HDFS→Spark; `cna_citation_pipeline` đã nạp trên EC2 nhưng chưa chạy thực thi và chưa merge lên `main`. |
| **7:45 – 9:00** | **8. Project Dashboard** | Mở `http://127.0.0.1:18090` (chế độ Git reports), chuyển đổi `in_degree`/`out_degree`/`total_degree`, thang `log(1+n)`, bảng Top 20 và mục Provenance | Trình bày giao diện trực quan hóa không cần thư viện ngoài, **nói rõ** hiện đang dùng chế độ báo cáo đã commit (do Stage D Evolution trên HDFS chưa chạy bản full) và đối chiếu thêm kết quả cloud hội tụ tại `results/cloud_snapshot_20261210/`. |

---

## 7. Nếu giảng viên hỏi...

| Câu hỏi của giảng viên | Câu trả lời ngắn & Bằng chứng / Lệnh / URL mở ngay |
|---|---|
| **"Tôi có thể xem nút Hadoop thực tế không?"** | Mở **HDFS NameNode UI** `http://127.0.0.1:19870` (tab *Datanodes* thấy 1 Live Node) và **YARN RM UI** `http://127.0.0.1:18088` (tab *Nodes* thấy `ip-172-31-37-189:37955 RUNNING`). Trên EC2 shell chạy: `hdfs dfsadmin -report \| head -n 20` và `yarn node -list`. |
| **"Tôi có thể xem dữ liệu thực trong HDFS không?"** | Mở `http://127.0.0.1:19870/explorer.html#/cna` hoặc chạy trên EC2: `hdfs dfs -ls -h /cna/processed/aminer-dblp-v10-v1.0.0-20261207` (3.3G papers + 2.8G edges) và xem 2 dòng thật: `hdfs dfs -cat /cna/processed/aminer-dblp-v10-v1.0.0-20261207/papers_clean.jsonl \| head -n 2`. |
| **"Tôi có thể xem một Spark job không?"** | Mở **Spark History Server UI** `http://127.0.0.1:18180` → bấm `application_1796733313458_0004` (Stage C Analytics, 360/360 jobs `SUCCEEDED`, 27 phút) hoặc `application_1796603992104_0007` (Stage B Graph Validation, 15 phút). Trên CLI chạy Lệnh 5.4.2. |
| **"Tôi có thể xem Airflow DAG không?"** | Mở **Airflow UI** `http://127.0.0.1:18080` (đăng nhập tài khoản `duy`) → xem DAG `cna_platform_smoke_test` (đã có 1 run `success` ngày `2026-12-03`) và `cna_citation_pipeline` (8 task đã parse sạch, 0 lỗi import, 0 lượt chạy). Trên CLI chạy `ls -la /opt/cna/releases/dags`. |
| **"Tôi có thể kiểm tra đồ thị không?"** | 1) Xem trực quan mẫu 8 cạnh tại `http://127.0.0.1:18091/citation-sample.svg` (Lệnh 5.7.1–5.7.2, nêu rõ là mẫu). 2) Xem bằng chứng toàn đồ thị `3,079,007` nút / `25,166,994` cạnh, `0` lỗi bằng `hdfs dfs -cat /cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd/reports/graph_validation.json`. |
| **"Tôi có thể xem các bài báo có ảnh hưởng nhất không?"** | Trên EC2 chạy: `sed -n '27,101p' /opt/cna/shared/reports/analytics/20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd/ranking_comparison.md` (hoặc xem file đã commit `results/cloud_snapshot_20261210/stage_c_ranking_comparison.md`, hoặc bảng Top 20 trên Dashboard `http://127.0.0.1:18090`). |
| **"Hệ thống xếp hạng bài báo như thế nào?"** | Hệ thống tính và đối chiếu độc lập 3 chỉ số trên cùng 3,079,007 bài: (1) `n_citation_source` từ metadata AMiner, (2) `in_degree` từ cạnh nội bộ `citing → cited`, và (3) **PageRank lặp có hướng** (`damping=0.85`, phân phối đều khối lượng nút treo `574,884` dangling nodes, hội tụ `L1 < 1e-6` ở vòng `50`). Chi tiết mã nguồn tại `scripts/analytics/pagerank.py` và kết quả đối chiếu tại `stage_c_ranking_comparison.md` (Pearson `in_degree vs pagerank = 0.5055`). |
| **"Tôi có thể xem dashboard xu hướng phát triển không?"** | Mở `http://127.0.0.1:18090` để xem Dashboard phân phối bậc & Top 20 đã hoạt động (chế độ báo cáo đã commit). **Nói trung thực:** mã nguồn pipeline Stage D (`scripts/evolution/pipeline.py`, cohort theo năm & xu hướng thuật ngữ/chủ đề) cùng bộ test Spark đã hoàn tất trong repository, nhưng lượt chạy full trên HDFS (`/cna/evolution/runs`) chưa được thực thi nên biểu đồ xu hướng theo năm chưa có dữ liệu live trên cloud. |
| **"Điều gì xảy ra nếu một dịch vụ hoặc job bị lỗi/dừng?"** | 1) **Mức dịch vụ:** 9 unit `systemd` đều cấu hình `Restart=on-failure`, `RestartSec=10` để tự phục hồi, và `/opt/cna/scripts/cna-healthcheck` phát hiện ngay lỗi từng dịch vụ (exit code `1`). 2) **Mức dữ liệu/job:** Cả Stage B, C, D đều ghi vào `_staging/` rồi đổi tên nguyên tử sang `runs/`; nếu kiểm định thất bại hoặc lỗi runtime, lượt chạy chuyển sang `failed/run_id=.../failure.json` kèm chẩn đoán đầy đủ và **tuyệt đối không làm hỏng hay ghi đè lượt chạy đã công bố trước đó**. Xem thêm `docs/graph/graph_storage_layout.md` và `docs/troubleshooting.md`. |

---

## 8. Xử lý sự cố (Troubleshooting)

| # | Sự cố | Lệnh chẩn đoán | Bằng chứng kỳ vọng khi có lỗi | Hành động an toàn | Khi nào dừng & báo Quản trị viên (`root`/Owner) |
|---:|---|---|---|---|---|
| **1** | **AWS credentials hoặc phiên MFA hết hạn** | `aws sts get-caller-identity` *(WSL2)* | `ExpiredToken`, `AccessDenied`, hoặc `Unable to locate credentials` | Đăng nhập lại phiên AWS CLI có MFA (theo cấu hình cục bộ của bạn); không chia sẻ key/token. | Tài khoản IAM bị khóa, mất thiết bị MFA hoặc bị thu hồi policy `CNA-Project-Team`. |
| **2** | **SSM target offline** | `aws ec2 describe-instances --region ap-southeast-1 --instance-ids i-0af4810ea7adb57f8 --query "Reservations[0].Instances[0].State.Name"` & `aws ssm describe-instance-information --region ap-southeast-1` *(WSL2)* | EC2 `stopped` hoặc SSM `PingStatus = ConnectionLost` | Nếu EC2 đang `stopped`, cân nhắc bật thủ công theo Mục 3.5 (chờ ~90s sau boot). Nếu EC2 `running` nhưng SSM `ConnectionLost`, chờ 1–2 phút thử lại. | EC2 `running` quá 5 phút nhưng SSM vẫn `ConnectionLost` (cần kiểm tra `amazon-ssm-agent` / IAM Instance Profile). |
| **3** | **Lỗi SSM port forwarding** | `ss -tlnp \| grep -E ':(18080\|19870\|18088\|18180\|18090\|18091)'` *(WSL2)* và `which session-manager-plugin` | `address already in use`, `SessionManagerPlugin is not found`, hoặc `TargetNotConnected` | Đóng tiến trình đang chiếm cổng cục bộ hoặc đổi `localPortNumber` (ví dụ `18081`). Kiểm tra đã cài `session-manager-plugin`. | Cổng cục bộ trống và plugin đầy đủ nhưng SSM vẫn ngắt kết nối liên tục. |
| **4** | **Web UI không truy cập được** | Trên EC2: `curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:<PORT>/` và `systemctl is-active <service>` | EC2 trả `000` (dịch vụ chết) hoặc EC2 trả `200`/`302` nhưng trình duyệt lỗi (đứt tunnel) | Nếu EC2 trả `200`/`302`: mở lại tab SSM port-forwarding (Mục 4). Nếu EC2 trả `000`: thu thập trạng thái bằng `systemctl status <service> --no-pager`. | Dịch vụ `systemd` ở trạng thái `failed`/`inactive` (tài khoản `duy` không có `sudo` để restart). |
| **5** | **HDFS đang ở Safe Mode** | `hdfs dfsadmin -safemode get` và `hdfs dfsadmin -report \| head -n 25` *(EC2)* | `Safe mode is ON` | Chờ 30–60 giây nếu EC2 vừa khởi động xong rồi kiểm tra lại. Trong lúc demo vẫn có thể đọc (read-only) nhưng không ghi được. **Tuyệt đối không** tự ép tắt safe mode mù quáng hoặc format NameNode. | Safe mode vẫn `ON` quá 3 phút hoặc báo `Missing blocks > 0` / `Corrupt replicas > 0`. |
| **6** | **YARN không có NodeManager đang chạy** | `yarn node -list` và `systemctl status cna-yarn-nodemanager --no-pager` *(EC2)* | `Total Nodes:0` hoặc `cna-yarn-nodemanager` không `active` | Kiểm tra đĩa `/` (`df -h /`, ngưỡng khỏe mạnh YARN là `< 85%`) và ghi lại trạng thái dịch vụ. | `cna-yarn-nodemanager` bị dừng/crash hoặc đĩa vượt `85%` làm NM tự loại khỏi cụm. |
| **7** | **Ứng dụng Spark kẹt ở trạng thái `ACCEPTED`** | `yarn application -list -appStates ACCEPTED,RUNNING` *(EC2)* | Có 1 ứng dụng khác đang ở trạng thái `RUNNING` chiếm hết `3072 MiB / 2 vcores` | Chờ ứng dụng đang chạy hoàn tất (chính sách cố định tối đa 1 Spark job đồng thời). Không nộp thêm job mới trong giờ demo. | Ứng dụng khác bị treo vô thời hạn (cần chủ sở hữu hoặc quản trị viên kiểm tra trước khi `yarn application -kill`). |
| **8** | **Airflow không khỏe mạnh** | `curl -sS http://127.0.0.1:8080/api/v2/monitor/health \| python -m json.tool` *(EC2)* | `metadatabase`, `scheduler` hoặc `dag_processor` khác `"healthy"` *(Lưu ý: `triggerer: down` là **BÌNH THƯỜNG**)* | Kiểm tra `systemctl is-active postgresql cna-airflow-apiserver cna-airflow-scheduler cna-airflow-dag-processor`. Không chạy `airflow standalone` hay `airflow db migrate`. | Một trong 4 unit `postgresql` / `cna-airflow-*` không `active` hoặc API cổng `8080` không phản hồi. |
| **9** | **Dashboard không nạp được manifest / Git blob** | `python3 -m scripts.evolution.dashboard --check` *(WSL2)* hoặc kiểm tra `--latest` trên EC2 | `Dashboard unavailable: Command '['git', 'cat-file', 'blob', ...]'` (khi chạy nhầm trong `/opt/cna/releases/app/...`) hoặc `No such file` (khi gọi `--latest` của Evolution chưa chạy) | Chạy Dashboard ở chế độ Git reports từ thư mục repo đầy đủ trên WSL2 (`cd /mnt/d/Src/citation-network-analytics && python3 -m scripts.evolution.dashboard --port 18090`). Chỉ dùng `--manifest`/`--latest` sau khi Stage D chạy xong. | Báo cáo đã commit trong Git bị hỏng checksum hoặc không vượt qua `pytest tests/evolution/test_repository_reports.py`. |
| **10** | **Dung lượng đĩa không đủ** | `df -h /` và `du -sh /tmp/cna-demo-* /opt/cna/shared/* 2>/dev/null` *(EC2)* | Phân vùng `/` đạt `>= 80%` (`cna-healthcheck` báo `[FAIL]`) | Chỉ xóa các thư mục tạm do chính bạn tạo trong `/tmp/cna-demo-*`. **Tuyệt đối không** xóa dữ liệu trong `/cna/processed`, `/cna/graph/v1/runs`, `/cna/analytics/runs`. | Đĩa `/` vẫn `>= 80%` sau khi dọn `/tmp` của bạn (cần quản trị viên kiểm tra log rotation hoặc mở rộng EBS). |
| **11** | **Lỗi tạo ảnh xem trước đồ thị (`scripts.graph.preview`)** | `hdfs dfs -test -e '<RUN_DIR>/manifest/graph_manifest.json' && echo OK` và chạy lại lệnh ở Mục 5.7.1 *(EC2)* | `Could not draw graph: [Errno 17] File exists` hoặc `Unable to read HDFS part` | `preview.py` dùng chế độ mở tệp `xb` (không ghi đè tệp đã có): tạo tên tệp `.svg` mới hoặc thư mục `mktemp -d` mới. Kiểm tra đúng `RUN_DIR` và chạy từ `/opt/cna/releases/app/citation-network-analytics`. | `hdfs` không đọc được part file hoặc `graph_manifest.json` bị lỗi/mất quyền đọc. |

---

## 9. Dừng demo và dọn dẹp (Shutdown & Cleanup)

Sau khi kết thúc buổi trình diễn với giảng viên, chỉ dọn các tiến trình tạm phía user-space và các kênh port-forwarding. **KHÔNG dừng các dịch vụ nền tảng `systemd` (`postgresql`, `cna-hdfs-*`, `cna-yarn-*`, `cna-spark-history`, `cna-airflow-*`).**

### Bước 1 — Dừng HTTP server tạm xem ảnh SVG & xóa thư mục tạm *(EC2 SSM shell)*

1. Nhấn `Ctrl+C` trong phiên đang chạy `python -m http.server 8091`.
2. Xóa đúng thư mục tạm của phiên demo vừa tạo:
   ```bash
   rm -rf /tmp/cna-demo-svg-*
   ```

### Bước 2 — Dừng Project Dashboard *(cửa sổ đang chạy `scripts.evolution.dashboard` — WSL2 hoặc EC2)*

Nhấn `Ctrl+C` trong cửa sổ terminal đang chạy `python3 -m scripts.evolution.dashboard --port 18090`.

### Bước 3 — Đóng toàn bộ các đường hầm SSM port-forwarding *(từng tab WSL2 cục bộ)*

Nhấn `Ctrl+C` ở tất cả các tab đang chuyển tiếp cổng (`18080`, `19870`, `18088`, `18180`, `18090`, `18091`).

### Bước 4 — Xác nhận không còn tiến trình demo hay job YARN thừa *(EC2 SSM shell)*

```bash
ps -u "$(whoami)" -f | grep -E 'scripts\.evolution\.dashboard|http\.server' | grep -v grep || echo "OK: No demo web processes running"
yarn application -list
df -h /
exit
```

Kỳ vọng: Không còn tiến trình `dashboard` hay `http.server` nào chạy ngầm, `yarn application -list` có `0` ứng dụng đang chạy, dung lượng `/` ổn định (~`51%`).

---

## 10. Bằng chứng xác minh và Giới hạn (Evidence and Limitations)

### 10.1. Ảnh chụp xác minh Cloud & Repository

| Hạng mục | Giá trị xác minh | Nhãn bằng chứng |
|---|---|---|
| **Thời điểm xác minh Cloud** | `2026-12-10T08:24:46Z` – `2026-12-10T08:29:29Z` (`15:24–15:29` GMT+7) | `VERIFIED_LIVE` |
| **EC2 Instance / Region** | `i-0af4810ea7adb57f8` (`Name=bigdata`, `m7i-flex.large`, `ap-southeast-1a`) | `VERIFIED_LIVE` |
| **Hostname / Private IP** | `ip-172-31-37-189.ap-southeast-1.compute.internal` (`172.31.37.189`) | `VERIFIED_LIVE` |
| **SSM Agent / Status** | `3.3.4793.0` · `Online` | `VERIFIED_LIVE` |
| **Git `origin/main` SHA** | `243269c` (PR #54) | `VERIFIED_REPOSITORY` |
| **EC2 Release App SHA** | `bac12cc` (`/opt/cna/releases/app/citation-network-analytics`) | `VERIFIED_LIVE` |
| **Hệ điều hành & Phần cứng** | Ubuntu `24.04.5 LTS`, kernel `7.0.0-1018-aws` (`x86_64`), `2 vCPU` (Xeon Platinum 8488C), RAM `7.6 GiB` (`5.0–5.1 GiB` avail), Swap `8.0 GiB` (`32 MiB` used), Disk `/` `77G` (`39G` used / `38G` avail = `51%`) | `VERIFIED_LIVE` |
| **Phiên bản phần mềm EC2** | OpenJDK `17.0.21.1` · Project Python `3.11.18` · Apache Hadoop `3.5.0` *(Spark client báo `3.3.4` trong report)* · Apache Spark `3.5.10` (Scala `2.12.18`) · Apache Airflow `3.4.0` · PostgreSQL `16.16` | `VERIFIED_LIVE` |
| **Sức khỏe dịch vụ** | `OVERALL STATUS: HEALTHY` · 9/9 `systemd` units `active` · Airflow `metadatabase`/`scheduler`/`dag_processor` `healthy` (`triggerer=down` như thiết kế) | `VERIFIED_LIVE` |
| **Web UI Endpoints nội bộ** | Airflow `127.0.0.1:8080` (HTTP `200`), HDFS NN `127.0.0.1:9870` (HTTP `302`), YARN RM `127.0.0.1:8088` (HTTP `302`), Spark History `127.0.0.1:18080` (HTTP `200`) — tất cả bind loopback | `VERIFIED_LIVE` |

### 10.2. Run ID, Đường dẫn HDFS và Chỉ số thực tế đã xác minh

| Giai đoạn | Định danh / Đường dẫn HDFS | Chỉ số & Trạng thái xác minh | Nhãn bằng chứng |
|---|---|---|---|
| **Stage A — DE Canonical** | `handoff_id`: `aminer-dblp-v10-v1.0.0-20261207`<br>HDFS: `hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json` | `3,079,007` papers (`3.3 G`), `25,166,994` internal edges (`2.8 G`), `0` unresolved, `0` quarantine, Data Contract `1.0.0`, chiều `citing_paper_id -> cited_paper_id` | `VERIFIED_LIVE` |
| **Stage B — Spark Graph** | `run_id`: `20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd`<br>Spark App: `application_1796603992104_0007` (`hieu`, `904.0s`)<br>HDFS: `hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd` | `validation_status: SUCCESS`, `integrity_status: PASS`, `3,079,007` nodes (27 parts), `25,166,994` edges (23 parts), `density = 2.6547e-06`, 0 lỗi ở toàn bộ 11 kiểm tra toàn vẹn | `VERIFIED_LIVE` |
| **Stage C — PySpark Analytics** | `run_id`: `20261210T061206Z-bac12cc9ec48-4728fa80-bb7a-493b-a6d4-8ed88761ad5e`<br>Spark App: `application_1796733313458_0004` (`tuan`, `1,617.8s`, `360/360` jobs `SUCCEEDED`)<br>HDFS: `hdfs://localhost:9000/cna/analytics/latest.json` → `.../paper_metrics` (64 Parquet parts + `_SUCCESS`)<br>Reports EC2: `/opt/cna/shared/reports/analytics/20261207T064038Z-.../` | `status: SUCCESS`, `warnings: []`, `sum(in_degree) = sum(out_degree) = 25,166,994`, `isolated = 353,474` (`11.4801%`), `dangling_out = 574,884`, `PageRank: CONVERGED` (iter `50`/`100`, `tol=1e-6`, `final_l1_diff = 8.840672e-07`, `rank_sum = 1.0`) | `VERIFIED_LIVE` |
| **Stage D — Evolution** | HDFS: `/cna/evolution/runs` (trống), `/cna/evolution/latest.json` (không tồn tại) | Mã nguồn & kiểm thử có sẵn trong repo; **chưa có lượt chạy full cloud** | `NOT_IMPLEMENTED` (execution) / `VERIFIED_REPOSITORY` (code) |
| **Airflow DAGs** | `/opt/cna/releases/dags/cna_platform_smoke_test.py` & `/opt/cna/releases/dags/cna_citation_pipeline.py` | `0` import errors. `cna_platform_smoke_test`: 1 lần `success` (`2026-12-03T14:23Z`) + 1 lần `failed` (`14:14Z`). `cna_citation_pipeline`: `0` lượt chạy, chưa merge vào `origin/main` | `VERIFIED_LIVE` |
| **Graph Preview SVG** | `scripts.graph.preview --limit 8` đọc trực tiếp từ Stage B HDFS run | Đã chạy thử thành công dưới tài khoản `duy` trên EC2 (tạo tệp SVG `4.7K`) | `VERIFIED_LIVE` |

### 10.3. Tính năng chưa hoàn tất, chế độ chỉ có báo cáo tĩnh và giới hạn đã biết

1. **Stage D (Evolution Trends trên Cloud) chưa chạy bản full (`NOT_IMPLEMENTED` trên cloud):** Thư mục `/cna/evolution/runs` và `/opt/cna/shared/reports/evolution` trên EC2 hiện trống tính đến `2026-12-10T08:29Z`. Các biểu đồ xu hướng từ khóa/chủ đề theo năm xuất bản chỉ khả dụng sau khi chạy `scripts.evolution.pipeline` trên YARN với đầu vào Stage C đã hội tụ.
2. **Project Dashboard chỉ khả dụng ở chế độ báo cáo đã commit (`VERIFIED_REPOSITORY`):**
   - Chế độ mặc định `scripts.evolution.dashboard` đọc 4 Git blob từ `HEAD` (phân phối bậc + Top 20 + tương quan Pearson), không đọc dữ liệu live từ HDFS và không có chuỗi theo năm/thuật ngữ/chủ đề.
   - Trên `origin/main` (`243269c`), 4 blob `reports/analytics/*` vẫn thuộc mốc chạy Local Spark `2026-12-01` (`NOT_CONVERGED`, 10 vòng — `HISTORICAL_EVIDENCE`), khác với lượt chạy cloud hội tụ `2026-12-10` (`CONVERGED`, 50 vòng — lưu tại `results/cloud_snapshot_20261210/` và trực tiếp trên EC2).
   - Trên EC2, thư mục `/opt/cna/releases/app/citation-network-analytics` (`bac12cc`) không chứa `reports/analytics/degree_distribution.json` nên phải chạy Dashboard trên bản checkout Git cục bộ (hoặc clone `main` vào workspace cá nhân).
3. **Điều phối Airflow chưa chạy end-to-end cho pipeline nghiên cứu (`VERIFIED_LIVE`):** Dù tệp `cna_citation_pipeline.py` đã nằm trên EC2 và parse không lỗi, DAG này có `0` lượt chạy và chưa có mặt trên `origin/main`. Chỉ `cna_platform_smoke_test` có lịch sử chạy thành công (`HISTORICAL_EVIDENCE` từ `2026-12-03`).
4. **Phát hiện cộng đồng P1 (Label Propagation) chưa chạy (`NOT_IMPLEMENTED` trong lượt chạy hiện tại):** Lượt Stage C hội tụ chạy toàn bộ P0 (Degree + PageRank + Ranking Comparison) và bỏ qua P1 (`--run-p1-lpa` không bật).
5. **Giới hạn phần cứng đơn nút (`VERIFIED_LIVE`):** Máy chủ `m7i-flex.large` (2 vCPU, 7.6 GiB RAM, 3072 MiB YARN pool) chỉ chạy tối đa 1 Spark job tại một thời điểm, không có Timeline Server cho YARN (lịch sử job cũ xem tại Spark History Server) và không hỗ trợ truy cập công khai trực tiếp.
6. **Khác biệt phiên bản Hadoop client/cluster (`VERIFIED_LIVE`):** Host EC2 cài Hadoop `3.5.0`, trong khi PySpark `3.5.10` tích hợp Hadoop client `3.3.4` (hiển thị trong `graph_validation.json` và `analytics_execution_report.md`).
7. **Khác biệt giữa tài liệu lịch sử ngày `2026-12-03` và EC2 thực tế (`VERIFIED_LIVE`):** Các tài liệu cloud ban đầu (`docs/cloud/resource-capacity-report.md`, `docs/cloud/five-member-pipeline-runbook.md`) ghi ổ đĩa EBS `30 GiB` và `0 B` swap; thực tế đo trực tiếp ngày `2026-12-10` cho thấy ổ `/` đã được mở rộng lên `77G` (còn trống `38G`) và có `8.0 GiB` swap, nhờ đó Stage A–C đã chạy hoàn tất trên toàn bộ bộ dữ liệu AMiner V10.
