# Báo cáo Giả lập UAT cho Thành viên (`hieu`, `tuan`, `phong`), Kiểm toán Đăng nhập/MFA & Cẩm nang Vận hành + Troubleshooting trên Cloud EC2

- **Ngày thực hiện:** `2026-12-07` (`04:38Z` – `05:58Z` UTC / `11:38` – `12:58` GMT+7)
- **Môi trường kiểm thử:** AWS EC2 `<EC2_INSTANCE_ID>` (`<PRIVATE_HOSTNAME>`, `m7i-flex.large`, 2 vCPU, `7.6 GiB` RAM, `77 GiB` root EBS, `ap-southeast-1`, Ubuntu 24.04)
- **Mục tiêu:** Giả lập đúng trải nghiệm người dùng thật của `hieu`, `tuan`, `phong` (từ đăng nhập AWS/MFA/SSM, quyền Linux/HDFS, đến chạy thực tế toàn bộ pipeline Stage B → Stage C → Stage D → Dashboard Check trên Spark-on-YARN & HDFS), phát hiện và xử lý trước mọi rào cản quyền/cấu hình, và chuẩn hóa hướng dẫn vận hành + troubleshooting.
- **Trạng thái nền tảng sau kiểm thử & dọn dẹp:** **`OVERALL STATUS: HEALTHY`** (đĩa dùng `44%` / `43 GiB` trống, RAM khả dụng `4.9 GiB`, dữ liệu bàn giao gốc `/cna/processed/aminer-dblp-v10-v1.0.0-20261207` nguyên vẹn).

---

## 1. Kết luận nhanh cho 3 câu hỏi trọng tâm

| Câu hỏi | Kết quả xác minh thực tế | Bằng chứng trực tiếp |
|---|---|---|
| **1. Có đăng nhập bình thường được không?** | **Có — qua AWS SSM Session Manager** (trình duyệt AWS Console hoặc `aws login` + `aws ssm start-session`). **Không dùng SSH trực tiếp** (SSH tắt mật khẩu và chỉ `duy` có `.ssh/authorized_keys`). Riêng **`tuan` và `phong`** cần **đổi mật khẩu tạm** ở lần đăng nhập AWS Console đầu tiên. | `SSM-SessionManagerRunShell` bật `runAsEnabled: true`; cả 3 có tag `SSMSessionRunAs` đúng (`hieu`/`tuan`/`phong`); `/etc/profile.d/cna-dev.sh` tự nạp `cna-env.sh` + `umask 0002` khi vào `/bin/bash -l`. `tuan` & `phong` có `password_reset_required: true`. |
| **2. Có cần dùng xác thực MFA nữa không?** | **KHÔNG bắt buộc (MFA là tùy chọn).** Thành viên có thể đăng nhập AWS Console và chạy SSM bình thường không cần MFA (nhưng vẫn được phép tự bật MFA nếu muốn tăng bảo mật). | `CNA-Project-Team-Policy` có Sid `AllowManageOwnPasswordAndOptionalMFA`, **không có** bất kỳ điều kiện `aws:MultiFactorAuthPresent` hay `Deny` nào. Thực tế `hieu` (`mfa_devices: []`) đã đăng nhập thành công ngày `2026-12-06T09:36:07Z`. |
| **3. Workflow chạy có ổn không?** | **Ổn định end-to-end từ `hieu → tuan → phong → Dashboard`** trên Spark-on-YARN & HDFS sau khi khắc phục lỗi quyền `/tmp/spark-local`, tạo sẵn các thư mục chia sẻ `775`/`2775`, và nắm rõ 2 bẫy tham số mặc định ở Stage C (`--driver-memory`) và Stage D (`--max-terms` / `--max-bundle-bytes`). | Giả lập trên tập thực tế `25,000` bài báo (cách ly tại `/cna/staging/uat-20261207`, đã dọn sạch): Stage B (`hieu`) `SUCCESS` (`46.84s`), Stage C (`tuan`) `SUCCESS_WITH_WARNINGS` (`85.38s`), Stage D (`phong`) `SUCCESS_WITH_WARNINGS` (`119.89s`), `dashboard --check` **`PASS`**. |

### Luồng bàn giao chuẩn hóa giữa các thành viên (đã kiểm chứng thực tế)

```mermaid
flowchart LR
    DE["Stage A: Canonical Data (đã xong)<br/>hdfs://localhost:9000/cna/processed/<br/>aminer-dblp-v10-v1.0.0-20261207/manifest.json"]
    B["Stage B: User hieu<br/>scripts.graph.pipeline (YARN)<br/>Output: /cna/graph/v1/runs/.../graph_manifest.json"]
    C["Stage C: User tuan<br/>scripts.analytics.pipeline --master yarn<br/>Output: /cna/analytics/latest.json + Parquet"]
    D["Stage D: User phong<br/>scripts.evolution.pipeline --master yarn<br/>Output: /cna/evolution/runs/.../evolution_manifest.json"]
    UI["Dashboard (User phong)<br/>scripts.evolution.dashboard --check / serve :8090<br/>SSM Port Forwarding 8090"]

    DE --> B --> C --> D --> UI
    B --> D
```

---

## 2. Kiểm toán chi tiết Đăng nhập, MFA, IAM & Ma trận Quyền

### 2.1. Trạng thái AWS IAM & Đăng nhập

| User | Console Login | Đổi mật khẩu lần đầu | MFA hiện tại | Static Access Keys | Group IAM | Tag `SSMSessionRunAs` | Lần đăng nhập gần nhất |
|---|---|---|---|---|---|---|---|
| **`hieu`** | Có | Không (`false`) | Chưa bật (`[]`) | Không (`[]`) | `CNA-Project-Team` | `hieu` | `2026-12-06T09:36:07Z` |
| **`tuan`** | Có | **Bắt buộc (`true`)** | Chưa bật (`[]`) | Không (`[]`) | `CNA-Project-Team` | `tuan` | Chưa từng đăng nhập |
| **`phong`** | Có | **Bắt buộc (`true`)** | Chưa bật (`[]`) | Không (`[]`) | `CNA-Project-Team` | `phong` | Chưa từng đăng nhập |
| `bao` *(đối chiếu)* | Có | Không (`false`) | Đã tự bật (`bao_lap_mfa`) | Không (`[]`) | `CNA-Project-Team` | `bao` | `2026-12-06T14:55:24Z` |
| `duy` *(đối chiếu)* | Có | Không (`false`) | Chưa bật (`[]`) | Không (`[]`) | `CNA-Project-Team` | `duy` | `2026-12-03T03:14:20Z` |

**Quyền AWS của nhóm `CNA-Project-Team`:**
- `CNA-Project-Team-Policy`: cho phép `ec2:StartInstances`/`StopInstances` trên `<EC2_INSTANCE_ID>`, `ssm:StartSession` (cả `SSM-SessionManagerRunShell` lẫn `AWS-StartPortForwardingSession`), `ssm:Describe*`/`ResumeSession`/`TerminateSession` cho phiên của chính mình, `ec2:Describe*`, `cloudwatch:*`, `logs:*`, và tự đổi mật khẩu / tự quản lý MFA tùy chọn (`AllowManageOwnPasswordAndOptionalMFA`).
- `SignInLocalDevelopmentAccess` + `IAMUserChangePassword`: cho phép dùng lệnh hiện đại **`aws login`** từ máy tính cá nhân để lấy phiên CLI mà không cần tạo Static Access Key.

### 2.2. Ma trận quyền Linux & HDFS trên EC2 (`hieu`, `tuan`, `phong`)

Kiểm chứng trực tiếp bằng `su -l <user>` (`SSM ff9c4043`, `46ebf834`, `4bd8494d`):

| Tài nguyên / Đường dẫn | `hieu` (`1004:cna-dev`) | `tuan` (`1005:cna-dev`) | `phong` (`1006:cna-dev`) | Ghi chú |
|---|---|---|---|---|
| Tự nạp `python 3.11.18`, `hdfs`, `spark-submit` khi login SSM | **OK** (`umask 0002`) | **OK** (`umask 0002`) | **OK** (`umask 0002`) | Nhờ `/etc/profile.d/cna-dev.sh` |
| Quyền `sudo` trên Linux | Không (by design) | Không (by design) | Không (by design) | Không cần `sudo` cho mọi task dự án |
| `/opt/cna/releases/app/citation-network-analytics` | Đọc (`OK`) | Đọc (`OK`) | Đọc (`OK`) | Repo release chuẩn (read-only với dev) |
| `/opt/cna/workspaces/<user>` | Đọc + Ghi (`OK`) | Đọc + Ghi (`OK`) | Đọc + Ghi (`OK`) | Thư mục làm việc cá nhân (`0750`) |
| `/opt/cna/shared/reports/{graph,analytics,evolution}` | Đọc + Ghi (`OK`) | Đọc + Ghi (`OK`) | Đọc + Ghi (`OK`) | Đã chuẩn hóa `2775` (`cna-dev`) |
| `/tmp/spark-local` | Đọc + Ghi (`OK`) | Đọc + Ghi (`OK`) | Đọc + Ghi (`OK`) | **Đã sửa** từ `0775 bao:bao` → `1777 bao:cna-dev` |
| HDFS `/cna/processed/aminer-dblp-v10-v1.0.0-20261207/*` | **Chỉ đọc (`r=YES, w=NO`)** | **Chỉ đọc (`r=YES, w=NO`)** | **Chỉ đọc (`r=YES, w=NO`)** | Bảo vệ bất biến gói dữ liệu chuẩn |
| HDFS `/cna/graph/v1/{_staging,runs,failed}` | Đọc + Ghi (`775`) | Đọc + Ghi (`775`) | Đọc + Ghi (`775`) | **Đã tạo sẵn** `hadoop:cna-dev 775` |
| HDFS `/cna/analytics/{_staging,_staging_pointers,runs}` | Đọc + Ghi (`775`) | Đọc + Ghi (`775`) | Đọc + Ghi (`775`) | **Đã tạo sẵn** `hadoop:cna-dev 775` |
| HDFS `/cna/evolution/{_staging,_staging_pointers,runs,failed}` | Đọc + Ghi (`775`) | Đọc + Ghi (`775`) | Đọc + Ghi (`775`) | **Đã tạo sẵn** `hadoop:cna-dev 775` |
| HDFS `/spark-logs`, `/cna/staging`, `/user/<user>` | Đọc + Ghi (`OK`) | Đọc + Ghi (`OK`) | Đọc + Ghi (`OK`) | Spark History Server hoạt động (`HTTP 200`) |

---

## 3. Các vấn đề thực tế đã phát hiện trong quá trình giả lập & Cách đã xử lý

### A. Các lỗi hạ tầng đã chủ động khắc phục ngay trên EC2

1. **Lỗi chặn Spark của mọi user khác `bao` trên `/tmp/spark-local` (NGHIÊM TRỌNG — ĐÃ SỬA):**
   - *Phát hiện (`SSM 20873c58`):* Khi chạy PySpark dưới `hieu`, Spark crash ngay lập tức với `java.nio.file.AccessDeniedException: /tmp/spark-local/blockmgr-...` do thư mục `/tmp/spark-local` bị sở hữu `drwxrwxr-x bao:bao`.
   - *Đã sửa (`SSM da05515e`):* `chgrp cna-dev /tmp/spark-local && chmod 1777 /tmp/spark-local` (`drwxrwxrwt`).
2. **Nguy cơ khóa chéo quyền ghi giữa user (`hieu`/`tuan`/`phong`) và Airflow trên HDFS (NGHIÊM TRỌNG — ĐÃ SỬA):**
   - *Phát hiện (`SSM 0f851bb4`, `2ee39d50`, `a80d4aad`):* Hadoop mặc định dùng umask `022`, nên khi user đầu tiên chạy pipeline vào `/cna/graph/v1`, `/cna/analytics` hoặc `/cna/evolution`, các thư mục con `_staging`, `_staging_pointers`, `runs`, `failed` được tạo với quyền `drwxr-xr-x <user> cna-dev`. Nếu sau đó Airflow (user `airflow`) hoặc thành viên khác chạy cùng `--output-root` sẽ bị `Permission denied` khi ghi vào `_staging/`.
   - *Đã sửa (`SSM 4bd8494d`):* Tạo sẵn toàn bộ thư mục con `_staging`, `_staging_pointers`, `runs`, `failed` dưới `/cna/graph/v1`, `/cna/analytics`, `/cna/evolution` với chủ sở hữu `hadoop:cna-dev` và quyền **`775` (`drwxrwxr-x`)**.
3. **Thư mục báo cáo chia sẻ `/opt/cna/shared/reports/{graph,analytics,evolution,orchestration}` chưa được tạo sẵn (ĐÃ SỬA):**
   - *Đã sửa (`SSM 46ebf834`):* Tạo sẵn toàn bộ với quyền `2775` (`drwxrwsr-x`, setgid group `cna-dev`) để file log/báo cáo của mọi thành viên và Airflow luôn kế thừa nhóm `cna-dev`.

### B. Các bẫy tham số phần mềm cần lưu ý (chưa sửa code release để giữ nguyên snapshot Git)

4. **Bẫy `Dashboard bundle bounds exceeded` ở Stage D (`phong`) — RẤT QUAN TRỌNG:**
   - *Phát hiện (`SSM 2ee39d50` & `aeee4cde`):* `scripts/evolution/pipeline.py` đặt mặc định `--max-terms 100`, `--top-k-papers 10`, `--max-bundle-rows 150000`, `--max-bundle-bytes 16777216` (`16 MiB`).
   - Do bảng `top_papers` lưu Top-K bài báo theo từng tổ hợp `(scope_kind × scope_value × year × 3 ranking_metrics)`, cấu hình mặc định tạo tới `~121,152 rows / 58.8 MiB` (vượt xa `16 MiB`) và fail với:
     `Evolution failed: Dashboard bundle bounds exceeded before collect: 121152 rows, 58822157 bytes; reduce --max-terms/--top-k-papers or raise explicit limits`
   - *Đã kiểm chứng giải pháp (`SSM a80d4aad`):*
     - **Cách 1 (khuyên dùng, nhẹ & tối ưu cho trình duyệt Dashboard):** truyền `--max-terms 20 --top-k-papers 5` → `dashboard_bundle.json` chỉ `10.1 MiB` (`< 16 MiB`), `scripts.evolution.dashboard --check` trả `Ready` (`PASS`).
     - **Cách 2 (nếu cần giữ đủ 100 terms / top 10 papers):** nâng tường minh giới hạn `--max-bundle-bytes 134217728 --max-bundle-rows 300000` (128 MiB).
   - *Khuyến nghị cho `duy` (Airflow DAG):* Khi cập nhật [cna_citation_pipeline.py](../../airflow/dags/cna_citation_pipeline.py#L611-L621), nên truyền thêm `--max-terms` / `--top-k-papers` (hoặc `--max-bundle-bytes`) vào task `build_evolution_outputs` để Airflow run không vấp ngưỡng `16 MiB`.
5. **Bẫy cấu hình RAM mặc định ở Stage C (`tuan`) và Stage D (`phong`):**
   - `scripts/analytics/pipeline.py` mặc định `--master local[4]` và `--driver-memory 4g`! Trên EC2 `m7i-flex.large` (`7.6 GiB` RAM tổng, ~`4.9 GiB` khả dụng), chạy mặc định rất dễ gây OOM hoặc tranh chấp RAM với HDFS/YARN/Airflow.
   - **Bắt buộc truyền tường minh:** `--master yarn --driver-memory 1g --shuffle-partitions 4` (với full dataset `3.08M` bài báo có thể dùng `--shuffle-partitions 16` hoặc `32`, giữ `--driver-memory 1g` vì YARN executor đã được cấu hình sẵn `2048m x 2 cores` trong `spark-defaults.conf`).
6. **Cảnh báo hội tụ PageRank ở Stage C (`tuan`):**
   - Với `--max-iter 20 --tol 1e-6`, PageRank trên tập mẫu kết thúc với `final_l1_diff = 2.987e-5` → `status = SUCCESS_WITH_WARNINGS` (`pagerank_convergence_status = NOT_CONVERGED`). Pipeline vẫn publish bình thường và Stage D vẫn đọc được (kèm warning), nhưng để kết quả xếp hạng chuẩn nhất trên full dataset, `tuan` nên chạy `--max-iter 40` hoặc `--max-iter 50`.

---

## 4. Kết quả Giả lập End-to-End từng User (Bằng chứng thực tế)

Toàn bộ kiểm thử chạy trong vùng cách ly `/cna/staging/uat-20261207` trên `25,000` bài báo thật từ `dblp-ref-0.json` (và đã được dọn sạch hoàn toàn sau kiểm thử):

| Giai đoạn | User giả lập | Lệnh chạy chính | Thời gian | YARN / Exit | Kết quả xác minh |
|---|---|---|---:|---|---|
| **Stage B** | `hieu` (`su -l hieu`) | `python -m scripts.graph.pipeline --source-manifest .../processed/manifest.json --output-root .../graph/v1 --data-contract-version 1.0.0 --target-part-mib 128` | `46.84s` | `application_1796603992104_0002` / Exit `0` | **`SUCCESS`**, `25,000` nodes, `1,112` edges, `warnings: []`, `blockers: []`, xuất đủ `graph_manifest.json` + JSONL parts. |
| **Stage C** | `tuan` (`su -l tuan`) | `python -m scripts.analytics.pipeline --master yarn --manifest <graph_manifest> --output-root .../analytics --reports-dir ... --output-format parquet --driver-memory 1g --shuffle-partitions 4 --max-iter 20 --tol 1e-6` | `85.38s` | YARN / Exit `0` | **`SUCCESS_WITH_WARNINGS`** (`validation_status: SUCCESS`), xuất `paper_metrics` Parquet (4 parts), `latest.json` và 3 file báo cáo local. |
| **Stage D (Lần 1 & 2)** | `phong` (`su -l phong`) | Chạy với `--max-terms` mặc định (`100`) và `200` | `~90s` | Exit `1` (fail-closed) | **Bắt đúng lỗi thiết kế:** `Dashboard bundle bounds exceeded before collect` (`58.8 MiB` / `104 MiB` > `16 MiB`), ghi `failure.json` sạch vào `failed/`. |
| **Stage D (Lần 3)** | `phong` (`su -l phong`) | `python -m scripts.evolution.pipeline ... --master yarn --driver-memory 1g --shuffle-partitions 4 --min-term-papers 20 --max-terms 20 --top-k-papers 5` | `119.89s` | YARN / Exit `0` | **`SUCCESS_WITH_WARNINGS`**, xuất đủ 5 bảng Parquet (`yearly_metrics`, `term_yearly_trends`, `topic_yearly_trends`, `term_summary`, `top_papers`), `dashboard_bundle.json` (`10.1 MiB`), `evolution_manifest.json`, `latest.json`, báo cáo `.md`. |
| **Dashboard Check** | `phong` (`su -l phong`) | `python -m scripts.evolution.dashboard --check --manifest <evolution_manifest_hdfs>` | `< 2s` | Exit `0` | **`Ready: evolution-uat-20261207-v3`** (`DASHBOARD_CHECK=PASS`). |

---

## 5. Hướng dẫn thao tác chuẩn cho từng thành viên (Copy-Paste Ready)

### Bước 0 — Đăng nhập & Kiểm tra trước khi chạy (Áp dụng cho cả `hieu`, `tuan`, `phong`)

1. **Đăng nhập AWS Console (lần đầu):**
   - `tuan` và `phong` mở AWS Console bằng tài khoản IAM được cấp và **đổi mật khẩu tạm** khi được yêu cầu. **Không bắt buộc cài MFA.**
2. **Mở terminal EC2 (chọn 1 trong 2 cách):**
   - **Cách A (dễ nhất — trên trình duyệt):** Vào AWS Console (region **Singapore `ap-southeast-1`**) → EC2 → chọn `<EC2_INSTANCE_ID>` → **Connect** → tab **Session Manager** → **Connect**. Hệ thống tự vào đúng tài khoản Linux (`hieu`/`tuan`/`phong`) và tự nạp sẵn `python`, `hdfs`, `spark-submit`.
   - **Cách B (từ máy cá nhân qua AWS CLI v2 + Session Manager Plugin):**
     ```powershell
     aws login
     aws ssm start-session --region ap-southeast-1 --target <EC2_INSTANCE_ID>
     ```
3. **Kiểm tra nhanh trước mọi job Spark (bắt buộc trên single-node EC2):**
   ```bash
   /opt/cna/scripts/cna-healthcheck
   yarn application -list -appStates ACCEPTED,RUNNING
   cd /opt/cna/releases/app/citation-network-analytics
   ```
   *(Chỉ chạy khi `OVERALL STATUS: HEALTHY`, đĩa `< 80%`, và **không có** YARN application nào đang `RUNNING` để tránh tranh chấp 2 vCPU / 4 GB YARN RAM.)*

---

### Bước 1 — User `hieu` (Stage B: Dựng đồ thị trích dẫn trên toàn bộ dữ liệu chuẩn)

```bash
cd /opt/cna/releases/app/citation-network-analytics

HANDOFF_MANIFEST="hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json"
GRAPH_ROOT="hdfs://localhost:9000/cna/graph/v1"
LOG_FILE="/opt/cna/shared/reports/graph/graph-full-$(date -u +%Y%m%dT%H%M%SZ).log"

python -m scripts.graph.pipeline \
  --source-manifest "${HANDOFF_MANIFEST}" \
  --output-root "${GRAPH_ROOT}" \
  --data-contract-version 1.0.0 \
  --target-part-mib 128 \
  2>&1 | tee "${LOG_FILE}"
```

- **Lưu ý quan trọng cho `hieu`:**
  - Bước đầu tiên `Checking manifest, JSONL schemas and input SHA-256...` sẽ tính lại SHA-256 trên toàn bộ `6.1 GiB` HDFS qua Py4J nên **mất khoảng 6–7 phút im lặng trên màn hình** trước khi thanh tiến trình Spark xuất hiện — **đừng bấm Ctrl+C**, job không bị treo.
  - Nên chạy trong `tmux` hoặc `nohup` vì phiên SSM tự ngắt sau **20 phút** không có hoạt động bàn phím (`idleSessionTimeout: 20`).
  - Sau khi chạy xong, gửi đường dẫn `published_path/manifest/graph_manifest.json` (in ở cuối log) cho `tuan` và `phong`.

---

### Bước 2 — User `tuan` (Stage C: Tính toán Graph Analytics & PageRank)

```bash
cd /opt/cna/releases/app/citation-network-analytics

# Thay <GRAPH_RUN_ID> bằng run_id do Hieu bàn giao
GRAPH_MANIFEST="hdfs://localhost:9000/cna/graph/v1/runs/run_id=<GRAPH_RUN_ID>/manifest/graph_manifest.json"
ANALYTICS_ROOT="hdfs://localhost:9000/cna/analytics"
ANALYTICS_RUN_ID="analytics-$(date -u +%Y%m%dT%H%M%SZ)"
REPORTS_DIR="/opt/cna/shared/reports/analytics/${ANALYTICS_RUN_ID}"
mkdir -p "${REPORTS_DIR}"

python -m scripts.analytics.pipeline \
  --master yarn \
  --manifest "${GRAPH_MANIFEST}" \
  --output-root "${ANALYTICS_ROOT}" \
  --reports-dir "${REPORTS_DIR}" \
  --output-format parquet \
  --driver-memory 1g \
  --shuffle-partitions 16 \
  --max-iter 40 \
  --tol 1e-6 \
  --run-id "${ANALYTICS_RUN_ID}" \
  2>&1 | tee "${REPORTS_DIR}/${ANALYTICS_RUN_ID}.log"
```

- **Lưu ý quan trọng cho `tuan`:**
  - **Luôn giữ `--master yarn --driver-memory 1g`** (không để mặc định `local[4]` / `4g`).
  - Nên chạy trong `tmux` vì job full 25,17 triệu cạnh × 40 vòng lặp PageRank chạy nhiều phút.
  - Sau khi xong, kiểm tra `hdfs dfs -cat /cna/analytics/latest.json` rồi báo cho `phong`.

---

### Bước 3 — User `phong` (Stage D: Phân tích Xu hướng & Dashboard)

```bash
cd /opt/cna/releases/app/citation-network-analytics

# Thay <GRAPH_RUN_ID> bằng run_id do Hieu bàn giao
GRAPH_MANIFEST="hdfs://localhost:9000/cna/graph/v1/runs/run_id=<GRAPH_RUN_ID>/manifest/graph_manifest.json"
ANALYTICS_LATEST="hdfs://localhost:9000/cna/analytics/latest.json"
EVOLUTION_ROOT="hdfs://localhost:9000/cna/evolution"
EVOLUTION_RUN_ID="evolution-$(date -u +%Y%m%dT%H%M%SZ)"
REPORTS_DIR="/opt/cna/shared/reports/evolution/${EVOLUTION_RUN_ID}"
mkdir -p "${REPORTS_DIR}"

EVOLUTION_MANIFEST="$(
  python -m scripts.evolution.pipeline \
    --graph-manifest "${GRAPH_MANIFEST}" \
    --analytics-latest "${ANALYTICS_LATEST}" \
    --output-root "${EVOLUTION_ROOT}" \
    --reports-dir "${REPORTS_DIR}" \
    --output-format parquet \
    --master yarn \
    --driver-memory 1g \
    --shuffle-partitions 16 \
    --min-term-papers 20 \
    --max-terms 20 \
    --top-k-papers 5 \
    --run-id "${EVOLUTION_RUN_ID}" \
    2> "${REPORTS_DIR}/${EVOLUTION_RUN_ID}.log"
)"
echo "EVOLUTION_MANIFEST=${EVOLUTION_MANIFEST}"

# Kiểm tra sẵn sàng Dashboard
python -m scripts.evolution.dashboard --check --manifest "${EVOLUTION_MANIFEST}"

# Khởi chạy Dashboard phục vụ nội bộ trên cổng 8090
python -m scripts.evolution.dashboard --manifest "${EVOLUTION_MANIFEST}" --host 127.0.0.1 --port 8090
```

- **Mở Dashboard trên trình duyệt máy cá nhân (qua SSM Port Forwarding):**
  ```powershell
  aws ssm start-session --region ap-southeast-1 --target <EC2_INSTANCE_ID> `
    --document-name AWS-StartPortForwardingSession `
    --parameters "portNumber=8090,localPortNumber=8090"
  ```
  Sau đó truy cập `http://127.0.0.1:8090`.

---

## 6. Cẩm nang Troubleshooting nhanh cho cả nhóm

| Triệu chứng / Thông báo lỗi | Nguyên nhân gốc | Lệnh kiểm tra nhanh | Cách xử lý dứt điểm |
|---|---|---|---|
| `Permission denied (publickey)` khi dùng `ssh` | EC2 không cấu hình SSH key cho `hieu`/`tuan`/`phong`; đăng nhập chuẩn qua SSM. | Kiểm tra trên Console EC2 → Session Manager | Dùng **AWS Console Session Manager** hoặc `aws login` + `aws ssm start-session`. |
| Đăng nhập AWS Console báo bắt đổi mật khẩu | `password_reset_required: true` cho lần đầu (`tuan`, `phong`). | Đăng nhập trên trình duyệt | Đổi mật khẩu mới trên AWS Console; không cần bật MFA. |
| Phiên terminal bị đứt giữa chừng khi Spark đang chạy | `SSM-SessionManagerRunShell` đặt `idleSessionTimeout: 20` phút. | `yarn application -list` | Trước khi chạy job dài, mở `tmux new -s cna` (kết nối lại bằng `tmux attach -t cna`). |
| `ExpiredTokenException` khi dùng `aws ssm` trên máy cá nhân | Token phiên `aws login` hết hạn (~1 giờ). | `aws sts get-caller-identity` | Chạy lại `aws login` rồi chạy lại lệnh `aws ssm`. |
| `Permission denied` khi chạy `scripts/...py` | Gọi trực tiếp file `.py` thiếu `python` phía trước. | `ls -l scripts/...py` | Luôn gọi qua `python scripts/...py` hoặc `python -m scripts.<module>.pipeline`. |
| `java.nio.file.AccessDeniedException: /tmp/spark-local/...` | Thư mục tạm Spark mất quyền `1777`. | `ls -ld /tmp/spark-local` | Đã sửa sang `drwxrwxrwt` (`1777`); nếu tái phát sau reboot nhờ `root` chạy `chmod 1777 /tmp/spark-local`. |
| `Dashboard bundle bounds exceeded before collect` (Stage D) | Bảng `top_papers` vượt ngưỡng mặc định `16 MiB` khi giữ `--max-terms 100 --top-k-papers 10`. | Xem dòng cuối file `evolution-*.log` | Truyền `--max-terms 20 --top-k-papers 5` (nhẹ, chuẩn) hoặc tăng `--max-bundle-bytes 134217728 --max-bundle-rows 300000`. |
| YARN job ở trạng thái `ACCEPTED` mãi không chạy | Có 1 job Spark khác đang chiếm hết tài nguyên YARN single-node (`2 cores / 4 GB`). | `yarn application -list -appStates ACCEPTED,RUNNING` | Chờ job trước hoàn tất hoặc kiểm tra tiến trình treo (`yarn application -kill <app_id>` nếu là job của chính mình). |
| `Java heap space` / OOM ở Stage C hoặc D | Quên truyền `--master yarn --driver-memory 1g`, để mặc định `local[4]` / `4g`. | Xem `free -h` và log | Luôn truyền `--master yarn --driver-memory 1g --shuffle-partitions 16`. |
| Stage C trả về `SUCCESS_WITH_WARNINGS` (`NOT_CONVERGED`) | PageRank chưa đạt `tol=1e-6` trong `max_iter=20`. | `hdfs dfs -cat /cna/analytics/latest.json` | Chạy lại với `--max-iter 40` (hoặc `50`) nếu cần hội tụ tuyệt đối. |
| Cảnh báo dung lượng đĩa `>= 80%` | Nhiều bản chạy thử cũ trong `/cna/staging` hoặc log lớn. | `df -h /` và `hdfs dfs -du -h /cna` | Dọn dữ liệu tạm trong `/cna/staging/<tên-thử-nghiệm>` (tuyệt đối **không** xóa `/cna/processed/aminer-dblp-v10-v1.0.0-20261207` hoặc runs đã publish). |

---

## 7. Bằng chứng kiểm toán (Audit Trail các lệnh đã chạy trong phiên UAT)

| STT | SSM Command ID / Tool | Trạng thái | Tóm tắt kết quả xác minh |
|---:|---|---|---|
| 1 | `audit_iam_ec2.py` + `aws ssm get-document` + `list-user-tags` | `Exit 0` | Xác nhận MFA không bắt buộc (`AllowManageOwnPasswordAndOptionalMFA`), `SSMSessionRunAs` đúng cho cả 5 user, `tuan` & `phong` có `password_reset_required: true`. |
| 2 | `ff9c4043-755d-4afc-a322-4d04efa50b5f` | `Success (0)` | Xác nhận ma trận quyền Linux/HDFS cho `hieu`, `tuan`, `phong`, đủ 3 module code trên EC2, toàn bộ dịch vụ Hadoop/YARN/Spark/Airflow hoạt động. |
| 3 | `46ebf834-6436-4f56-b63b-6c254a1114a4` | `Success (0)` | Xác nhận `/etc/profile.d/cna-dev.sh` tự nạp môi trường khi login SSM (`umask 0002`); tạo sẵn `/opt/cna/shared/reports/{graph,analytics,evolution,orchestration}` (`2775`) và `/cna/graph/v1` (`775`). |
| 4 | `0f851bb4-e1cc-48cd-8376-71c7f35a1e9a` | `Success (0)` | Tạo tập mẫu UAT `25,000` bài báo và chạy thành công **Stage B dưới `su -l hieu`** (`application_1796603992104_0002`, `46.84s`, `SUCCESS`). |
| 5 | `2ee39d50-b80c-42b3-9587-ec9b2c290a30` | `Failed (1)` ở Stage D | **Stage C dưới `su -l tuan` PASS (`85.38s`, `SUCCESS_WITH_WARNINGS`)**; phát hiện bẫy `Dashboard bundle bounds exceeded` (`58.8 MiB`) ở Stage D (`phong`). |
| 6 | `aeee4cde-5547-4f3b-b5b8-1170d34febf5` | `Failed (1)` | Xác nhận ngưỡng mặc định `max_bundle_bytes = 16 MiB` trong `scripts/evolution/pipeline.py` (200 terms → `104 MiB`). |
| 7 | `a80d4aad-0ae0-46a6-869e-decc886181e9` | `Success (0)` | **Stage D dưới `su -l phong` PASS (`119.89s`, `10.1 MiB` bundle)** + **`dashboard --check` PASS (`Ready: evolution-uat-20261207-v3`)**. |
| 8 | `4bd8494d-c242-4fb3-9beb-7e5110a4ed09` | `Success (0)` | Dọn sạch `/cna/staging/uat-20261207` & `/tmp/cna-uat-20261207`; tạo sẵn toàn bộ thư mục con `_staging`/`_staging_pointers`/`runs`/`failed` quyền `775 hadoop:cna-dev`; `cna-healthcheck` cuối cùng **`HEALTHY`** (`44%` đĩa, `4.9 GiB` RAM trống). |
