# Báo cáo Thao tác Hoàn thiện Dữ liệu Canonical trên Cloud EC2 & Bàn giao cho Giai đoạn Dựng Đồ thị (User `hieu`)

- **Ngày thực hiện:** `2026-12-07` (`03:46Z` – `04:24Z` UTC / `10:46` – `11:24` GMT+7)
- **Môi trường Cloud:** AWS EC2 `<EC2_INSTANCE_ID>` (`<PRIVATE_HOSTNAME>`, region `ap-southeast-1`, Ubuntu 24.04, 77 GiB root EBS)
- **Phạm vi:** Xử lý toàn bộ dữ liệu gốc AMiner DBLP-Citation-network V10 (`4.08 GiB`), xác thực theo Data Contract `v1.0.0`, phát hành bất biến lên Local Shared Storage & HDFS, kiểm chứng toàn diện dưới đúng tài khoản `hieu`. **Không triển khai hay tác động tới Kafka.**
- **Trạng thái cuối cùng:** `READY FOR GRAPH CONSTRUCTION` (`OVERALL PLATFORM STATUS: HEALTHY`)

---

## 1. Tóm tắt kết quả bàn giao cho user `hieu`

| Hạng mục | Giá trị đã xác minh |
|---|---|
| **Handoff ID (bất biến)** | `aminer-dblp-v10-v1.0.0-20261207` |
| **HDFS Manifest URI (dùng cho Spark / Stage B)** | `hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json` |
| **HDFS Directory** | `/cna/processed/aminer-dblp-v10-v1.0.0-20261207` (`6.1 GiB`, owner `hadoop:cna-dev`, mode `0755`/`0644`) |
| **Local EC2 Handoff** | `/opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207` (`6.1 GiB`, group `cna-dev`, mode `0755`/`0644`) |
| **Ingestion Log** | `/opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log` |
| **Data Contract Version** | `1.0.0` (`processing_status = SUCCESS`) |
| **Chiều trích dẫn (Citation Direction)** | `RESOLVED` — `citing_paper_id -> cited_paper_id` (`--contract-direction paper_to_ref`) |
| **Số nút hợp lệ (`papers_clean.jsonl`)** | `3,079,007` bài báo (`3,576,344,462 bytes`) |
| **Số cạnh nội bộ (`citation_edges_internal.jsonl`)** | `25,166,994` cạnh có hướng (`2,969,705,292 bytes`) |
| **Số tham chiếu chưa phân giải (`reference_targets_unresolved.jsonl`)** | `0` (`0 bytes`) |
| **Số bản ghi lỗi / cách ly (`quarantine/*`)** | `0` bản ghi lỗi, `0` xung đột ID, `0` cạnh tự trỏ/trùng lặp |
| **Bất biến chất lượng (`invariants_check.all_passed`)** | `true` (đạt 4/4 phép đối soát) |
| **Kiểm chứng Preflight dưới user `hieu` (Local + HDFS PySpark)** | **`SUCCESS`** (`reasons: []`, khớp toàn bộ SHA-256 trên 6,1 GiB) |
| **Dung lượng đĩa EC2 sau hoàn tất** | `32G / 77G` (`42%`, còn trống `45G`, dưới ngưỡng cảnh báo `80%`) |

### Sơ đồ luồng dữ liệu & bàn giao trên Cloud

```mermaid
flowchart LR
    A["Raw Dataset trên EC2<br/>/opt/cna/shared/data/raw/dblp.v10/dblp-ref<br/>4 file JSONL (4.08 GiB)"]
    B["Streaming Processor (2-Pass + SQLite)<br/>python scripts/prepare_graph_data.py<br/>Data Contract v1.0.0 / paper_to_ref"]
    C["Local Canonical Handoff<br/>/opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207<br/>6.1 GiB (chgrp cna-dev)"]
    D["Contract Gate &amp; HDFS Publish<br/>hdfs dfs -put + chown hadoop:cna-dev<br/>hdfs://localhost:9000/cna/processed/..."]
    E["Verification dưới user hieu<br/>preflight_source_manifest (Local + HDFS PySpark)<br/>+ sửa quyền /tmp/spark-local (1777)"]
    F["Sẵn sàng cho Stage B (Hieu)<br/>python -m scripts.graph.pipeline<br/>Output: hdfs://localhost:9000/cna/graph/..."]

    A --> B --> C --> D --> E --> F
```

### Lệnh mẫu sẵn sàng để user `hieu` chạy dựng đồ thị (Stage B)

```bash
source /opt/cna/config/cna-env.sh
cd /opt/cna/releases/app/citation-network-analytics

python -m scripts.graph.pipeline \
  --source-manifest hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json \
  --output-root hdfs://localhost:9000/cna/graph/v1 \
  --data-contract-version 1.0.0 \
  --target-part-mib 128
```

---

## 2. Chẩn đoán nguyên nhân sự cố thực tế đã phát hiện trên Cloud

Trước khi xử lý dữ liệu, quá trình khảo sát read-only và kiểm thử thực tế trên EC2 đã chứng minh **3 nguyên nhân thực tế** gây lỗi cho user trên cloud:

1. **Lệnh chạy thiếu trình thông dịch `python` trong khi script không có quyền thực thi (`+x`):**
   - Bằng chứng trên EC2 (`SSM bcdd8bfb-3ee9-41a5-933a-f18913fd2a12`):
     ```text
     -rw-r--r-- 1 root cna-dev 4823 Dec  3 03:38 /opt/cna/releases/app/citation-network-analytics/scripts/prepare_graph_data.py
     ```
   - Mode là `0644` (không có bit `x`), nên gọi trực tiếp `scripts/prepare_graph_data.py ...` trên Linux chắc chắn bị `Permission denied`. Phải gọi qua `python scripts/prepare_graph_data.py ...` sau khi `source /opt/cna/config/cna-env.sh`.
2. **Thư mục raw mặc định bị rỗng, dữ liệu gốc nằm ở đường dẫn khác:**
   - Bằng chứng trên EC2 (`SSM bcdd8bfb-3ee9-41a5-933a-f18913fd2a12`):
     - `/opt/cna/shared/data/raw/aminer-v10-sample` → **rỗng**.
     - `/opt/cna/shared/data/raw/aminer-v10-full` → **rỗng**.
     - Dữ liệu gốc thực tế nằm tại `/opt/cna/shared/data/raw/dblp.v10/dblp-ref` (`dblp-ref-0.json` đến `dblp-ref-3.json`, tổng `4,381,343,395 bytes`).
   - Do hàm `discover_input_files` trong `scripts/aminer_v10/pipeline.py` chỉ quét cấp 1 theo pattern `dblp-ref-*.json`, nếu `$RAW_DIR` trỏ vào `aminer-v10-sample` hoặc thư mục cha `dblp.v10` sẽ lỗi `FileNotFoundError: No input files found matching criteria.`
3. **Lỗi ẩn chặn Spark của user `hieu` trên `/tmp/spark-local` (phát hiện khi test thực tế bằng user `hieu`):**
   - Bằng chứng (`SSM 20873c58-5043-468a-a3b6-b4f812d0a178` & `da05515e-f24b-4a49-8bd7-b70d630dc7dc`):
     ```text
     drwxrwxr-x 2 bao bao 4096 Dec  7 01:58 /tmp/spark-local
     java.nio.file.AccessDeniedException: /tmp/spark-local/blockmgr-42837513-065b-478e-b250-08e63509438f
     ```
   - Thư mục tạm của Spark bị sở hữu bởi `bao:bao` (`0775`), nên mọi job PySpark của `hieu` (và `tuan`, `phong`, `duy`, `airflow`) đều sẽ crash ngay khi tạo `BlockManager`. Đã khắc phục bằng quyền sticky-bit `1777` và group `cna-dev` (`drwxrwxrwt 2 bao cna-dev`).

---

## 3. Nhật ký toàn bộ thao tác, hành vi, lệnh thực thi & bằng chứng

Tất cả lệnh điều khiển EC2 được gửi qua **AWS Systems Manager (SSM)** từ máy trạm bằng danh tính `<REDACTED_AWS_PRINCIPAL_ARN>`, thực thi trên instance `<EC2_INSTANCE_ID>` (`region ap-southeast-1`).

### Giai đoạn 0 — Xác minh quyền truy cập AWS & trạng thái Online của EC2

- **Hành vi & lý do:** Kiểm tra danh tính AWS CLI đang đăng nhập và xác nhận EC2 Agent SSM đang `Online` trước khi thực hiện bất kỳ thao tác nào.
- **Lệnh thực thi:**
  ```powershell
  aws sts get-caller-identity
  aws ssm describe-instance-information --region ap-southeast-1 `
    --filters Key=InstanceIds,Values=<EC2_INSTANCE_ID> `
    --query "InstanceInformationList[0].[InstanceId,PingStatus,PlatformName,PlatformVersion]" --output json
  ```
- **Bằng chứng quan sát được:**
  - `Account`: `<AWS_ACCOUNT_ID>`, `Arn`: `<REDACTED_AWS_PRINCIPAL_ARN>` (exit code `0`).
  - EC2 SSM Status: `["<EC2_INSTANCE_ID>", "Online", "Ubuntu", "24.04"]` (exit code `0`).

---

### Giai đoạn 1 — Khảo sát hiện trạng EC2, Repo, Raw Data, Users và HDFS (Read-Only)

- **Hành vi & lý do:** Theo nguyên tắc *Inspect Before Modifying*, đọc toàn bộ cấu trúc đĩa, quyền user/group, phiên bản code trên `/opt/cna/releases/app/citation-network-analytics`, dung lượng đĩa trống, sức khỏe dịch vụ (`cna-healthcheck`), dữ liệu raw, và cấu trúc HDFS hiện có trước khi chạy xử lý.
- **Các lệnh SSM đã chạy:**
  1. **SSM Command ID `bcdd8bfb-3ee9-41a5-933a-f18913fd2a12`** (`Status: Success`, `ResponseCode: 0`):
     - Kiểm tra `whoami`, `id`, `df -h`, danh sách user (`hieu`, `bao`, `duy`, `tuan`, `phong`, `hadoop`, `airflow`), group `cna-dev`, quyền file `prepare_graph_data.py`, line ending (`head -n 1 | od -c`), nội dung `/opt/cna/shared/data/{raw,processed}` và `/opt/cna/scripts/cna-healthcheck`.
     - *Lưu ý kỹ thuật ghi nhận:* `AWS-RunShellScript` mặc định chạy bằng `/bin/sh` (`dash`) không hỗ trợ lệnh `source`, nên từ bước tiếp theo toàn bộ lệnh được bọc trong `bash -euo pipefail`.
  2. **SSM Command ID `9d1bd7aa-2f56-4c6c-8a75-5d030ecd886c`** (`Status: Success`, `ResponseCode: 0`):
     - Nạp `source /opt/cna/config/cna-env.sh`, kiểm tra `python --version`, `hdfs getconf -confKey fs.defaultFS`, `hdfs dfs -ls / /cna /cna/processed /cna/raw /cna/graph /user`, kiểm tra `--help` của `scripts/prepare_graph_data.py` và `scripts.graph.pipeline`.
  3. **SSM Command ID `f658ac0a-3fd4-4229-80d4-09d2e7017c99`** (`Status: Success`, `ResponseCode: 0`):
     - Kiểm tra đệ quy `hdfs dfs -ls -R /cna/processed /cna/raw /cna/staging` và thư mục `/opt/cna/workspaces`.
  4. **SSM Command ID `182d5427-d029-4cba-bef7-0963d058774b`** (`Status: Success`, `ResponseCode: 0`):
     - Kiểm tra SHA-256 của `prepare_graph_data.py` (`ebe5da04...`) và `pipeline.py` (`82be34e3...`), đọc định nghĩa `preflight_source_manifest` trong `scripts/graph/run_manager.py`.
- **Bằng chứng quan sát được:**
  - `Python`: `/opt/cna/environments/project-py311/bin/python` (`Python 3.11.18`).
  - `fs.defaultFS`: `hdfs://localhost:9000`.
  - Repo trên EC2: `/opt/cna/releases/app/citation-network-analytics`, commit `bac12cc Staged snapshot from main commit 0250bd9352e9`, shebang chuẩn LF (`#!/usr/bin/env python3\n`).
  - User `hieu`: `uid=1004(hieu) gid=1005(hieu) groups=1005(hieu),1003(cna-dev)`.
  - Dung lượng đĩa ban đầu: `/dev/root` dùng `20G / 77G` (`26%`, trống `57G`).
  - Cả `/opt/cna/shared/data/processed` (local) lẫn `/cna/processed` (HDFS) đều đang trống; 4 file gốc nằm tại `/opt/cna/shared/data/raw/dblp.v10/dblp-ref`.
  - `/opt/cna/scripts/cna-healthcheck`: `OVERALL STATUS: HEALTHY` (toàn bộ 9 systemd services đang `active`).

---

### Giai đoạn 2 — Chạy xử lý dữ liệu chuẩn hóa (`prepare_graph_data.py`) trên toàn bộ dataset

- **Hành vi & lý do:**
  - Thực thi `scripts/prepare_graph_data.py` bằng Python 3.11 từ `cna-env.sh` trên toàn bộ 4 file raw tại `/opt/cna/shared/data/raw/dblp.v10/dblp-ref`.
  - Truyền đầy đủ tham số khóa hợp đồng dữ liệu v1.0.0 (`--contract-direction paper_to_ref`, `--data-contract-version 1.0.0`, `--progress-interval 10000`) và ghi vào đường dẫn bất biến mới `/opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207` (không dùng `--overwrite` để bảo vệ tính bất biến).
  - Toàn bộ stdout/stderr được ghi về file log `/opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log` để không bị cắt log của SSM.
  - Vì chạy bằng `root`, ngay sau khi script hoàn tất, áp dụng `chgrp -R cna-dev` và `chmod -R u=rwX,g=rX,o=rX` để user `hieu` và các thành viên nhóm `cna-dev` đọc được nhưng không vô tình ghi đè dữ liệu đã publish.
- **SSM Command ID:** `28c554b2-bfe5-46ac-b80a-e88a07c1e503` (`Status: Success`, `ResponseCode: 0`)
- **Theo dõi tiến độ (Read-Only):** `5cf6c2e8-4737-4927-b1d6-ec0fd0502c3a` (xác nhận xong Pass 1, đang Pass 2 tại dòng `1,080,000`, đĩa `29%`) và `e0717c14-6650-4af3-9fcd-77f6c21cdf04` (xác nhận hoàn tất lúc `04:03:36Z`, đĩa `34%`).
- **Lệnh thực thi trên EC2:**
  ```bash
  source /opt/cna/config/cna-env.sh
  APP_DIR=/opt/cna/releases/app/citation-network-analytics
  RAW_DIR=/opt/cna/shared/data/raw/dblp.v10/dblp-ref
  HANDOFF_ID=aminer-dblp-v10-v1.0.0-20261207
  LOCAL_HANDOFF=/opt/cna/shared/data/processed/${HANDOFF_ID}
  LOG_DIR=/opt/cna/shared/reports/ingestion
  LOG_FILE=${LOG_DIR}/${HANDOFF_ID}.log

  mkdir -p /opt/cna/shared/data/processed "${LOG_DIR}"
  chgrp cna-dev /opt/cna/shared/reports "${LOG_DIR}"
  chmod 2775 /opt/cna/shared/reports "${LOG_DIR}"

  cd "${APP_DIR}"
  python scripts/prepare_graph_data.py \
    --input-dir "${RAW_DIR}" \
    --output-dir "${LOCAL_HANDOFF}" \
    --contract-direction paper_to_ref \
    --data-contract-version 1.0.0 \
    --progress-interval 10000 \
    > "${LOG_FILE}" 2>&1

  chgrp -R cna-dev "${LOCAL_HANDOFF}" "${LOG_FILE}"
  chmod -R u=rwX,g=rX,o=rX "${LOCAL_HANDOFF}"
  chmod 0644 "${LOG_FILE}"
  ```
- **Bằng chứng quan sát được:**
  - Thời gian chạy: `START_UTC=2026-12-07T03:54:06Z` → `END_UTC=2026-12-07T04:03:36Z` (**9 phút 30 giây**).
  - Log tổng kết từ `aminer_v10.cli`:
    ```text
    2026-12-07 04:03:36,104 [INFO] aminer_v10: Successfully published canonical outputs to /opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207
    2026-12-07 04:03:36,104 [INFO] aminer_v10.cli: === Processing Summary ===
    2026-12-07 04:03:36,105 [INFO] aminer_v10.cli: Status: SUCCESS
    2026-12-07 04:03:36,105 [INFO] aminer_v10.cli: Reference direction status: RESOLVED
    2026-12-07 04:03:36,105 [INFO] aminer_v10.cli: Total physical lines: 3079007
    2026-12-07 04:03:36,105 [INFO] aminer_v10.cli: Accepted unique papers: 3079007
    2026-12-07 04:03:36,105 [INFO] aminer_v10.cli: Exact duplicate records collapsed: 0
    2026-12-07 04:03:36,105 [INFO] aminer_v10.cli: Conflicting duplicate IDs quarantined: 0 (0 records)
    2026-12-07 04:03:36,105 [INFO] aminer_v10.cli: Internal reference pairs: 25166994
    2026-12-07 04:03:36,105 [INFO] aminer_v10.cli: Unresolved reference pairs: 0
    2026-12-07 04:03:36,105 [INFO] aminer_v10.cli: Invariants all passed: True
    ```

---

### Giai đoạn 3 — Xác thực Contract Gate & Phát hành dữ liệu lên HDFS

- **Hành vi & lý do:**
  - Đọc và in đầy đủ `manifest.json`, `reports/data_quality/quality_summary.json`, và `reports/reference_direction_evidence.json` làm bằng chứng đối soát.
  - Chạy kiểm tra Fail-Fast Contract Gate (tương đương cổng trong Airflow DAG `verify_and_publish_handoff`): chỉ cho phép upload lên HDFS nếu `processing_status == "SUCCESS"`, `data_contract_version == "1.0.0"`, `reference_direction_status == "RESOLVED"`, `reference_direction_convention == "citing_paper_id -> cited_paper_id"`, đủ 3 artifact bắt buộc (`papers_clean.jsonl`, `citation_edges_internal.jsonl`, `reference_targets_unresolved.jsonl`), và `invariants_check.all_passed == True`.
  - Thực thi `hdfs dfs -put` dưới tài khoản `hadoop` (HDFS superuser) vì HDFS bật `dfs.permissions.enabled=true` và `/cna/processed` thuộc sở hữu `hadoop:cna-dev` (`drwxrwxr-x`).
- **SSM Command ID:** `ac9fb739-89f7-4918-8a3a-2cb3b18b2b60` (`Status: Success`, `ResponseCode: 0`)
- **Lệnh thực thi trên EC2:**
  ```bash
  source /opt/cna/config/cna-env.sh
  HANDOFF_ID=aminer-dblp-v10-v1.0.0-20261207
  LOCAL_HANDOFF=/opt/cna/shared/data/processed/${HANDOFF_ID}
  HDFS_PARENT=/cna/processed
  HDFS_HANDOFF=${HDFS_PARENT}/${HANDOFF_ID}

  # 1. Contract Gate Check
  python - "${LOCAL_HANDOFF}/manifest.json" "${LOCAL_HANDOFF}/reports/data_quality/quality_summary.json" <<'PY'
  import json, sys
  m = json.load(open(sys.argv[1]))
  qs = json.load(open(sys.argv[2]))
  assert m['processing_status'] == 'SUCCESS'
  assert m['data_contract_version'] == '1.0.0'
  assert m['reference_direction_status'] == 'RESOLVED'
  assert m['reference_direction_convention'] == 'citing_paper_id -> cited_paper_id'
  fnames = {f['filename'] for f in m['output_files']}
  assert {'papers_clean.jsonl', 'citation_edges_internal.jsonl', 'reference_targets_unresolved.jsonl'}.issubset(fnames)
  assert qs['invariants_check']['all_passed'] is True
  print('GATE_PASS=True')
  PY

  # 2. Publish bất biến lên HDFS
  su -s /bin/bash hadoop -c "source /opt/cna/config/cna-env.sh \
    && hdfs dfs -mkdir -p ${HDFS_PARENT} \
    && if hdfs dfs -test -e ${HDFS_HANDOFF}; then echo 'ERROR: HDFS handoff already exists' >&2; exit 1; fi \
    && hdfs dfs -put -p ${LOCAL_HANDOFF} ${HDFS_PARENT}/ \
    && hdfs dfs -chgrp -R cna-dev ${HDFS_HANDOFF} \
    && hdfs dfs -chmod -R a+rX,go-w ${HDFS_HANDOFF}"
  ```
- **Bằng chứng quan sát được:**
  - `GATE_PASS=True`
  - Thời gian upload `6.1 GiB` lên HDFS: `HDFS_PUT_START=2026-12-07T04:05:35Z` → `HDFS_PUT_END=2026-12-07T04:07:22Z` (**1 phút 47 giây**).
  - `hdfs dfs -du -h -s /cna/processed/aminer-dblp-v10-v1.0.0-20261207`: `6.1 G  6.1 G` (replication factor = `1`).
  - Đĩa `/dev/root` sau khi đẩy HDFS: `32G / 77G` (`42%`, còn trống `45G`).

---

### Giai đoạn 4 — Chuẩn hóa quyền HDFS, Kiểm chứng trực tiếp dưới tài khoản `hieu` & Khắc phục `/tmp/spark-local`

- **Hành vi & lý do:**
  - Do cờ `-p` trong `hdfs dfs -put -p` giữ nguyên chủ sở hữu cục bộ `root`, tiến hành chuẩn hóa chủ sở hữu HDFS sang `hadoop:cna-dev` cho đồng nhất với cây thư mục `/cna/*`.
  - Chuyển ngữ cảnh thực thi sang **đúng tài khoản `hieu`** (`su -s /bin/bash hieu`) để mô phỏng chính xác điều kiện chạy của thành viên dựng đồ thị:
    1. Kiểm tra quyền đọc `manifest.json` trên HDFS và Local, quyền ghi vào `/cna/graph`.
    2. Đối chiếu SHA-256 của `manifest.json` giữa Local và HDFS.
    3. Đọc trực tiếp dòng mẫu từ `papers_clean.jsonl` và `citation_edges_internal.jsonl` trên HDFS, đối chiếu khớp 100% tập khóa với `NODE_REQUIRED_COLUMNS` và `EDGE_REQUIRED_COLUMNS` trong `scripts/graph/contract.py`.
    4. Gọi trực tiếp hàm **`preflight_source_manifest()`** của chính module dựng đồ thị (`scripts/graph/run_manager.py`) cho cả **LocalFileSystem** và **HadoopFileSystem (PySpark)** — hàm này xác thực hợp đồng dữ liệu, đường dẫn khai báo, kích thước file và đối chiếu lại toàn bộ SHA-256 trên 6,1 GiB dữ liệu.
- **Lịch sử các lần chạy kiểm chứng (ghi nhận minh bạch cả lỗi phát hiện được):**
  1. **SSM Command ID `d9718cef-e30c-403d-ab16-acb0fbea26ae`:**
     - Thành công bước chuẩn hóa chủ sở hữu HDFS sang `hadoop:cna-dev` (`-rw-r--r-- 1 hadoop cna-dev` / `drwxr-xr-x - hadoop cna-dev`).
     - Thành công toàn bộ kiểm tra bash dưới `hieu`: `USER=hieu`, `HDFS_MANIFEST_READABLE=True`, `HDFS_GRAPH_WRITABLE=True`, `LOCAL_MANIFEST_READABLE=True`, SHA-256 `manifest.json` trùng khớp tuyệt đối giữa Local và HDFS (`041576d5bd6e45e2ac4f4c7438fde9538f3e85d6a29aa4638dda7447fdd8327d`), đọc thành công mẫu JSONL nút & cạnh từ HDFS.
     - Dừng ở đoạn Python inline do lỗi import nhầm hằng `DATA_CONTRACT_VERSION` từ `scripts.graph.contract` (hằng này không định nghĩa trong `contract.py`).
  2. **SSM Command ID `20873c58-5043-468a-a3b6-b4f812d0a178`:**
     - Sửa import, chạy kiểm tra schema và `preflight_source_manifest`:
       - `SCHEMA_KEYS_MATCH=True` (`9/9` khóa nút & `2/2` khóa cạnh khớp 100%).
       - **`LOCAL_PREFLIGHT`**: `"status": "SUCCESS"`, `"reasons": []` (đã đối chiếu xong SHA-256 cục bộ 6,1 GiB).
       - Khi khởi tạo `SparkSession` dưới user `hieu` để chạy `HDFS_PREFLIGHT`, phát hiện lỗi hệ thống trên EC2: `java.nio.file.AccessDeniedException: /tmp/spark-local/blockmgr-...`.
  3. **SSM Command ID `da05515e-f24b-4a49-8bd7-b70d630dc7dc`** (`Status: Success`, `ResponseCode: 0`):
     - Khắc phục quyền `/tmp/spark-local` từ `drwxrwxr-x 2 bao bao` sang `drwxrwxrwt 2 bao cna-dev` (`chmod 1777`).
     - Chạy lại trọn vẹn `HDFS_PREFLIGHT` qua PySpark dưới tài khoản `hieu` và chạy `/opt/cna/scripts/cna-healthcheck` cuối cùng.
- **Lệnh khắc phục & xác minh cuối cùng trên EC2:**
  ```bash
  # 1. Chuẩn hóa chủ sở hữu HDFS
  su -s /bin/bash hadoop -c "source /opt/cna/config/cna-env.sh \
    && hdfs dfs -chown -R hadoop:cna-dev /cna/processed/aminer-dblp-v10-v1.0.0-20261207 \
    && hdfs dfs -chmod -R a+rX,go-w /cna/processed/aminer-dblp-v10-v1.0.0-20261207"

  # 2. Sửa quyền thư mục tạm Spark dùng chung cho mọi user cna-dev
  chgrp cna-dev /tmp/spark-local
  chmod 1777 /tmp/spark-local

  # 3. Chạy preflight_source_manifest trên HDFS bằng PySpark dưới đúng tài khoản hieu
  su -s /bin/bash hieu <<'HIEU_EOF'
  set -euo pipefail
  source /opt/cna/config/cna-env.sh
  cd /opt/cna/releases/app/citation-network-analytics
  python - <<'PY'
  import json
  from pyspark.sql import SparkSession
  from scripts.graph.run_manager import filesystem_for_path, preflight_source_manifest

  hdfs_manifest = 'hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json'
  spark = (
      SparkSession.builder.master('local[1]')
      .appName('cna-preflight-verify-hieu')
      .config('spark.ui.enabled', 'false')
      .config('spark.eventLog.enabled', 'false')
      .getOrCreate()
  )
  spark.sparkContext.setLogLevel('ERROR')
  try:
      hfs = filesystem_for_path(hdfs_manifest, spark)
      res = preflight_source_manifest(hfs, hdfs_manifest, None, None, {'1.0.0'}, '1.0.0', None)
      print(json.dumps({
          'status': res.status,
          'reasons': res.reasons,
          'data_contract_version': res.data_contract_version,
          'reference_direction_status': res.reference_direction_status,
          'reference_direction_convention': res.reference_direction_convention,
          'nodes_path': res.nodes_path,
          'edges_path': res.edges_path,
          'unresolved_references_path': res.unresolved_references_path,
      }, indent=2))
      assert res.status == 'SUCCESS'
  finally:
      spark.stop()
  PY
  HIEU_EOF

  # 4. Kiểm tra sức khỏe toàn hệ thống
  /opt/cna/scripts/cna-healthcheck
  ```
- **Bằng chứng xác minh cuối cùng (`SSM da05515e-f24b-4a49-8bd7-b70d630dc7dc`):**
  ```json
  {
    "status": "SUCCESS",
    "reasons": [],
    "data_contract_version": "1.0.0",
    "reference_direction_status": "RESOLVED",
    "reference_direction_convention": "citing_paper_id -> cited_paper_id",
    "nodes_path": "hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/papers_clean.jsonl",
    "edges_path": "hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/citation_edges_internal.jsonl",
    "unresolved_references_path": "hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/reference_targets_unresolved.jsonl"
  }
  ```
  - `/opt/cna/scripts/cna-healthcheck` (`2026-12-07T04:23:55Z`): `OVERALL STATUS: HEALTHY`, RAM khả dụng `4.7Gi / 7.6Gi`, đĩa dùng `42%` (`32G / 77G`), toàn bộ PostgreSQL / HDFS / YARN / Spark History / Airflow hoạt động bình thường.

---

## 4. Bằng chứng đối soát dữ liệu & Checksum (Evidence Tables)

### 4.1. Đầu vào gốc (`input_files` trong `manifest.json`)

| Tên file | Số dòng vật lý | Kích thước (bytes) | SHA-256 |
|---|---:|---:|---|
| `dblp-ref-0.json` | `1,000,000` | `1,293,823,315` | `e2976cf353ce092c57124a65f9c36a8255f6878c5e682dd294364b238431f615` |
| `dblp-ref-1.json` | `1,000,000` | `1,524,492,609` | `71ef6ec038804fb912baf3abc5af78595f697efe1531fd5d7a1009f5c9cabfb1` |
| `dblp-ref-2.json` | `1,000,000` | `1,467,129,164` | `318a0236b63adb5049164c69bc12aabf9f1976125990127d0d1b848218a4ae9f` |
| `dblp-ref-3.json` | `79,007` | `95,898,307` | `d8b018cfdf1ef2902ab6a74a6fa30afa255711637971748d4a666162c5902c4f` |
| **Tổng cộng** | **`3,079,007`** | **`4,381,343,395`** | — |

### 4.2. Sản phẩm bàn giao đầu ra (`output_files` trong `manifest.json` & HDFS)

| File | Số bản ghi | Kích thước (bytes) | SHA-256 (đã kiểm khớp Local & HDFS) |
|---|---:|---:|---|
| `papers_clean.jsonl` | `3,079,007` | `3,576,344,462` | `43dfa9d414c77aa7069e0a46af272cada8b76eb0b9144d25ca331e1bfb8b2e1b` |
| `citation_edges_internal.jsonl` | `25,166,994` | `2,969,705,292` | `1f3d7fe90ae5e33d802b07bf7a5071b47e7c4619015fc9e001432ee944a01d4b` |
| `reference_targets_unresolved.jsonl` | `0` | `0` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `quarantine/records.jsonl` | `0` | `0` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `quarantine/reference_entries.jsonl` | `0` | `0` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `reports/data_quality/quality_summary.json` | `1` | `2,241` | `222bb6afe93a8b844d9a27037ac04c3f344f84b4cf82fc6ff1c1b92b25ab43c7` |
| `reports/reference_direction_evidence.json` | `1` | `1,881` | `80aff1a9f554c43d121bfa396c458073d9e1d536c3d397b85f0ef33ba9aa7851` |
| `manifest.json` *(metadata gốc)* | `1` | `2,948` | `041576d5bd6e45e2ac4f4c7438fde9538f3e85d6a29aa4638dda7447fdd8327d` |
| `README_HANDOFF.md` *(tài liệu tóm tắt)* | — | `2,058` | — |
| `logs/processing.log` *(nhật ký chạy)* | — | `78,699` | — |

### 4.3. Tổng hợp chất lượng dữ liệu & Bằng chứng chiều trích dẫn

- **Chất lượng trường dữ liệu (`quality_summary.json`):**
  - `year`: hợp lệ `3,079,007 / 3,079,007` (dải năm `1936` – `2018`, `0` ngoài phạm vi).
  - `n_citation`: hợp lệ `3,079,007 / 3,079,007` (từ `0` đến `73,362`; có `718,250` bài báo có `n_citation = 0`).
  - `title`: hợp lệ `3,079,007 / 3,079,007`.
  - Cờ chất lượng metadata được bảo toàn nguyên vẹn (không tự ý xóa/sửa): `MISSING_ABSTRACT` (`530,475`), `EMPTY_VENUE` (`506,699`), `MISSING_REFERENCES` (`362,865`), `EMPTY_REFERENCES` (`212,019`), `MISSING_AUTHORS` (`4`).
- **Bằng chứng thống kê chiều trích dẫn (`reference_direction_evidence.json`):**
  - Trong toàn bộ `25,166,994` cạnh nội bộ (100% có đủ năm xuất bản ở cả 2 đầu):
    - `paper_year > ref_year`: `24,138,044` cạnh.
    - `paper_year == ref_year`: `852,869` cạnh.
    - `paper_year < ref_year`: `176,081` cạnh.
  - Tỷ lệ ủng hộ chiều `paper -> ref` (`year_citing >= year_cited`): **`99.3003%`**, hoàn toàn nhất quán với quy ước đã phê duyệt `citing_paper_id -> cited_paper_id`.
- **Bản ghi mẫu đọc trực tiếp từ HDFS bởi user `hieu`:**
  - Nút (`papers_clean.jsonl`): đủ 9 khóa bắt buộc `['paper_id', 'title', 'authors', 'venue', 'year', 'n_citation_source', 'abstract', 'metadata_quality_flags', 'extra_fields_json']`.
  - Cạnh (`citation_edges_internal.jsonl`):
    ```json
    {"citing_paper_id": "00127ee2-cb05-48ce-bc49-9de556b93346", "cited_paper_id": "51c7e02e-f5ed-431a-8cf5-f761f266d4be"}
    {"citing_paper_id": "00127ee2-cb05-48ce-bc49-9de556b93346", "cited_paper_id": "69b625b9-ebc5-4b60-b385-8a07945f5de9"}
    ```

---

## 5. Giải nghĩa các thuật ngữ kỹ thuật trong quy trình tạo dữ liệu chuẩn cho bên dựng đồ thị

| Thuật ngữ | Giải nghĩa chi tiết & Vai trò trong dự án |
|---|---|
| **Canonical Data / Canonical Handoff (Dữ liệu chuẩn hóa / Gói bàn giao chuẩn)** | Phiên bản dữ liệu duy nhất đã được làm sạch, chuẩn hóa cấu trúc trường, kiểm chứng toàn vẹn và đóng gói kèm `manifest.json` làm "nguồn sự thật duy nhất" (Single Source of Truth) để các giai đoạn sau (Dựng đồ thị, MapReduce, Phân tích xu hướng) cùng đọc vào mà không phải xử lý lại dữ liệu thô. |
| **Data Contract (`v1.0.0`)** | Bản "hợp đồng dữ liệu" quy định chặt chẽ tên trường, kiểu dữ liệu, trường nào được phép `null`, định dạng file, và ý nghĩa chiều cạnh giữa bên Data Engineering (tạo dữ liệu) và bên Graph Construction (dựng đồ thị). Nếu dữ liệu lệch khỏi phiên bản `1.0.0`, bước dựng đồ thị sẽ tự động chặn lại thay vì chạy ra kết quả sai ngầm. |
| **DE-07 Handoff** | Mốc bàn giao dữ liệu chính thức từ nhóm Data Engineering (DE) sang nhóm Graph Construction (CG). Một gói DE-07 hợp lệ bắt buộc có `manifest.json`, `papers_clean.jsonl`, `citation_edges_internal.jsonl`, `reference_targets_unresolved.jsonl`, và `quality_summary.json`. |
| **Streaming Two-Pass Pipeline & SQLite Disk-Backed Index** | Kỹ thuật xử lý file lớn (`> 4 GiB`) bằng cách đọc từng dòng một (streaming) thay vì nạp cả file vào RAM. **Pass 1** duyệt toàn bộ file để ghi danh sách `paper_id` và mã băm nội dung vào chỉ mục SQLite lưu trên đĩa nhằm phát hiện trùng lặp/xung đột với lượng RAM cố định; **Pass 2** duyệt lại để xuất nút chuẩn hóa và đối chiếu hai đầu của từng cạnh trích dẫn với chỉ mục SQLite đó. |
| **JSONL (JSON Lines), UTF-8 không BOM, LF (`\n`)** | Định dạng mỗi dòng vật lý là một đối tượng JSON độc lập, mã hóa UTF-8 không chứa ký tự đánh dấu đầu file (BOM), xuống dòng chuẩn Linux (`\n`). Định dạng này **có thể chia khối song song (splittable)** trên HDFS để Spark/Hadoop đọc phân tán bằng nhiều task cùng lúc (khác với file JSON mảng lớn hoặc file `.gz` đơn khối). |
| **Directed Simple Graph `G = (V, E)` (Đồ thị đơn có hướng)** | Mô hình toán học của mạng trích dẫn: tập đỉnh `V` là các `paper_id` duy nhất từ `papers_clean.jsonl`; tập cạnh có hướng `E` là các cặp duy nhất `(citing_paper_id, cited_paper_id)` mà cả hai đầu đều thuộc `V`, không có cạnh tự trỏ (`u != v`) và không có cạnh trùng lặp. |
| **Citation Direction (`paper_to_ref` / `RESOLVED` vs `UNRESOLVED`)** | Quy ước hướng mũi tên trích dẫn. Với `--contract-direction paper_to_ref`, một bản ghi bài báo `A` có mục `B` trong mảng `references` được chuẩn hóa thành cạnh `A -> B` (`citing_paper_id -> cited_paper_id`, nghĩa là A trích dẫn B) và ghi trạng thái `RESOLVED`. Nếu không truyền cờ này, trạng thái là `UNRESOLVED` và bên dựng đồ thị sẽ từ chối chạy. |
| **Internal Reference Pairs vs Unresolved Reference Targets** | **Internal (`citation_edges_internal.jsonl`)**: cạnh trích dẫn mà cả bài trích dẫn lẫn bài được trích dẫn đều tồn tại trong tập đỉnh `V` của bộ dữ liệu V10 — dùng để dựng tập cạnh `E`. **Unresolved (`reference_targets_unresolved.jsonl`)**: các tham chiếu trỏ tới ID không nằm trong tập `V` — chỉ lưu để kiểm toán (audit), tuyệt đối không tự ý tạo đỉnh ảo. |
| **Quarantine (Khu cách ly dữ liệu lỗi)** | Thư mục `quarantine/` chứa các bản ghi hoặc mục tham chiếu vi phạm định dạng (JSON hỏng, thiếu `id`, hai bản ghi cùng `id` nhưng nội dung xung đột, cạnh tự trỏ `self_reference`, trùng tham chiếu...). Dữ liệu lỗi được tách riêng để kiểm tra chứ không âm thầm xóa bỏ. Trong lần chạy này, tất cả file quarantine đều có `0` dòng. |
| **Invariants & Reconciliation (`invariants_check.all_passed`)** | Tập các phương trình bảo toàn bắt buộc phải đúng tuyệt đối sau khi chạy, ví dụ: *tổng dòng vật lý = dòng trống + JSON lỗi + JSON sai kiểu + bản ghi thiếu ID + bản ghi chấp nhận + bản ghi trùng khớp + bản ghi xung đột*. Chỉ khi tất cả phép đối soát đều `true` thì pipeline mới cho phép publish. |
| **Staging Directory & Atomic Publish** | Pipeline ghi toàn bộ file trung gian vào một thư mục ẩn tạm (`.staging_*`) trước. Chỉ khi xử lý thành công 100%, tính xong SHA-256 và vượt qua mọi invariant, thư mục tạm mới được đổi tên một lần duy nhất (atomic rename) sang thư mục đích. Nhờ đó không bao giờ tồn tại dữ liệu dở dang (partial/corrupted output). |
| **Immutable Handoff (Bàn giao bất biến)** | Mỗi lần xuất dữ liệu đều gắn một `HANDOFF_ID` duy nhất theo phiên bản/ngày và **không bao giờ ghi đè** dữ liệu cũ. Điều này giúp mọi kết quả dựng đồ thị và thí nghiệm về sau luôn truy vết ngược được chính xác nguồn dữ liệu đầu vào (reproducibility). |
| **`manifest.json` & SHA-256 Checksum** | `manifest.json` là "hồ sơ khai sinh" của gói bàn giao, ghi lại phiên bản parser, phiên bản contract, danh sách toàn bộ file đầu vào/đầu ra, số lượng bản ghi, kích thước byte và mã băm mật mã **SHA-256**. Chỉ cần sai lệch 1 bit khi truyền dữ liệu lên HDFS, mã SHA-256 sẽ thay đổi và bị phát hiện ngay lập tức. |
| **`metadata_quality_flags` & `extra_fields_json`** | Thay vì xóa bỏ các bài báo thiếu `abstract` hay `venue` rỗng (vốn rất phổ biến trong dữ liệu học thuật thực tế), pipeline giữ nguyên bài báo và gắn nhãn chất lượng vào mảng `metadata_quality_flags` (ví dụ `MISSING_ABSTRACT`, `EMPTY_VENUE`). Mọi trường ngoài schema chuẩn (nếu có) được gom vào chuỗi JSON `extra_fields_json` để không thất thoát dữ liệu. |
| **Preflight Gate (`preflight_source_manifest`)** | Bước kiểm tra tiền kiểm tự động đầu tiên của module dựng đồ thị (`scripts/graph/run_manager.py`). Trước khi khởi chạy job Spark nặng trên YARN, hàm này đọc `manifest.json`, xác nhận phiên bản contract `1.0.0`, trạng thái `RESOLVED`, sự tồn tại của các file khai báo và đối chiếu lại toàn bộ SHA-256. |
| **HDFS, Ownership (`hadoop:cna-dev`) & Sticky Bit (`1777`)** | **HDFS** là hệ thống tệp phân tán của Hadoop (`hdfs://localhost:9000`) nơi Spark đọc/ghi dữ liệu lớn. Đặt chủ sở hữu `hadoop:cna-dev` và quyền `0755/0644` giúp mọi thành viên nhóm `cna-dev` (bao gồm `hieu`) đọc được dữ liệu an toàn mà không ghi đè nhầm. **Sticky bit (`1777`, hiển thị `drwxrwxrwt`)** trên `/tmp/spark-local` cho phép mọi user tạo thư mục tạm Spark riêng của mình nhưng không thể xóa thư mục của user khác. |
| **AWS SSM (`AWS-RunShellScript`)** | Dịch vụ của AWS cho phép gửi và thực thi lệnh quản trị trực tiếp lên máy chủ EC2 qua agent nội bộ mà không cần mở cổng SSH công khai, đồng thời tự động lưu lại mã định danh từng lệnh (`CommandId`) phục vụ kiểm toán. |

---

## 6. Ghi chú & Lưu ý vận hành còn mở (nếu có)

- **Về hiệu năng bước Preflight trên HDFS:** Khi `scripts.graph.pipeline` kiểm tra SHA-256 của 6,1 GiB trên HDFS qua `HadoopFileSystem.sha256` (Py4J), bước preflight mất khoảng **6–7 phút** trên EC2 single-node trước khi bắt đầu bước chuyển đổi Parquet trên Spark/YARN — đây là hành vi bình thường, không phải treo job.
- **Không chạy đồng thời nhiều job Spark trên EC2 single-node:** Trước khi user `hieu` chạy `scripts.graph.pipeline` trên YARN, cần đảm bảo không có ứng dụng YARN nào khác đang chạy (`yarn application -list -appStates ACCEPTED,RUNNING`) và dung lượng đĩa còn dưới 80% (hiện đang ở mức an toàn `42%`).
