# Báo cáo Toàn bộ Lệnh Thực thi & Nhật ký Log Hệ thống trên Cloud EC2 (`2026-12-07`)

- **Instance:** `<EC2_INSTANCE_ID>` (`<PRIVATE_HOSTNAME>`, `ap-southeast-1`, Ubuntu 24.04)
- **Danh tính điều khiển:** `<REDACTED_AWS_PRINCIPAL_ARN>` (qua AWS SSM `AWS-RunShellScript`)
- **Gói dữ liệu bàn giao:** `aminer-dblp-v10-v1.0.0-20261207`
- **File log nguyên bản (634 dòng, đã tải về repo & kiểm khớp SHA-256):** [aminer-dblp-v10-v1.0.0-20261207.log](logs/aminer-dblp-v10-v1.0.0-20261207.log)
- **Báo cáo tổng hợp & giải nghĩa thuật ngữ:** [cloud_canonical_handoff_report_20261207.md](cloud_canonical_handoff_report_20261207.md)

---

## 1. Hệ thống có lưu log sau khi chạy không? Lưu ở đâu?

**Có.** Toàn bộ quá trình chạy xử lý dữ liệu và thao tác hệ thống được lưu lại tự động tại **4 vị trí độc lập** (có thể đối chiếu chéo bằng SHA-256):

| STT | Loại log | Vị trí lưu trữ | Kích thước / Số dòng | SHA-256 đã xác minh | Ghi chú |
|---:|---|---|---:|---|---|
| 1 | **Ingestion Full CLI Log** (EC2 Local) | `/opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log` | `79,796 bytes` (`634 dòng`) | `964af5a9c7f53dd4dd2c32da6856c35f5ad876214ebd6a56d0fcdcfa5b788982` | Lưu đủ cả `aminer_v10.cli` (tìm file + bảng tổng kết) và `aminer_v10` (Pass 1 & Pass 2). Đã sao lưu nguyên văn vào repo tại [logs/aminer-dblp-v10-v1.0.0-20261207.log](logs/aminer-dblp-v10-v1.0.0-20261207.log) (`MATCH: True`). |
| 2 | **Canonical Processing Log** (EC2 Local) | `/opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207/logs/processing.log` | `78,699 bytes` (`622 dòng`) | `9db0e355b7d6aa958c232fafcda21dd1188f6ac14161a826070f127dd1b1d2d0` | Do `scripts/aminer_v10/pipeline.py` tự động ghi vào gói bàn giao trước khi atomic publish. |
| 3 | **Canonical Processing Log** (HDFS) | `hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/logs/processing.log` | `78,699 bytes` (`622 dòng`) | `9db0e355b7d6aa958c232fafcda21dd1188f6ac14161a826070f127dd1b1d2d0` | Khớp tuyệt đối 100% với bản Local EC2. |
| 4 | **AWS SSM Command Audit Logs** (AWS Control Plane + EC2 Local) | AWS SSM `list-commands` / `get-command-invocation` và thư mục `/var/lib/amazon/ssm/<EC2_INSTANCE_ID>/document/orchestration/<CommandId>/` | 13 thư mục lệnh (phiên `2026-12-07`) | — | Lưu toàn bộ script đã chạy, `CommandId`, thời điểm thực thi, `ResponseCode`, `stdout` và `stderr` của từng lệnh điều khiển. |

> **Giải thích vì sao file (1) nhiều hơn file (2) đúng 12 dòng (`634` vs `622`):**
> `processing.log` được gắn vào logger `aminer_v10` (chỉ ghi phần lõi trong `pipeline.py`), còn `aminer-dblp-v10-v1.0.0-20261207.log` gom toàn bộ `stdout/stderr` của tiến trình CLI, nên có thêm 1 dòng `Discovered 4 input file(s)` ở đầu và 11 dòng `=== Processing Summary ===` ở cuối từ logger `aminer_v10.cli`.

---

## 2. Danh sách toàn bộ lệnh AWS SSM đã thực thi trong phiên (theo thứ tự thời gian)

Trích xuất trực tiếp từ `aws ssm list-commands --region ap-southeast-1 --instance-id <EC2_INSTANCE_ID> --filters key=InvokedAfter,value=2026-12-07T03:45:00Z`:

| STT | Thời gian (GMT+7) | SSM Command ID | Trạng thái | Mô tả thao tác |
|---:|---|---|---|---|
| 1 | `2026-12-07 10:50:12` | `bcdd8bfb-3ee9-41a5-933a-f18913fd2a12` | `Success` (`0`) | Khảo sát read-only: `whoami`, `df -h`, users/groups, quyền `prepare_graph_data.py`, `/opt/cna/shared/data/{raw,processed}`, `cna-healthcheck`. |
| 2 | `2026-12-07 10:50:57` | `9d1bd7aa-2f56-4c6c-8a75-5d030ecd886c` | `Success` (`0`) | Khảo sát read-only qua `bash`: nạp `cna-env.sh`, `python --version`, `hdfs dfs -ls`, `--help` của `prepare_graph_data.py` và `scripts.graph.pipeline`. |
| 3 | `2026-12-07 10:51:39` | `f658ac0a-3fd4-4229-80d4-09d2e7017c99` | `Success` (`0`) | Kiểm tra đệ quy `/cna/processed`, `/cna/raw`, `/cna/staging` trên HDFS và `/opt/cna/workspaces`. |
| 4 | `2026-12-07 10:52:19` | `182d5427-d029-4cba-bef7-0963d058774b` | `Success` (`0`) | Kiểm tra SHA-256 của `prepare_graph_data.py` & `pipeline.py`, đọc hàm `preflight_source_manifest` trong `scripts/graph/run_manager.py`. |
| 5 | `2026-12-07 10:54:06` | `28c554b2-bfe5-46ac-b80a-e88a07c1e503` | `Success` (`0`) | **Chạy chính:** `python scripts/prepare_graph_data.py` xử lý toàn bộ 4 file raw (`4.08 GiB`), ghi log vào `/opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log`, cấp quyền đọc `cna-dev`. |
| 6 | `2026-12-07 10:58:18` | `5cf6c2e8-4737-4927-b1d6-ec0fd0502c3a` | `Success` (`0`) | Đọc 10 dòng cuối log tiến độ & `df -h /` trong lúc Pass 2 đang chạy (đạt dòng `1,080,000`, đĩa `29%`). |
| 7 | `2026-12-07 11:03:53` | `e0717c14-6650-4af3-9fcd-77f6c21cdf04` | `Success` (`0`) | Đọc 10 dòng cuối log tiến độ & `df -h /` (xác nhận hoàn tất `Status: SUCCESS`, `Invariants all passed: True`, đĩa `34%`). |
| 8 | `2026-12-07 11:05:34` | `ac9fb739-89f7-4918-8a3a-2cb3b18b2b60` | `Success` (`0`) | **Phát hành HDFS:** In `manifest.json`, `quality_summary.json`, `reference_direction_evidence.json`; chạy Contract Gate (`GATE_PASS=True`); `hdfs dfs -put` `6.1 GiB` lên `/cna/processed/aminer-dblp-v10-v1.0.0-20261207`. |
| 9 | `2026-12-07 11:10:40` | `d9718cef-e30c-403d-ab16-acb0fbea26ae` | `Failed` (`1`) | Chuẩn hóa chủ sở hữu HDFS sang `hadoop:cna-dev`, xác minh quyền đọc/ghi/checksum/sample JSONL dưới user `hieu` đều **PASS**; dừng ở dòng import sai tên hằng `DATA_CONTRACT_VERSION` trong đoạn Python test inline. |
| 10 | `2026-12-07 11:12:56` | `20873c58-5043-468a-a3b6-b4f812d0a178` | `Failed` (`1`) | Kiểm tra schema (`SCHEMA_KEYS_MATCH=True`) & `LOCAL_PREFLIGHT` (`SUCCESS`, `reasons: []`) đều **PASS** dưới user `hieu`; **phát hiện lỗi ẩn hệ thống** `AccessDeniedException: /tmp/spark-local/blockmgr-...` khi khởi tạo Spark dưới user `hieu`. |
| 11 | `2026-12-07 11:16:49` | `da05515e-f24b-4a49-8bd7-b70d630dc7dc` | `Success` (`0`) | **Khắc phục & Xác minh cuối:** Sửa `/tmp/spark-local` (`chmod 1777`, `chgrp cna-dev`), chạy thành công `HDFS_PREFLIGHT` qua PySpark dưới đúng user `hieu` (`SUCCESS`, `reasons: []`) và chạy `cna-healthcheck` (`HEALTHY`). |
| 12 | `2026-12-07 11:34:50` | `1f088074-d448-4cf0-b6df-570fbca8971b` | `Success` (`0`) | Kiểm tra metadata, số dòng, SHA-256 và các mốc chính của 2 file log trên EC2 & HDFS cùng danh sách log SSM. |
| 13 | `2026-12-07 11:35:32` | `2ec3d71c-9eee-4f7e-8091-a6e6b274ad18` | `Success` (`0`) | Nén `gzip + base64` xuất nguyên vẹn file `/opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log` về repo local và đối chiếu khớp SHA-256. |

---

## 3. Chi tiết phần lệnh trọng yếu đã chạy & Log thực tế

### 3.1. Lệnh chạy xử lý dữ liệu chuẩn (`SSM 28c554b2-bfe5-46ac-b80a-e88a07c1e503`)

**Lệnh thực thi:**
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

**Log mốc thực thi đầy đủ (trích từ [logs/aminer-dblp-v10-v1.0.0-20261207.log](logs/aminer-dblp-v10-v1.0.0-20261207.log), tổng 634 dòng):**
```text
2026-12-07 03:54:06,459 [INFO] aminer_v10.cli: Discovered 4 input file(s): ['dblp-ref-0.json', 'dblp-ref-1.json', 'dblp-ref-2.json', 'dblp-ref-3.json']
2026-12-07 03:54:06,460 [INFO] aminer_v10: Hashing input file: /opt/cna/shared/data/raw/dblp.v10/dblp-ref/dblp-ref-0.json
2026-12-07 03:54:15,328 [INFO] aminer_v10: Hashing input file: /opt/cna/shared/data/raw/dblp.v10/dblp-ref/dblp-ref-1.json
2026-12-07 03:54:26,958 [INFO] aminer_v10: Hashing input file: /opt/cna/shared/data/raw/dblp.v10/dblp-ref/dblp-ref-2.json
2026-12-07 03:54:38,163 [INFO] aminer_v10: Hashing input file: /opt/cna/shared/data/raw/dblp.v10/dblp-ref/dblp-ref-3.json
2026-12-07 03:54:38,894 [INFO] aminer_v10: Starting Pass 1: indexing papers and detecting duplicates/conflicts...
2026-12-07 03:54:39,103 [INFO] aminer_v10: Pass 1 progress: 10000 physical lines processed (current: dblp-ref-0.json:10000)
2026-12-07 03:54:39,311 [INFO] aminer_v10: Pass 1 progress: 20000 physical lines processed (current: dblp-ref-0.json:20000)
... (307 dòng tiến độ Pass 1 mỗi 10,000 dòng — xem đầy đủ trong file logs/aminer-dblp-v10-v1.0.0-20261207.log) ...
2026-12-07 03:56:07,518 [INFO] aminer_v10: Pass 1 progress: 3060000 physical lines processed (current: dblp-ref-3.json:60000)
2026-12-07 03:56:07,823 [INFO] aminer_v10: Pass 1 progress: 3070000 physical lines processed (current: dblp-ref-3.json:70000)
2026-12-07 03:56:08,743 [INFO] aminer_v10: Pass 1 complete: 3079007 lines, 3079007 accepted unique papers, 0 exact dups, 0 conflicting IDs (0 records).
2026-12-07 03:56:08,743 [INFO] aminer_v10: Starting Pass 2: normalizing papers and classifying references...
2026-12-07 03:56:09,704 [INFO] aminer_v10: Pass 2 progress: 10000 physical lines processed (current: dblp-ref-0.json:10000)
2026-12-07 03:56:10,628 [INFO] aminer_v10: Pass 2 progress: 20000 physical lines processed (current: dblp-ref-0.json:20000)
... (307 dòng tiến độ Pass 2 mỗi 10,000 dòng — xem đầy đủ trong file logs/aminer-dblp-v10-v1.0.0-20261207.log) ...
2026-12-07 04:02:44,374 [INFO] aminer_v10: Pass 2 progress: 3060000 physical lines processed (current: dblp-ref-3.json:60000)
2026-12-07 04:02:45,444 [INFO] aminer_v10: Pass 2 progress: 3070000 physical lines processed (current: dblp-ref-3.json:70000)
2026-12-07 04:03:36,103 [INFO] aminer_v10: Finalizing staged outputs for /opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207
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

### 3.2. Lệnh kiểm tra Contract Gate & Phát hành lên HDFS (`SSM ac9fb739-89f7-4918-8a3a-2cb3b18b2b60`)

**Lệnh thực thi:**
```bash
su -s /bin/bash hadoop -c "source /opt/cna/config/cna-env.sh \
  && hdfs dfs -mkdir -p /cna/processed \
  && hdfs dfs -put -p /opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207 /cna/processed/ \
  && hdfs dfs -chgrp -R cna-dev /cna/processed/aminer-dblp-v10-v1.0.0-20261207 \
  && hdfs dfs -chmod -R a+rX,go-w /cna/processed/aminer-dblp-v10-v1.0.0-20261207"
```

**Log kết quả thực tế:**
```text
=== CONTRACT GATE CHECK ===
GATE_PASS=True
=== PUBLISH TO HDFS ===
HDFS_PUT_START=2026-12-07T04:05:35Z
HDFS_PUT_END=2026-12-07T04:07:22Z
=== HDFS DU ===
6.1 G  6.1 G  /cna/processed/aminer-dblp-v10-v1.0.0-20261207
=== DISK AFTER HDFS PUT ===
/dev/root        77G   32G   45G  42% /
```

### 3.3. Lệnh sửa quyền `/tmp/spark-local` & Xác minh Preflight dưới đúng user `hieu` (`SSM d9718cef`, `20873c58`, `da05515e`)

**Lệnh thực thi:**
```bash
# Chuẩn hóa chủ sở hữu HDFS
su -s /bin/bash hadoop -c "source /opt/cna/config/cna-env.sh \
  && hdfs dfs -chown -R hadoop:cna-dev /cna/processed/aminer-dblp-v10-v1.0.0-20261207 \
  && hdfs dfs -chmod -R a+rX,go-w /cna/processed/aminer-dblp-v10-v1.0.0-20261207"

# Khắc phục quyền thư mục tạm Spark dùng chung
chgrp cna-dev /tmp/spark-local
chmod 1777 /tmp/spark-local

# Kiểm chứng quyền đọc/ghi + preflight_source_manifest (Local + HDFS PySpark) dưới user hieu
su -s /bin/bash hieu -c "source /opt/cna/config/cna-env.sh && cd /opt/cna/releases/app/citation-network-analytics && ..."
```

**Log kết quả thực tế:**
```text
=== 1. HDFS OWNERSHIP & PERMISSIONS ===
-rw-r--r--   1 hadoop cna-dev       2058 2026-12-07 04:03 /cna/processed/aminer-dblp-v10-v1.0.0-20261207/README_HANDOFF.md
-rw-r--r--   1 hadoop cna-dev 2969705292 2026-12-07 04:02 /cna/processed/aminer-dblp-v10-v1.0.0-20261207/citation_edges_internal.jsonl
drwxr-xr-x   - hadoop cna-dev          0 2026-12-07 03:54 /cna/processed/aminer-dblp-v10-v1.0.0-20261207/logs
-rw-r--r--   1 hadoop cna-dev       2948 2026-12-07 04:03 /cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json
-rw-r--r--   1 hadoop cna-dev 3576344462 2026-12-07 04:02 /cna/processed/aminer-dblp-v10-v1.0.0-20261207/papers_clean.jsonl
drwxr-xr-x   - hadoop cna-dev          0 2026-12-07 03:56 /cna/processed/aminer-dblp-v10-v1.0.0-20261207/quarantine
-rw-r--r--   1 hadoop cna-dev          0 2026-12-07 03:56 /cna/processed/aminer-dblp-v10-v1.0.0-20261207/reference_targets_unresolved.jsonl
drwxr-xr-x   - hadoop cna-dev          0 2026-12-07 04:02 /cna/processed/aminer-dblp-v10-v1.0.0-20261207/reports

=== 2. /tmp/spark-local BEFORE -> AFTER ===
drwxrwxr-x 2 bao bao     4096 Dec  7 01:58 /tmp/spark-local
drwxrwxrwt 2 bao cna-dev 4096 Dec  7 01:58 /tmp/spark-local

=== 3. VERIFY AS USER HIEU ===
USER=hieu
uid=1004(hieu) gid=1005(hieu) groups=1005(hieu),1003(cna-dev)
HDFS_MANIFEST_READABLE=True
HDFS_GRAPH_WRITABLE=True
LOCAL_MANIFEST_READABLE=True
SCHEMA_KEYS_MATCH=True
manifest.json SHA-256 (Local): 041576d5bd6e45e2ac4f4c7438fde9538f3e85d6a29aa4638dda7447fdd8327d
manifest.json SHA-256 (HDFS) : 041576d5bd6e45e2ac4f4c7438fde9538f3e85d6a29aa4638dda7447fdd8327d

LOCAL_PREFLIGHT: {"status": "SUCCESS", "reasons": [], "data_contract_version": "1.0.0", "reference_direction_status": "RESOLVED", "reference_direction_convention": "citing_paper_id -> cited_paper_id"}
HDFS_PREFLIGHT : {"status": "SUCCESS", "reasons": [], "data_contract_version": "1.0.0", "reference_direction_status": "RESOLVED", "reference_direction_convention": "citing_paper_id -> cited_paper_id"}

=== 4. FINAL PLATFORM HEALTHCHECK (2026-12-07T04:23:55Z) ===
[OK]   Root filesystem usage is 42% (< 80% threshold)
[OK]   All 9 systemd services active (postgresql, hdfs, yarn, spark-history, airflow)
OVERALL STATUS: HEALTHY
```

---

## 4. Cách tra cứu lại log trực tiếp trên Cloud bất cứ lúc nào

```bash
# Xem log đầy đủ trên EC2 local
less /opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log

# Xem log đi kèm gói bàn giao trên HDFS
source /opt/cna/config/cna-env.sh
hdfs dfs -cat /cna/processed/aminer-dblp-v10-v1.0.0-20261207/logs/processing.log | tail -n 30

# Tra cứu lại output bất kỳ lệnh SSM nào từ AWS CLI
aws ssm get-command-invocation \
  --region ap-southeast-1 \
  --command-id 28c554b2-bfe5-46ac-b80a-e88a07c1e503 \
  --instance-id <EC2_INSTANCE_ID>
```
