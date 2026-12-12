# Hồ sơ Minh chứng Thực thi trên Cloud AWS EC2: Câu lệnh Python (Tiền xử lý) & Apache Spark (Đồ thị hóa) kèm Log và Kết quả Chi tiết

- **Ngày trích xuất & đóng gói minh chứng:** `2026-12-07` (`09:39Z` – `09:41Z` UTC / `16:39` – `16:41` GMT+7)
- **Môi trường Cloud:** AWS EC2 `<EC2_INSTANCE_ID>` (`<EC2_PRIVATE_HOST>.ap-southeast-1.compute.internal`, Public IP `13.229.63.54`, Region `ap-southeast-1`, Ubuntu `24.04`, Kernel `7.0.0-1018-aws`)
- **Commit mã nguồn chạy trên Cloud:** `bac12cc9ec48a8afde5ea86bb4d84674fc2e701d` (`/opt/cna/releases/app/citation-network-analytics`)
- **Kênh clone minh chứng từ Cloud:** AWS SSM Session Manager (`user/duy`, `uid=1001`, group `cna-dev`), nén `tar.gz` trên EC2 và đối chiếu khớp **100% SHA-256 trên toàn bộ 30 tệp** tại [SHA256SUMS.txt](SHA256SUMS.txt).
- **Trạng thái cụm nền tảng tại thời điểm trích xuất:** `OVERALL STATUS: HEALTHY` (đĩa `40G / 77G` = `53%`, 9/9 dịch vụ PostgreSQL, HDFS, YARN, Spark History Server, Airflow đang `active` — xem [cna-healthcheck.txt](00_cloud_environment/cna-healthcheck.txt)).

---

## Tổng quan kiến trúc hai giai đoạn đã chạy hoàn tất trên Cloud

| Hạng mục | Giai đoạn 1 — Tiền xử lý, phân tích & làm sạch dữ liệu (Python) | Giai đoạn 2 — Đồ thị hóa dữ liệu đã xử lý (Python + Spark on YARN) |
|---|---|---|
| **Mục tiêu** | Đọc 4 file thô AMiner DBLP V10 (`4.08 GiB`), phân tích chất lượng trường, xác minh chiều trích dẫn, lọc trùng/cách ly lỗi, xuất nút & cạnh chuẩn hóa theo Data Contract `v1.0.0`. | Tiền kiểm manifest + SHA-256 trên `6.1 GiB` HDFS, dựng & kiểm định cấu trúc đồ thị đơn có hướng `G = (V, E)` phân tán bằng Apache Spark trên YARN, phân mảnh đầu ra `~128 MiB/part` và phát hành bất biến lên HDFS. |
| **Công cụ / Engine** | Python `3.11.18` (2-Pass Streaming + SQLite disk-backed index) | Python `3.11.18` + Apache Spark `3.5.10` (`PySpark`, Scala `2.12.18`, Java `17.0.21.1`) trên Hadoop/YARN `3.5.0` / `3.3.4` |
| **Mã định danh chạy** | Handoff ID: `aminer-dblp-v10-v1.0.0-20261207` | Run ID: `20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd` |
| **YARN / Spark App ID** | *(Chạy Python cục bộ trên EC2, sau đó đẩy lên HDFS)* | `application_1796603992104_0007` (`DirectedCitationGraphValidation`, user `hieu`) |
| **Thời gian chạy (UTC)** | `03:54:06Z` → `04:03:36Z` (**9 phút 30 giây**); HDFS put: `04:05:35Z` → `04:07:22Z` (**1 phút 47 giây**) | `06:40:38Z` → `06:55:44Z` (**15 phút 05.6 giây** = `905.597s`) |
| **Kết quả đầu ra** | `3,079,007` nút (`papers_clean.jsonl`), `25,166,994` cạnh (`citation_edges_internal.jsonl`), `0` lỗi cách ly, `0` tham chiếu chưa phân giải, `invariants_check.all_passed = true` | `3,079,007` đỉnh (`27` file JSONL part = `3,517,095,652 bytes`), `25,166,994` cạnh hợp lệ (`23` file JSONL part = `2,894,204,310 bytes`), mật độ đồ thị `2.6546675e-06`, `43/43` Spark Jobs `SUCCEEDED`, `0` vi phạm toàn vẹn |
| **Trạng thái cuối** | `SUCCESS` (Exit code `0`) | `SUCCESS` / YARN `FINISHED` (`SUCCEEDED`, Exit code `0`) |

---

## Phần 1. Môi trường Cloud & Cấu hình Runtime (đã clone nguyên bản)

Toàn bộ lệnh Python và Spark trên Cloud đều sử dụng bộ biến môi trường `/opt/cna/config/cna-env.sh` và cấu hình Spark mặc định `/opt/cna/releases/spark/conf/spark-defaults.conf` đã được clone nguyên văn về kho minh chứng:

### 1.1. Biến môi trường Cloud ([00_cloud_environment/cna-env.sh](00_cloud_environment/cna-env.sh))

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_HOME=/home/hadoop/hadoop-3.5.0
export HADOOP_CONF_DIR=/home/hadoop/hadoop-3.5.0/etc/hadoop
export YARN_CONF_DIR=/home/hadoop/hadoop-3.5.0/etc/hadoop
export SPARK_HOME=/opt/cna/releases/spark
export CNA_PROJECT_VENV=/opt/cna/environments/project-py311
export PYSPARK_PYTHON=/opt/cna/environments/project-py311/bin/python
export PYSPARK_DRIVER_PYTHON=/opt/cna/environments/project-py311/bin/python
export PATH="/opt/cna/scripts:${CNA_PROJECT_VENV}/bin:${SPARK_HOME}/bin:${HADOOP_HOME}/bin:${PATH}"
```

### 1.2. Cấu hình Apache Spark trên YARN ([00_cloud_environment/spark-defaults.conf](00_cloud_environment/spark-defaults.conf))

```properties
spark.master                     yarn
spark.submit.deployMode          client
spark.driver.memory              1024m
spark.driver.memoryOverhead      256m
spark.yarn.am.memory             384m
spark.yarn.am.memoryOverhead     256m
spark.executor.instances         1
spark.executor.cores             2
spark.executor.memory            2048m
spark.executor.memoryOverhead    512m
spark.sql.shuffle.partitions     64
spark.default.parallelism        4
spark.memory.fraction            0.6
spark.serializer                 org.apache.spark.serializer.KryoSerializer
spark.dynamicAllocation.enabled  false
spark.eventLog.enabled           true
spark.eventLog.dir               hdfs://localhost:9000/spark-logs
spark.history.fs.logDirectory    hdfs://localhost:9000/spark-logs
spark.history.ui.port            18080
spark.ui.bindAddress             127.0.0.1
spark.driver.bindAddress         127.0.0.1
spark.driver.host                127.0.0.1
spark.yarn.historyServer.address http://127.0.0.1:18080
```

### 1.3. Thông tin phiên bản phần mềm xác minh trực tiếp trên Cloud ([00_cloud_environment/cloud_runtime_info.txt](00_cloud_environment/cloud_runtime_info.txt))

- **Python:** `/opt/cna/environments/project-py311/bin/python` (`Python 3.11.18`)
- **Java:** `/usr/bin/java` (`OpenJDK 17.0.21.1`)
- **Apache Spark:** `/opt/cna/releases/spark/bin/spark-submit` (`Spark 3.5.10`, Scala `2.12.18`)
- **Apache Hadoop / HDFS / YARN:** `Hadoop 3.5.0` (Spark client runtime báo `hadoop_version: 3.3.4`)

---

## Phần 2. Minh chứng Giai đoạn 1 — Tiền xử lý (Phân tích & Làm sạch Dữ liệu) bằng Python

Dưới đây liệt kê **từng câu lệnh chi tiết tách rời (không gom)** đã thực thi trên EC2 `<EC2_INSTANCE_ID>` cho toàn bộ bộ dữ liệu AMiner DBLP-Citation-network V10 (`4` tệp gốc = `4,381,343,395 bytes` / `3,079,007` dòng), theo sau bởi nhật ký thực thi và kết quả chi tiết đã clone trực tiếp từ Cloud.

### 2.1. Danh sách chi tiết từng câu lệnh Python & hệ thống (tách riêng từng bước)

#### Bước A1 — Nạp biến môi trường chuẩn của cụm Cloud
```bash
source /opt/cna/config/cna-env.sh
```
*Tác dụng:* Đưa `python` (`3.11.18`), `hdfs`, `yarn`, `spark-submit` và các biến `HADOOP_CONF_DIR`, `SPARK_HOME`, `PYSPARK_PYTHON` vào phiên làm việc hiện tại.

#### Bước A2 — Khai báo từng đường dẫn đầu vào, đầu ra bất biến và tệp log
```bash
APP_DIR=/opt/cna/releases/app/citation-network-analytics
RAW_DIR=/opt/cna/shared/data/raw/dblp.v10/dblp-ref
HANDOFF_ID=aminer-dblp-v10-v1.0.0-20261207
LOCAL_HANDOFF=/opt/cna/shared/data/processed/${HANDOFF_ID}
LOG_DIR=/opt/cna/shared/reports/ingestion
LOG_FILE=${LOG_DIR}/${HANDOFF_ID}.log
```
*Bằng chứng thư mục raw trên Cloud ([00_cloud_environment/storage_and_hdfs_inventory.txt](00_cloud_environment/storage_and_hdfs_inventory.txt)):*
- `dblp-ref-0.json` (`1,293,823,315 bytes`, `1,000,000` dòng)
- `dblp-ref-1.json` (`1,524,492,609 bytes`, `1,000,000` dòng)
- `dblp-ref-2.json` (`1,467,129,164 bytes`, `1,000,000` dòng)
- `dblp-ref-3.json` (`95,898,307 bytes`, `79,007` dòng)

#### Bước A3 — Tạo thư mục lưu trữ đầu ra & chuẩn hóa quyền nhóm chia sẻ `cna-dev`
```bash
mkdir -p /opt/cna/shared/data/processed "${LOG_DIR}"
```
```bash
chgrp cna-dev /opt/cna/shared/reports "${LOG_DIR}"
```
```bash
chmod 2775 /opt/cna/shared/reports "${LOG_DIR}"
```

#### Bước A4 — Di chuyển vào thư mục mã nguồn phát hành trên Cloud
```bash
cd /opt/cna/releases/app/citation-network-analytics
```

#### Bước A5 — Câu lệnh Python chính thực hiện phân tích, làm sạch, đối soát và xuất gói dữ liệu chuẩn hóa (`SSM 28c554b2-bfe5-46ac-b80a-e88a07c1e503`)
```bash
python scripts/prepare_graph_data.py \
  --input-dir /opt/cna/shared/data/raw/dblp.v10/dblp-ref \
  --output-dir /opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207 \
  --contract-direction paper_to_ref \
  --data-contract-version 1.0.0 \
  --progress-interval 10000 \
  > /opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log 2>&1
```
*Giải thích chi tiết từng cờ tham số của lệnh Python:*
- `--input-dir`: thư mục chứa 4 file JSONL nguồn `dblp-ref-0.json` … `dblp-ref-3.json`.
- `--output-dir`: đường dẫn bàn giao bất biến (không bật `--overwrite` để chống ghi đè).
- `--contract-direction paper_to_ref`: khóa quy ước chiều trích dẫn đã phê duyệt `citing_paper_id -> cited_paper_id` (`reference_direction_status = RESOLVED`).
- `--data-contract-version 1.0.0`: gắn phiên bản Data Contract v1.0.0 vào `manifest.json`.
- `--progress-interval 10000`: ghi nhật ký tiến độ sau mỗi `10,000` dòng vật lý ở cả Pass 1 và Pass 2.
- `> ...log 2>&1`: lưu nguyên vẹn cả `stdout` và `stderr` vào file log phục vụ kiểm toán.

#### Bước A6 — Cấp quyền đọc an toàn (chỉ đọc cho nhóm `cna-dev`, chống ghi đè)
```bash
chgrp -R cna-dev /opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207 /opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log
```
```bash
chmod -R u=rwX,g=rX,o=rX /opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207
```
```bash
chmod 0644 /opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log
```

#### Bước A7 — Câu lệnh Python kiểm tra Contract Gate (Fail-Fast trước khi đưa lên HDFS — `SSM ac9fb739-89f7-4918-8a3a-2cb3b18b2b60`)
```bash
python - \
  /opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json \
  /opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207/reports/data_quality/quality_summary.json <<'PY'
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
```

#### Bước A8 — Các câu lệnh HDFS đẩy gói dữ liệu sạch `6.1 GiB` lên hệ thống tệp phân tán HDFS (tách riêng từng lệnh)
```bash
hdfs dfs -mkdir -p /cna/processed
```
```bash
hdfs dfs -test -e /cna/processed/aminer-dblp-v10-v1.0.0-20261207
```
```bash
hdfs dfs -put -p /opt/cna/shared/data/processed/aminer-dblp-v10-v1.0.0-20261207 /cna/processed/
```
```bash
hdfs dfs -chown -R hadoop:cna-dev /cna/processed/aminer-dblp-v10-v1.0.0-20261207
```
```bash
hdfs dfs -chmod -R a+rX,go-w /cna/processed/aminer-dblp-v10-v1.0.0-20261207
```

---

### 2.2. Nhật ký thực thi chi tiết Giai đoạn 1 (đã clone nguyên bản từ Cloud)

Hai tệp log nguyên bản được clone trực tiếp từ EC2 & HDFS và khớp tuyệt đối SHA-256:
- Full CLI log (`634` dòng, `79,796 bytes`, SHA-256 `964af5a9c7f53dd4...`): [01_preprocessing_python/aminer-dblp-v10-v1.0.0-20261207.log](01_preprocessing_python/aminer-dblp-v10-v1.0.0-20261207.log)
- Canonical HDFS log (`622` dòng, `78,699 bytes`, SHA-256 `9db0e355b7d6aa95...`): [01_preprocessing_python/processing.log](01_preprocessing_python/processing.log)

Trích các mốc thực thi chính từ tệp log đã clone:
```text
2026-12-07 03:54:06,459 [INFO] aminer_v10.cli: Discovered 4 input file(s): ['dblp-ref-0.json', 'dblp-ref-1.json', 'dblp-ref-2.json', 'dblp-ref-3.json']
2026-12-07 03:54:06,460 [INFO] aminer_v10: Hashing input file: /opt/cna/shared/data/raw/dblp.v10/dblp-ref/dblp-ref-0.json
2026-12-07 03:54:15,328 [INFO] aminer_v10: Hashing input file: /opt/cna/shared/data/raw/dblp.v10/dblp-ref/dblp-ref-1.json
2026-12-07 03:54:26,958 [INFO] aminer_v10: Hashing input file: /opt/cna/shared/data/raw/dblp.v10/dblp-ref/dblp-ref-2.json
2026-12-07 03:54:38,163 [INFO] aminer_v10: Hashing input file: /opt/cna/shared/data/raw/dblp.v10/dblp-ref/dblp-ref-3.json
2026-12-07 03:54:38,894 [INFO] aminer_v10: Starting Pass 1: indexing papers and detecting duplicates/conflicts...
2026-12-07 03:54:39,103 [INFO] aminer_v10: Pass 1 progress: 10000 physical lines processed (current: dblp-ref-0.json:10000)
... (307 dòng tiến độ Pass 1 mỗi 10,000 dòng — xem đầy đủ trong 01_preprocessing_python/aminer-dblp-v10-v1.0.0-20261207.log) ...
2026-12-07 03:56:07,823 [INFO] aminer_v10: Pass 1 progress: 3070000 physical lines processed (current: dblp-ref-3.json:70000)
2026-12-07 03:56:08,743 [INFO] aminer_v10: Pass 1 complete: 3079007 lines, 3079007 accepted unique papers, 0 exact dups, 0 conflicting IDs (0 records).
2026-12-07 03:56:08,743 [INFO] aminer_v10: Starting Pass 2: normalizing papers and classifying references...
2026-12-07 03:56:09,704 [INFO] aminer_v10: Pass 2 progress: 10000 physical lines processed (current: dblp-ref-0.json:10000)
... (307 dòng tiến độ Pass 2 mỗi 10,000 dòng — xem đầy đủ trong 01_preprocessing_python/aminer-dblp-v10-v1.0.0-20261207.log) ...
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

---

### 2.3. Kết quả phân tích & làm sạch dữ liệu chi tiết (từ các tệp JSON đã clone từ HDFS)

#### A. Bảng đối soát tệp đầu ra & SHA-256 ([01_preprocessing_python/manifest.json](01_preprocessing_python/manifest.json))

| Tệp đầu ra (trên Local EC2 & HDFS `/cna/processed/aminer-dblp-v10-v1.0.0-20261207/`) | Số bản ghi | Dung lượng (bytes) | SHA-256 |
|---|---:|---:|---|
| `papers_clean.jsonl` | `3,079,007` | `3,576,344,462` | `43dfa9d414c77aa7069e0a46af272cada8b76eb0b9144d25ca331e1bfb8b2e1b` |
| `citation_edges_internal.jsonl` | `25,166,994` | `2,969,705,292` | `1f3d7fe90ae5e33d802b07bf7a5071b47e7c4619015fc9e001432ee944a01d4b` |
| `reference_targets_unresolved.jsonl` | `0` | `0` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `quarantine/records.jsonl` | `0` | `0` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `quarantine/reference_entries.jsonl` | `0` | `0` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `reports/data_quality/quality_summary.json` | `1` | `2,241` | `222bb6afe93a8b844d9a27037ac04c3f344f84b4cf82fc6ff1c1b92b25ab43c7` |
| `reports/reference_direction_evidence.json` | `1` | `1,881` | `80aff1a9f554c43d121bfa396c458073d9e1d536c3d397b85f0ef33ba9aa7851` |
| `manifest.json` | `1` | `2,948` | `041576d5bd6e45e2ac4f4c7438fde9538f3e85d6a29aa4638dda7447fdd8327d` |

#### B. Kết quả phân tích chất lượng trường dữ liệu ([01_preprocessing_python/quality_summary.json](01_preprocessing_python/quality_summary.json))

| Trường dữ liệu | Hợp lệ (`valid`) | Thiếu (`missing`) | Rỗng (`empty`) | Lỗi kiểu / Ngoài phạm vi | Ghi chú thống kê |
|---|---:|---:|---:|---:|---|
| `title` | `3,079,007` | `0` | `0` | `0` | 100% bài báo có tiêu đề hợp lệ |
| `authors` | `3,079,003` | `4` | `0` | `0` | 4 bài báo gắn cờ `MISSING_AUTHORS` |
| `venue` | `2,572,308` | `0` | `506,699` | `0` | 506,699 bài báo gắn cờ `EMPTY_VENUE` |
| `year` | `3,079,007` | `0` | — | `0` | Phạm vi năm `1936` – `2018` |
| `n_citation` | `3,079,007` | `0` | — | `0` | `min = 0`, `max = 73,362`, `zero_count = 718,250` |
| `abstract` | `2,548,532` | `530,475` | `0` | `0` | 530,475 bài báo gắn cờ `MISSING_ABSTRACT` |
| `references` | `2,504,123` | `362,865` | `212,019` | `0` | Tổng `25,166,994` cặp tham chiếu nội bộ; `0` cạnh tự trỏ; `0` cạnh trùng lặp |

- **Kiểm tra 4 bất biến toàn vẹn (`invariants_check`):** `line_reconciliation_ok = true`, `valid_json_reconciliation_ok = true`, `reference_reconciliation_ok = true`, `emitted_papers_match_index_ok = true` → **`all_passed = true`**.

#### C. Bằng chứng thống kê chiều trích dẫn ([01_preprocessing_python/reference_direction_evidence.json](01_preprocessing_python/reference_direction_evidence.json))

- Trong toàn bộ `25,166,994` cặp nội bộ (100% có đủ năm xuất bản ở cả hai đầu):
  - `paper_year > ref_year`: `24,138,044` cặp
  - `paper_year == ref_year`: `852,869` cặp
  - `paper_year < ref_year`: `176,081` cặp
- Tỷ lệ ủng hộ chiều `citing_paper_id -> cited_paper_id` (`paper_year >= ref_year`): **`99.3003%`** (so với chỉ `4.0885%` cho chiều ngược lại).

#### D. Mẫu bản ghi sạch trích trực tiếp từ HDFS
- Nút ([01_preprocessing_python/sample_papers_clean_head5.jsonl](01_preprocessing_python/sample_papers_clean_head5.jsonl), dòng 1 & dòng 4):
  ```json
  {"paper_id": "00127ee2-cb05-48ce-bc49-9de556b93346", "title": "Preliminary Design of a Network Protocol Learning Tool Based on the Comprehension of High School Students: Design by an Empirical Study Using a Simple Mind Map", "authors": ["Makoto Satoh", "Ryo Muramatsu", "Mizue Kayama", "Kazunori Itoh", "Masami Hashimoto", "Makoto Otani", "Michio Shimizu", "Masahiko Sugimoto"], "venue": "international conference on human-computer interaction", "year": 2013, "n_citation_source": 0, "abstract": "The purpose of this study is to develop a learning tool for high school students studying the scientific aspects of information and communication net- works. More specifically, we focus on the basic principles of network proto- cols as the aim to develop our learning tool. Our tool gives students hands-on experience to help understand the basic principles of network protocols.", "metadata_quality_flags": [], "extra_fields_json": null}
  {"paper_id": "00338203-9eb3-40c5-9f31-cbac73a519ec", "title": "Development of Remote Monitoring and Control Device for 50KW PV System Based on the Wireless Network", "authors": ["Jea-Bum Park", "Byungmok Kim", "Jian Shen", "Sun-Young Kim", "Dae-Seok Rho"], "venue": "", "year": 2011, "n_citation_source": 0, "abstract": null, "metadata_quality_flags": ["EMPTY_VENUE", "MISSING_ABSTRACT"], "extra_fields_json": null}
  ```
- Cạnh ([01_preprocessing_python/sample_citation_edges_internal_head10.jsonl](01_preprocessing_python/sample_citation_edges_internal_head10.jsonl), dòng 1–3):
  ```json
  {"citing_paper_id": "00127ee2-cb05-48ce-bc49-9de556b93346", "cited_paper_id": "51c7e02e-f5ed-431a-8cf5-f761f266d4be"}
  {"citing_paper_id": "00127ee2-cb05-48ce-bc49-9de556b93346", "cited_paper_id": "69b625b9-ebc5-4b60-b385-8a07945f5de9"}
  {"citing_paper_id": "001c58d3-26ad-46b3-ab3a-c1e557d16821", "cited_paper_id": "10482dd3-4642-4193-842f-85f3b70fcf65"}
  ```

---

## Phần 3. Minh chứng Giai đoạn 2 — Đồ thị hóa Dữ liệu đã được Xử lý bằng Python + Apache Spark trên YARN

Giai đoạn 2 được thực thi trực tiếp trên AWS EC2 bởi tài khoản thành viên **`hieu`** (`uid=1004`, group `cna-dev`) từ `2026-12-07T06:40:38Z` đến `2026-12-07T06:55:45Z` UTC (`13:40:38` – `13:55:45` GMT+7), đọc toàn bộ gói dữ liệu chuẩn hóa `6.1 GiB` từ HDFS, khởi chạy ứng dụng Spark on YARN `application_1796603992104_0007` (`DirectedCitationGraphValidation`), chạy 16 truy vấn Spark SQL (`43` Jobs, `81` Stages, `681` Executor Tasks), kiểm định 11 bất biến toàn vẹn đồ thị có hướng, phân mảnh đầu ra thành `27` file nút + `23` file cạnh (`~128 MiB/part`) và phát hành nguyên tử (atomic publish) lên HDFS.

### 3.1. Danh sách chi tiết từng câu lệnh Python & Spark (tách riêng từng bước, không gom)

#### Bước B1 — Kiểm tra sức khỏe cụm & hàng đợi YARN trước khi gửi job Spark
```bash
/opt/cna/scripts/cna-healthcheck
```
```bash
yarn application -list -appStates ACCEPTED,RUNNING
```

#### Bước B2 — Nạp môi trường cụm Cloud & di chuyển vào mã nguồn phát hành (tự động nạp khi login SSM qua `/etc/profile.d/cna-dev.sh`)
```bash
source /opt/cna/config/cna-env.sh
```
```bash
cd /opt/cna/releases/app/citation-network-analytics
```

#### Bước B3 — Câu lệnh PySpark tiền kiểm (Preflight Verification dưới đúng tài khoản `hieu`, đối chiếu SHA-256 trên HDFS — `SSM da05515e-f24b-4a49-8bd7-b70d630dc7dc`)
```bash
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
```

#### Bước B4 — Khai báo từng tham số cho phiên chạy đồ thị hóa chính trên toàn bộ dữ liệu
```bash
HANDOFF_MANIFEST="hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json"
```
```bash
GRAPH_ROOT="hdfs://localhost:9000/cna/graph/v1"
```
```bash
LOG_FILE="/opt/cna/shared/reports/graph/graph-full-20261207T064038Z.log"
```

#### Bước B5 — Câu lệnh Python khởi chạy pipeline Apache Spark đồ thị hóa dữ liệu trên YARN (chạy bởi user `hieu`)
```bash
python -m scripts.graph.pipeline \
  --source-manifest hdfs://localhost:9000/cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json \
  --output-root hdfs://localhost:9000/cna/graph/v1 \
  --data-contract-version 1.0.0 \
  --target-part-mib 128 \
  2>&1 | tee /opt/cna/shared/reports/graph/graph-full-20261207T064038Z.log
```
*Giải thích chi tiết từng cờ tham số:*
- `python -m scripts.graph.pipeline`: gọi module dựng & kiểm định đồ thị trích dẫn có hướng bằng PySpark (`SparkSession.builder.appName("DirectedCitationGraphValidation").getOrCreate()`), tự động nạp toàn bộ cấu hình `spark.master=yarn`, `spark.submit.deployMode=client`, `spark.executor.memory=2048m`, `spark.executor.cores=2`, `spark.eventLog.enabled=true` từ `/opt/cna/releases/spark/conf/spark-defaults.conf`.
- `--source-manifest`: trỏ vào `manifest.json` của gói dữ liệu đã làm sạch trên HDFS.
- `--output-root`: thư mục gốc đồ thị trên HDFS (`/cna/graph/v1`, gồm `_staging/`, `runs/`, `failed/`).
- `--data-contract-version 1.0.0`: khóa bắt buộc khớp phiên bản hợp đồng dữ liệu đầu vào `1.0.0`.
- `--target-part-mib 128`: tự động tính số phân mảnh đầu ra xấp xỉ `128 MiB/part` (`27` parts cho nút, `23` parts cho cạnh).

#### Bước B6 — Câu lệnh JVM / `SparkSubmit` nội bộ được Spark History Server ghi nhận thực tế cho `application_1796603992104_0007`
Trích nguyên văn trường `systemProperties` (`sun.java.command`, `user.name`, `user.dir`) từ [02_graph_construction_spark/spark_history_environment_application_1796603992104_0007.json](02_graph_construction_spark/spark_history_environment_application_1796603992104_0007.json):
```text
sun.java.command = org.apache.spark.deploy.SparkSubmit --conf spark.app.name=DirectedCitationGraphValidation pyspark-shell
user.name        = hieu
user.dir         = /opt/cna/releases/app/citation-network-analytics
spark.master     = yarn
spark.submit.deployMode = client
spark.yarn.isPython     = true
spark.app.id            = application_1796603992104_0007
spark.app.name          = DirectedCitationGraphValidation
spark.driver.memory     = 1024m (overhead 256m)
spark.executor.instances = 1
spark.executor.cores    = 2
spark.executor.memory   = 2048m (overhead 512m)
spark.sql.shuffle.partitions = 64
spark.serializer        = org.apache.spark.serializer.KryoSerializer
spark.eventLog.dir      = hdfs://localhost:9000/spark-logs
```

#### Bước B7 — Các lệnh kiểm tra hậu kiểm trên Cloud YARN, HDFS & Spark History Server (đã chạy để clone minh chứng)
```bash
yarn application -list -appStates ALL
```
```bash
yarn application -status application_1796603992104_0007
```
```bash
hdfs dfs -ls -R /cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd
```
```bash
hdfs dfs -du -h /cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd
```
```bash
curl -sS http://127.0.0.1:18080/api/v1/applications/application_1796603992104_0007
```
```bash
curl -sS http://127.0.0.1:18080/api/v1/applications/application_1796603992104_0007/jobs
```
```bash
curl -sS http://127.0.0.1:18080/api/v1/applications/application_1796603992104_0007/stages
```
```bash
curl -sS http://127.0.0.1:18080/api/v1/applications/application_1796603992104_0007/environment
```
```bash
curl -sS http://127.0.0.1:18080/api/v1/applications/application_1796603992104_0007/allexecutors
```
```bash
curl -sS "http://127.0.0.1:18080/api/v1/applications/application_1796603992104_0007/sql?length=200"
```

---

### 3.2. Nhật ký thực thi chi tiết Giai đoạn 2 (đã clone nguyên bản từ Cloud)

#### A. Log CLI + Tiến độ từng Spark Stage trên EC2 ([02_graph_construction_spark/graph-full-20261207T064038Z.log](02_graph_construction_spark/graph-full-20261207T064038Z.log), `37,310 bytes`, SHA-256 `bada3759f60195d8...`)

```text
Setting default log level to "WARN".
To adjust logging level use sc.setLogLevel(newLevel). For SparkR, use setLogLevel(newLevel).
26/12/07 06:40:41 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
26/12/07 06:40:43 WARN Client: Neither spark.yarn.jars nor spark.yarn.archive is set, falling back to uploading libraries under SPARK_HOME.
Checking manifest, JSONL schemas and input SHA-256...
Checking graph structure with Spark...
[Stage 0:======================================================>  (26 + 1) / 27]
[Stage 1:==============================================>          (22 + 2) / 27]
[Stage 4:====================================================>    (21 + 2) / 23]
[Stage 5:===============================================>         (19 + 2) / 23]
... (tiến độ đầy đủ các Stage 8, 11, 14, 16, 20, 22, 26, 29, 32, 35, 37, 41, 44, 45, 48, 53, 54, 57, 62, 63, 64, 67, 72) ...
Writing validated nodes and edges...
[Stage 79:=====================================================>  (26 + 1) / 27]
[Stage 80:=====================================================>  (22 + 1) / 23]
{
  "run_id": "20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd",
  "validation_status": "SUCCESS",
  "published_path": "hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd"
}
Pipeline exit code: 0
Log: /opt/cna/shared/reports/graph/graph-full-20261207T064038Z.log
```

#### B. Báo cáo YARN Application Status từ ResourceManager ([00_cloud_environment/yarn_app_status_application_1796603992104_0007.txt](00_cloud_environment/yarn_app_status_application_1796603992104_0007.txt))

```text
Application Report :
	Application-Id : application_1796603992104_0007
	Application-Name : DirectedCitationGraphValidation
	Application-Type : SPARK
	User : hieu
	Queue : root.default
	Start-Time : 1796625649146
	Finish-Time : 1796626545884
	Progress : 100%
	State : FINISHED
	Final-State : SUCCEEDED
	Tracking-URL : http://127.0.0.1:18080/history/application_1796603992104_0007/1
	AM Host : <EC2_PRIVATE_IP>
	Aggregate Resource Allocation : 2976208 MB-seconds, 2683 vcore-seconds
	Aggregate Resource Preempted : 0 MB-seconds, 0 vcore-seconds
	Log Aggregation Status : SUCCEEDED
```

#### C. Phân rã chi tiết toàn bộ 16 truy vấn Spark SQL / 43 Spark Jobs / 81 Stages (trích từ [spark_history_sql](02_graph_construction_spark/spark_history_sql_application_1796603992104_0007.json), [spark_history_jobs](02_graph_construction_spark/spark_history_jobs_application_1796603992104_0007.json), [spark_history_stages](02_graph_construction_spark/spark_history_stages_application_1796603992104_0007.json))

| SQL ID | Thời điểm gửi (GMT) | Thời lượng | Spark Job IDs | Số Task hoàn tất | Input đọc (bytes) | Output ghi HDFS (bytes) | Shuffle Write (bytes) | Phép toán Spark DataFrame trong `scripts/graph/pipeline.py` & `validation.py` |
|---:|---|---:|---|---:|---:|---:|---:|---|
| `0` | `06:47:31.672` | `28.73s` | `0, 1, 2` | `55` | `3,679,293,101` | `0` | `1,593` | Đọc `papers_clean.jsonl` (`FAILFAST` + `NODE_SCHEMA`), `persist(DISK_ONLY)`, đếm `observed_node_records = 3,079,007` |
| `1` | `06:48:00.487` | `45.60s` | `3, 4, 5` | `47` | `3,937,300,582` | `0` | `1,357` | Đọc `citation_edges_internal.jsonl` (`FAILFAST` + `EDGE_SCHEMA`), `persist(DISK_ONLY)`, đếm `observed_edge_records = 25,166,994` |
| `2` | `06:48:46.195` | `1.02s` | `6, 7` | `28` | `101,244,703` | `0` | `1,512` | Kiểm tra `null_node_id_count` (`paper_id IS NULL` → `0`) |
| `3` | `06:48:47.322` | `2.68s` | `8, 9` | `28` | `101,244,703` | `0` | `1,512` | Kiểm tra `empty_node_id_count` (`regexp_replace` chuỗi trắng → `0`) |
| `4` | `06:48:50.083` | `7.05s` | `10, 11, 12` | `33` | `101,244,703` | `0` | `111,019,374` | Tính tập đỉnh duy nhất `valid_node_ids.distinct().count()` (`3,079,007`) |
| `5` | `06:48:57.359` | `5.73s` | `13, 14, 15` | `33` | `101,244,703` | `0` | `111,347,047` | Kiểm tra trùng đỉnh `_excess_duplicate_count(node_ids, ["paper_id"])` (`0`) |
| `6` | `06:49:03.137` | `1.48s` | `16, 17` | `24` | `966,153,498` | `0` | `1,357` | Đếm `candidate_edge_count` (`25,166,994`) |
| `7` | `06:49:04.637` | `1.24s` | `18, 19` | `24` | `966,153,498` | `0` | `1,288` | Kiểm tra `null_edge_endpoint_count` (`0`) |
| `8` | `06:49:05.961` | `25.37s` | `20, 21` | `24` | `966,153,498` | `0` | `1,288` | Kiểm tra `empty_edge_endpoint_count` (`0`) |
| `9` | `06:49:31.433` | `59.03s` | `22, 23, 24` | `56` | `966,153,498` | `0` | `1,713,084,215` | Kiểm tra trùng cạnh `_excess_duplicate_count(edges, ["citing_paper_id", "cited_paper_id"])` (`0`) |
| `10` | `06:50:30.510` | `25.26s` | `25, 26` | `24` | `966,153,498` | `0` | `1,288` | Kiểm tra cạnh tự trỏ `self_loop_count` (`citing == cited` → `0`) |
| `11` | `06:50:55.919` | `46.68s` | `27–30` | `56` | `1,067,398,201` | `0` | `223,559,997` | Kiểm tra đỉnh nguồn treo `dangling_source_count` (`left_anti` join → `0`) |
| `12` | `06:51:42.636` | `56.34s` | `31–34` | `67` | `1,067,398,201` | `0` | `952,433,606` | Kiểm tra đỉnh đích treo `dangling_target_count` (`left_anti` join → `0`) |
| `13` | `06:52:39.113` | `106.87s` | `35–40` | `132` | `1,168,642,904` | `0` | `2,985,052,874` | Đối soát cạnh hợp lệ `valid_edge_count` (2 lần `left_semi` join + `distinct()` → `25,166,994`) |
| `14` | `06:54:26.583` | `53.38s` | `41` | `27` | `3,578,048,398` | **`3,517,095,652`** | `0` | Ghi tập đỉnh đã xác thực ra `27` file JSONL `nodes/part-00000..00026-...json` |
| `15` | `06:55:20.038` | `24.33s` | `42` | `23` | `966,153,498` | **`2,894,204,310`** | `0` | Ghi tập cạnh đã xác thực ra `23` file JSONL `edges/internal/part-00000..00022-...json` |

- **Tổng hợp Executor YARN ([02_graph_construction_spark/spark_history_executors_application_1796603992104_0007.json](02_graph_construction_spark/spark_history_executors_application_1796603992104_0007.json)):**
  - Executor `1` (`<EC2_PRIVATE_HOST>.ap-southeast-1.compute.internal:33581`, `2` vCores): hoàn tất **`681 / 681` tasks (`0` failed)**, tổng Input `20,699,981,187 bytes` (`~19.28 GiB`), tổng Shuffle Read/Write `6,096,508,308 bytes` (`~5.68 GiB`), tổng Output `6,411,299,962 bytes` (`28,246,001` bản ghi = `3,079,007` đỉnh + `25,166,994` cạnh), tổng GC time chỉ `9.71s` / `967.5s` executor task time (`~1.0%`).
  - Tổng cộng `43/43` Spark Jobs `SUCCEEDED`; `81` Stages (`43 COMPLETE`, `38 SKIPPED` do tái sử dụng shuffle của AQE, `0 FAILED`).

---

### 3.3. Kết quả đồ thị hóa chi tiết (từ 5 báo cáo JSON đã clone từ HDFS)

- **Manifest đồ thị chuẩn hóa:** [02_graph_construction_spark/graph_manifest.json](02_graph_construction_spark/graph_manifest.json)
- **Thống kê cấu trúc đồ thị:** [02_graph_construction_spark/graph_stats.json](02_graph_construction_spark/graph_stats.json)
- **Báo cáo kiểm định toàn vẹn đồ thị:** [02_graph_construction_spark/graph_validation.json](02_graph_construction_spark/graph_validation.json)
- **Báo cáo tiền kiểm đầu vào & SHA-256:** [02_graph_construction_spark/input_validation.json](02_graph_construction_spark/input_validation.json)
- **Báo cáo Spark Materialization:** [02_graph_construction_spark/spark_materialization_summary.json](02_graph_construction_spark/spark_materialization_summary.json)

| Chỉ số cấu trúc & kiểm định đồ thị | Giá trị xác minh trên Cloud HDFS |
|---|---|
| `graph_contract_version` / `data_contract_version` | `1.0.0` / `1.0.0` |
| `validation_status` / `integrity_status` | `SUCCESS` / `PASS` (`warnings: []`, `blockers: []`) |
| `reference_direction_convention` | `citing_paper_id -> cited_paper_id` (`RESOLVED`) |
| Số đỉnh (`node_count` = $\|V\|$) | **`3,079,007`** |
| Số cạnh ứng viên / hợp lệ / phát hành (`\|E\|`) | **`25,166,994`** |
| Số tham chiếu chưa phân giải (`unresolved_reference_count`) | `0` |
| Mật độ đồ thị có hướng đơn (`density = \|E\| / (\|V\| * (\|V\| - 1))`) | **`2.654667507029853e-06`** |
| 11 phép kiểm định lỗi cấu trúc (`duplicate_node`, `null/empty_node_id`, `null/empty_edge_endpoint`, `duplicate_edge`, `self_loop`, `dangling_source`, `dangling_target`, `unresolved_*`) | **Tất cả 11/11 = `0`** |
| Phân mảnh đầu ra nút (`nodes/`) | `27` file JSONL (`part-00000`…`part-00026` + `_SUCCESS`), tổng `3,517,095,652 bytes` (`~3.3 GiB`) |
| Phân mảnh đầu ra cạnh (`edges/internal/`) | `23` file JSONL (`part-00000`…`part-00022` + `_SUCCESS`), tổng `2,894,204,310 bytes` (`~2.7 GiB`) |
| Đường dẫn phát hành HDFS bất biến | `hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd` |

#### Mẫu bản ghi đồ thị do Spark xuất ra HDFS (part-00000)
- Đỉnh ([02_graph_construction_spark/sample_graph_nodes_part0_head5.jsonl](02_graph_construction_spark/sample_graph_nodes_part0_head5.jsonl), dòng 1):
  ```json
  {"paper_id":"00127ee2-cb05-48ce-bc49-9de556b93346","title":"Preliminary Design of a Network Protocol Learning Tool Based on the Comprehension of High School Students: Design by an Empirical Study Using a Simple Mind Map","authors":["Makoto Satoh","Ryo Muramatsu","Mizue Kayama","Kazunori Itoh","Masami Hashimoto","Makoto Otani","Michio Shimizu","Masahiko Sugimoto"],"venue":"international conference on human-computer interaction","year":2013,"n_citation_source":0,"abstract":"The purpose of this study is to develop a learning tool for high school students studying the scientific aspects of information and communication net- works. More specifically, we focus on the basic principles of network proto- cols as the aim to develop our learning tool. Our tool gives students hands-on experience to help understand the basic principles of network protocols.","metadata_quality_flags":[],"extra_fields_json":null}
  ```
- Cạnh ([02_graph_construction_spark/sample_graph_edges_part0_head10.jsonl](02_graph_construction_spark/sample_graph_edges_part0_head10.jsonl), dòng 1–3):
  ```json
  {"citing_paper_id":"00127ee2-cb05-48ce-bc49-9de556b93346","cited_paper_id":"51c7e02e-f5ed-431a-8cf5-f761f266d4be"}
  {"citing_paper_id":"00127ee2-cb05-48ce-bc49-9de556b93346","cited_paper_id":"69b625b9-ebc5-4b60-b385-8a07945f5de9"}
  {"citing_paper_id":"001c58d3-26ad-46b3-ab3a-c1e557d16821","cited_paper_id":"10482dd3-4642-4193-842f-85f3b70fcf65"}
  ```

---

## Phần 4. Danh mục đầy đủ 30 tệp minh chứng đã clone nguyên bản từ Cloud về kho tài liệu

Mọi tệp dưới đây đều được tính mã băm SHA-256 trực tiếp trên AWS EC2 trước khi truyền về máy cục bộ và đã kiểm khớp tuyệt đối **30/30 (`ALL_SHA256_MATCH: True`)** — danh sách mã băm đầy đủ 64 ký tự lưu tại [SHA256SUMS.txt](SHA256SUMS.txt).

### 4.1. Thư mục `00_cloud_environment/` (8 tệp — Hạ tầng, cấu hình & kiểm kê lưu trữ Cloud)
| Tệp đã clone | Dung lượng (bytes) | Nguồn trên Cloud EC2 / YARN / HDFS | SHA-256 (16 ký tự đầu) |
|---|---:|---|---|
| [cloud_runtime_info.txt](00_cloud_environment/cloud_runtime_info.txt) | `1,474` | Phiên bản OS, Python, Java, Spark, Hadoop, Git commit trên EC2 | `61b6e2d7817e0fe2` |
| [cna-env.sh](00_cloud_environment/cna-env.sh) | `562` | `/opt/cna/config/cna-env.sh` | `e7cf98c9f9150a21` |
| [cna-healthcheck.txt](00_cloud_environment/cna-healthcheck.txt) | `2,061` | Đầu ra `/opt/cna/scripts/cna-healthcheck` | `aa0c41744f5ab789` |
| [shared_reports_ls.txt](00_cloud_environment/shared_reports_ls.txt) | `433` | `ls -la /opt/cna/shared/reports/{ingestion,graph}` | `861c8f2d6364a409` |
| [spark-defaults.conf](00_cloud_environment/spark-defaults.conf) | `995` | `/opt/cna/releases/spark/conf/spark-defaults.conf` | `f59513b807bef2cd` |
| [storage_and_hdfs_inventory.txt](00_cloud_environment/storage_and_hdfs_inventory.txt) | `21,473` | Kiểm kê đầy đủ Raw, Local Processed, HDFS Processed & HDFS Graph (`ls -R` + `du -h`) | `af08b829744260ff` |
| [yarn_app_status_application_1796603992104_0007.txt](00_cloud_environment/yarn_app_status_application_1796603992104_0007.txt) | `1,232` | `yarn application -status application_1796603992104_0007` | `46abdd28d86f2394` |
| [yarn_applications_all.txt](00_cloud_environment/yarn_applications_all.txt) | `2,180` | `yarn application -list -appStates ALL` | `d7413e6a954e8e0b` |

### 4.2. Thư mục `01_preprocessing_python/` (8 tệp — Tiền xử lý & làm sạch bằng Python)
| Tệp đã clone | Dung lượng (bytes) | Nguồn trên Cloud EC2 / HDFS | SHA-256 (16 ký tự đầu) |
|---|---:|---|---|
| [aminer-dblp-v10-v1.0.0-20261207.log](01_preprocessing_python/aminer-dblp-v10-v1.0.0-20261207.log) | `79,796` | `/opt/cna/shared/reports/ingestion/aminer-dblp-v10-v1.0.0-20261207.log` (`634` dòng) | `964af5a9c7f53dd4` |
| [processing.log](01_preprocessing_python/processing.log) | `78,699` | `hdfs:///cna/processed/aminer-dblp-v10-v1.0.0-20261207/logs/processing.log` (`622` dòng) | `9db0e355b7d6aa95` |
| [manifest.json](01_preprocessing_python/manifest.json) | `2,948` | `hdfs:///cna/processed/aminer-dblp-v10-v1.0.0-20261207/manifest.json` | `041576d5bd6e45e2` |
| [README_HANDOFF.md](01_preprocessing_python/README_HANDOFF.md) | `2,058` | `hdfs:///cna/processed/aminer-dblp-v10-v1.0.0-20261207/README_HANDOFF.md` | `9863c4d543cc98c6` |
| [quality_summary.json](01_preprocessing_python/quality_summary.json) | `2,241` | `hdfs:///cna/processed/.../reports/data_quality/quality_summary.json` | `222bb6afe93a8b84` |
| [reference_direction_evidence.json](01_preprocessing_python/reference_direction_evidence.json) | `1,881` | `hdfs:///cna/processed/.../reports/reference_direction_evidence.json` | `80aff1a9f554c43d` |
| [sample_papers_clean_head5.jsonl](01_preprocessing_python/sample_papers_clean_head5.jsonl) | `4,259` | 5 dòng đầu của `hdfs:///cna/processed/.../papers_clean.jsonl` | `2b855ccd913001d5` |
| [sample_citation_edges_internal_head10.jsonl](01_preprocessing_python/sample_citation_edges_internal_head10.jsonl) | `1,180` | 10 dòng đầu của `hdfs:///cna/processed/.../citation_edges_internal.jsonl` | `f7e473550fe11603` |

### 4.3. Thư mục `02_graph_construction_spark/` (14 tệp — Đồ thị hóa dữ liệu bằng Apache Spark trên YARN)
| Tệp đã clone | Dung lượng (bytes) | Nguồn trên Cloud EC2 / HDFS / Spark History Server | SHA-256 (16 ký tự đầu) |
|---|---:|---|---|
| [graph-full-20261207T064038Z.log](02_graph_construction_spark/graph-full-20261207T064038Z.log) | `37,310` | `/opt/cna/shared/reports/graph/graph-full-20261207T064038Z.log` | `bada3759f60195d8` |
| [graph_manifest.json](02_graph_construction_spark/graph_manifest.json) | `10,875` | `hdfs:///cna/graph/v1/runs/run_id=20261207T064038Z-.../manifest/graph_manifest.json` | `5a85e7570e440647` |
| [input_validation.json](02_graph_construction_spark/input_validation.json) | `2,033` | `hdfs:///cna/graph/v1/runs/.../reports/input_validation.json` | `b689752c3359707b` |
| [graph_stats.json](02_graph_construction_spark/graph_stats.json) | `1,211` | `hdfs:///cna/graph/v1/runs/.../reports/graph_stats.json` | `3cb28890e817b4dd` |
| [graph_validation.json](02_graph_construction_spark/graph_validation.json) | `10,782` | `hdfs:///cna/graph/v1/runs/.../reports/graph_validation.json` | `1af1c423ce22054c` |
| [spark_materialization_summary.json](02_graph_construction_spark/spark_materialization_summary.json) | `10,828` | `hdfs:///cna/graph/v1/runs/.../reports/spark_materialization_summary.json` | `9a2359f623219f41` |
| [spark_history_app_application_1796603992104_0007.json](02_graph_construction_spark/spark_history_app_application_1796603992104_0007.json) | `483` | Spark History API `/api/v1/applications/application_1796603992104_0007` | `c0eca916e113e354` |
| [spark_history_environment_application_1796603992104_0007.json](02_graph_construction_spark/spark_history_environment_application_1796603992104_0007.json) | `92,653` | Spark History API `.../environment` (JVM command, Spark/Hadoop/System props) | `fe86499a2921f551` |
| [spark_history_executors_application_1796603992104_0007.json](02_graph_construction_spark/spark_history_executors_application_1796603992104_0007.json) | `3,168` | Spark History API `.../allexecutors` | `20d3294c264da74e` |
| [spark_history_jobs_application_1796603992104_0007.json](02_graph_construction_spark/spark_history_jobs_application_1796603992104_0007.json) | `24,189` | Spark History API `.../jobs` (toàn bộ 43 Spark Jobs) | `8343f8a65d0c139e` |
| [spark_history_stages_application_1796603992104_0007.json](02_graph_construction_spark/spark_history_stages_application_1796603992104_0007.json) | `241,623` | Spark History API `.../stages` (toàn bộ 81 Spark Stages) | `c41a95af38215a8b` |
| [spark_history_sql_application_1796603992104_0007.json](02_graph_construction_spark/spark_history_sql_application_1796603992104_0007.json) | `167,440` | Spark History API `.../sql?length=200` (toàn bộ 16 truy vấn Spark SQL & physical plans) | `c1327d41df8e7918` |
| [sample_graph_nodes_part0_head5.jsonl](02_graph_construction_spark/sample_graph_nodes_part0_head5.jsonl) | `4,155` | 5 dòng đầu của `hdfs:///cna/graph/v1/runs/.../nodes/part-00000-...json` | `40398c18fcfdecb1` |
| [sample_graph_edges_part0_head10.jsonl](02_graph_construction_spark/sample_graph_edges_part0_head10.jsonl) | `1,150` | 10 dòng đầu của `hdfs:///cna/graph/v1/runs/.../edges/internal/part-00000-...json` | `c7195a27a5e137f8` |

> **Lưu ý về dữ liệu nhị phân / dung lượng lớn:** Các tệp dữ liệu đầy đủ (`papers_clean.jsonl` = `3.58 GB`, `citation_edges_internal.jsonl` = `2.97 GB`, `27` file nút đồ thị = `3.52 GB`, `23` file cạnh đồ thị = `2.89 GB`) được giữ nguyên bất biến trên Cloud HDFS (`hdfs://localhost:9000/cna/...`); bộ hồ sơ này đã clone toàn bộ nhật ký thực thi, manifest, báo cáo kiểm định JSON, cấu hình runtime, toàn bộ bản ghi Spark History Server và các tệp mẫu đầu ra kèm mã băm SHA-256 đối soát để làm tài liệu báo cáo mà không làm phình kho Git.
