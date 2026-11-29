# Hướng dẫn cho Đức Hiếu (`DHieu2105`) — Nhận dữ liệu và Xây dựng Citation Graph

Tài liệu này hướng dẫn Graph Construction (Đức Hiếu — `DHieu2105`) tiêu thụ dữ liệu theo [Data Contract v1.0.0](../data/data-contract-v1.md), được Project Lead (`Dyu20705`) phê duyệt ngày `2026-11-28`. Dùng manifest DE-07 của phiên bản handoff canonical `v2/` (`data/processed/aminer_dblp_v10/v2/manifest.json`); không mặc định dữ liệu exploratory `v1/` là canonical.

## 1. Điều kiện trước khi chạy (CG-01)

Chỉ bắt đầu graph run khi DE-07 cung cấp manifest handoff có thể kiểm tra:

- `data_contract_version` là `1.0.0`.
- `processing_status` là `SUCCESS`.
- `reference_direction_status` là `RESOLVED`.
- `reference_direction_convention` là `citing_paper_id -> cited_paper_id`.
- `output_files` khai báo `papers_clean.jsonl`, `citation_edges_internal.jsonl` và `reference_targets_unresolved.jsonl`, cùng record count, byte size và SHA-256 để xác minh từng file. Dùng đường dẫn được cung cấp trong handoff/manifest; không tự suy diễn vị trí.
- Ba JSONL là UTF-8, không BOM, dùng LF (không CRLF); node và edge records có đầy đủ key và đúng kiểu dữ liệu.

Đối chiếu checksum, byte size và record count với manifest trước khi đọc bằng Spark. Nếu handoff có `reports/data_quality/quality_summary.json`, kiểm tra các invariant và trạng thái chất lượng; chỉ chấp nhận khi `all_passed` là `true`. Nếu thiếu file/entry, metadata không khớp, schema/encoding sai, hoặc manifest không có trạng thái/chiều cạnh cần thiết, đánh dấu `BLOCKED`; không sửa input để vượt qua kiểm tra và báo sai lệch cho upstream owner.

## 2. Resolve input paths từ manifest

Không suy ra đường dẫn từ tên thư mục hoặc tự chọn file có tên gần giống. Resolve từ các entry `output_files` và vị trí handoff đã công bố cho:

1. `papers_clean.jsonl` — node records.
2. `citation_edges_internal.jsonl` — candidate directed edges.
3. `reference_targets_unresolved.jsonl` — audit-only targets.

Unresolved-reference entry phải mang đúng tên canonical `reference_targets_unresolved.jsonl`; nếu entry hoặc file thiếu, preflight phải block. `citation_edges_external.jsonl` và `reference_pairs_external_unresolved.jsonl` là tên legacy, không phải alias hợp lệ nếu chưa có migration rule được phê duyệt. Không đưa unresolved targets vào node set hoặc internal edge set.

Khi chuyển file lên HDFS, giữ nguyên bytes và đối chiếu checksum sau khi chuyển. Dùng các đường dẫn do manifest khai báo; không di chuyển hay ghi đè input DE-07.

## 3. Đọc bằng explicit Spark schemas

Không dùng `inferSchema` và không dùng `.collect()` để tải toàn bộ graph lên driver. Dùng schema trong graph implementation, đồng thời đọc từ ba đường dẫn đã resolve ở bước trước:

```python
from scripts.graph.schemas import EDGE_SCHEMA, NODE_SCHEMA

nodes_df = (
    spark.read.schema(NODE_SCHEMA)
    .option("mode", "FAILFAST")
    .json(nodes_path)
)
edges_df = (
    spark.read.schema(EDGE_SCHEMA)
    .option("mode", "FAILFAST")
    .json(edges_path)
)
```

Node contract gồm `paper_id`, `title`, `authors`, `venue`, `year`, `n_citation_source`, `abstract`, `metadata_quality_flags` và `extra_fields_json`. `authors` có thể null; nếu không null phải là array of strings. `extra_fields_json` là key bắt buộc, giá trị có thể null. Edge có `citing_paper_id` và `cited_paper_id`; hướng luôn là `citing_paper_id -> cited_paper_id`. Unresolved targets chỉ được kiểm tra/audit, không đọc thành graph edges.

Explicit schema không thay thế schema preflight: phải phát hiện key thiếu trước khi Spark có thể biểu diễn field đó thành null.

## 4. Preflight và graph invariants

Ghi kết quả vào `reports/input_validation.json` và `reports/graph_validation.json`. Trước Spark read, kiểm tra JSONL theo kiểu streaming: UTF-8 nghiêm ngặt, không BOM, LF-only, JSON hợp lệ, các key bắt buộc hiện diện và kiểu field đúng. Không nạp toàn bộ file vào RAM.

Trước khi publish, structural validation phải xác nhận:

1. Node `paper_id` không null/rỗng và duy nhất.
2. Edge endpoints không null/rỗng.
3. Không có self-loop.
4. Không có duplicate directed edge.
5. Cả hai endpoint của mọi internal edge tồn tại trong node set.
6. Số lượng records khớp manifest.
7. Mỗi dòng audit có `paper_id` trong tập node và `reference_id` nằm ngoài tập node. Hai bộ đếm audit đều phải bằng `0` để publish.

Duplicate edges, self-loops, dangling endpoints, schema/format errors hoặc sai counts làm run `FAILED`/`BLOCKED`. Không âm thầm loại, deduplicate, sửa hoặc đảo chiều dữ liệu.

## 5. Output, báo cáo và publish

Tách staging, successful runs và failed diagnostics:

- Trước khi khởi tạo Spark, pipeline tạo `run_id` theo dạng `YYYYMMDDTHHMMSSZ-<full_git_sha>-<uuid4>`: timestamp UTC, Git SHA đầy đủ của commit hiện tại và UUID4. Nếu không xác minh được Git SHA hợp lệ, không bắt đầu run; SHA này cũng phải được ghi vào `code_revision` và khớp phần SHA trong `run_id` để được publish.
- Graph output root không được trùng, nằm bên trong hoặc chứa input root khai báo qua source manifest. Pipeline chuẩn hóa local/HDFS paths trước khi so sánh; nếu overlap, run bị `BLOCKED` trước khi ghi graph outputs.
- Candidate outputs và reports chỉ ghi vào `graph/v1/_staging/run_id=<unique-id>/`.
- Chỉ publish khi input preflight và toàn bộ graph invariants đạt; publish staging thành một run bất biến với ID duy nhất.
- `graph_manifest.json` trong `graph/v1/runs/` là manifest của graph đã publish thành công. Pipeline có thể ghi `graph_manifest.json` chẩn đoán cho run `BLOCKED` hoặc `FAILED`; các diagnostics này được chuyển cùng run vào `graph/v1/failed/` và không chứng minh rằng một graph hợp lệ đã được publish.
- Không ghi đè successful run. Lỗi hoặc blocker được lưu trong `graph/v1/failed/`, không xuất hiện trong `graph/v1/runs/`.

Graph output gồm `nodes/`, `edges/internal/`, `reports/input_validation.json`, `reports/graph_validation.json`, `reports/graph_stats.json` và `manifest/graph_manifest.json`. Manifest graph ghi lại source manifest identity và đường dẫn đã resolve cho nodes, internal edges, unresolved targets cùng output paths.

`graph_stats.json` chỉ chứa counts, density và validation counters. Với graph đã validation thành công có ít hơn hai node, density là `0.0`; nếu validation thất bại, density là `null`. Không tính degree, degree distribution, PageRank hoặc HITS. Không tạo adjacency matrix và không gom graph lên driver.

## 6. Chạy V2 trên WSL và xuất ảnh đồ thị

Luồng chạy: manifest V2 → kiểm tra schema và checksum → Spark kiểm tra đồ thị → HDFS xuất nodes, edges và báo cáo → vẽ SVG từ một mẫu cạnh của lượt đã publish.

### 1. Mở Ubuntu từ PowerShell

```powershell
wsl.exe -d Ubuntu-24.04
```

### 2. Cấu hình môi trường và kiểm tra HDFS

```bash
cd /mnt/c/Users/DHyo/BD/citation-network-analytics
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export HADOOP_HOME=/opt/hadoop SPARK_HOME=/opt/spark
export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
export PATH="$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"
export PYTHONPATH="$SPARK_HOME/python/lib/pyspark.zip:$SPARK_HOME/python/lib/py4j-0.10.9.9-src.zip"
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 2g --conf spark.sql.shuffle.partitions=64 pyspark-shell'

hdfs dfs -ls / || start-dfs.sh
hdfs dfsadmin -safemode wait
```

### 3. Dựng đồ thị từ V2

Giữ nguyên terminal Ubuntu để dùng tiếp các biến đã khai báo. Ví dụ dùng V2 trên đĩa local và publish vào một thư mục demo trên HDFS. Đường dẫn dùng chung của nhóm được chốt theo [decision record](graph_storage_layout.md#7-decision-and-review-record).

```bash
V2="$PWD/data/processed/aminer_dblp_v10/v2"
HDFS_URI=$(hdfs getconf -confKey fs.defaultFS)
GRAPH="${HDFS_URI%/}/tmp/cg02-v2-demo/graph/v1"
RUN_ID=$(python3 -c 'from scripts.graph.run_manager import new_run_id; print(new_run_id())')

python3 -m scripts.graph.pipeline \
  --source-manifest "file://$V2/manifest.json" \
  --output-root "$GRAPH" \
  --run-id "$RUN_ID"
```

Preflight đọc và đối chiếu toàn bộ input trước khi Spark kiểm tra đồ thị. Chụp terminal khi thấy `validation_status` và `published_path` nếu cần minh chứng publish HDFS. Với handoff V2 hiện có, đối chiếu **3.079.007 nodes** và **25.166.994 cạnh nội bộ** trong báo cáo sau khi chạy thành công. Dùng `--target-part-mib` nếu cần thay kích thước part mục tiêu.

### 4. Kiểm tra đầu ra và mở ảnh để chụp

```bash
RUN="$GRAPH/runs/run_id=$RUN_ID"
hdfs dfs -ls "$RUN"
hdfs dfs -cat "$RUN/reports/graph_validation.json"

mkdir -p results/generated
IMG="$PWD/results/generated/do-thi-v2-$RUN_ID.svg"
python3 -m scripts.graph.preview --run-dir "$RUN" --output "$IMG" \
  && explorer.exe "$(wslpath -w "$IMG")"
```

Chụp hình sau khi trình xem mở SVG. Ảnh hiển thị 8 cạnh thực tế đầu tiên đọc từ output Spark và các node tương ứng. Mỗi mũi tên đi từ paper trích dẫn sang paper được trích dẫn. Ảnh ghi số cạnh hiển thị và tổng số cạnh của run.

Nếu chạy lỗi, đọc báo cáo bằng `hdfs dfs -cat "$GRAPH/failed/run_id=$RUN_ID/reports/input_validation.json"` hoặc `graph_validation.json`. Tạo `RUN_ID` mới trước mỗi lần chạy lại.

## 7. Vẽ tổng quan từ toàn bộ đồ thị V2

Dùng `$RUN` của bước 4 với cùng môi trường Spark và HDFS. Lệnh đọc output đã publish. Lượt dựng graph được dùng lại.

```bash
mkdir -p results/generated
IMG="$PWD/results/generated/tong-quan-v2-${RUN##*/}.svg"
python3 -m scripts.graph.overview --run-dir "$RUN" --output "$IMG" \
  && explorer.exe "$(wslpath -w "$IMG")"
```

Spark đếm tất cả node theo nhóm năm và đếm tất cả cạnh theo cặp nhóm năm nguồn, đích. Paper thiếu năm có nhóm riêng. Ảnh dùng bề rộng dải nối theo số cạnh và đối chiếu tổng số node, cạnh với manifest trước khi xuất. Chụp ảnh khi SVG mở lên, cùng tiêu đề, tổng số bản ghi và nhãn hai phía. Bên trái là nhóm bài trích dẫn, bên phải là nhóm bài được trích dẫn.

## 8. Trạng thái handoff & Vị trí lấy dữ liệu `v2/`

**APPROVED & READY FOR CG (`DHieu2105`):** Project Lead (`Dyu20705`) đã phê duyệt toàn bộ Data Contract v1.0.0 và xác nhận hoàn tất bàn giao DE-07 vào ngày `2026-11-28`. Dữ liệu `v1/` / `v1.zip` được giữ nguyên làm bản chạy thăm dò (non-canonical); giai đoạn **Graph Construction (CG)** của `DHieu2105` sử dụng bản **`v2/`** chuẩn v1.0.0.

**Hướng dẫn nhanh cho `DHieu2105`:**
1. Tải bản **`v2/`** (hoặc `v2.zip` và giải nén giữ nguyên cấu trúc) từ thư mục Google Drive `processed`: https://drive.google.com/drive/folders/1BqHl6d5QEyQ9uUU1mhSnO4Yj3oYoDxIY
2. Không sử dụng `v1/` hay `v1.zip` cũ.
3. Trỏ preflight của `scripts/graph/` vào `v2/manifest.json` và đối chiếu SHA-256 (`data_contract_version: "1.0.0"`, `reference_direction_status: "RESOLVED"`, `processing_status: "SUCCESS"`, `quality_summary.json` có `invariants_check.all_passed: true`) trước khi đưa lên HDFS và chạy Spark job.

**Trạng thái CG-02 & Bước tiếp theo (`2026-11-29`):**
- **Project Lead (`Dyu20705`) đã đồng ý / phê duyệt** kết quả CG-02 trên bản `v2/` (3.079.007 nodes, 25.166.994 cạnh nội bộ, 27 node parts và 23 edge parts, không lỗi validation) cùng script `preview.py` và `overview.py`.
- **Bước tiếp theo:** Bàn giao `runs/run_id=.../manifest/graph_manifest.json` đã pin cho **Tuân Ngô (`vantuann205` — Hadoop MapReduce)** và **Hoàng Phong (`punnohoang` — Ranking, Prediction & Evolution)** để triển khai tính toán và phân tích mạng trích dẫn trên dữ liệu đồ thị chuẩn.
