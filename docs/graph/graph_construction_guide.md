# Hướng dẫn cho Người 3 — Nhận dữ liệu & Xây dựng Citation Graph (CG-01 → CG-EPIC)

Tài liệu này hướng dẫn thành viên phụ trách **Graph Construction (Người 3)** tiếp nhận bộ dữ liệu canonical đã xử lý theo [Data Contract v1.0.0](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md) (`processed-v1/` hoặc thư mục versioned của second run) từ Google Drive, xác minh tính toàn vẹn ở bước **CG-01**, và dựng Citation Graph trên Spark/HDFS theo đúng phạm vi **CG-EPIC (#11)**.

> [!NOTE]
> **Nguồn chuẩn schema:** [docs/data/data-contract-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md) (`data_contract_version = 1.0.0`, đã được Project Lead `Dyu20705` phê duyệt ngày `2026-11-28`). Không sử dụng dữ liệu exploratory `v1/` trước khi phê duyệt contract làm đầu vào canonical.

---

## 1. Bước CG-01: Tải dữ liệu & Xác minh Checksum (Input Validation)

Sau khi tải thư mục bàn giao canonical từ Google Drive về máy/cluster, **bắt buộc** kiểm tra SHA-256 so với `manifest.json` trước khi đưa vào HDFS:

### Linux / macOS
```bash
cd processed-v1
sha256sum papers_clean.jsonl citation_edges_internal.jsonl reference_targets_unresolved.jsonl
cat manifest.json
```

### Windows (PowerShell)
```powershell
cd processed-v1
Get-FileHash papers_clean.jsonl, citation_edges_internal.jsonl, reference_targets_unresolved.jsonl -Algorithm SHA256
Get-Content manifest.json
```

### Tiêu chí đánh dấu `READY`
- `manifest.json` có `"processing_status": "SUCCESS"`, `"reference_direction_status": "RESOLVED"`, `"reference_direction_convention": "citing_paper_id -> cited_paper_id"`, `"data_contract_version": "1.0.0"`.
- SHA-256 và byte size của `papers_clean.jsonl`, `citation_edges_internal.jsonl` và `reference_targets_unresolved.jsonl` khớp 100% với `manifest.json`.
- `reports/data_quality/quality_summary.json` có `"all_passed": true`.
- `reference_targets_unresolved.jsonl` (`{"paper_id": "string", "reference_id": "string"}`) chỉ dùng cho mục đích audit; **không bao giờ** tạo graph node hoặc internal graph edge từ file này.
- Nếu sai checksum hoặc thiếu file → **KHÔNG** chạy Spark job, đánh dấu `BLOCKED` và báo lại cho Người 2.

---

## 2. Đưa dữ liệu lên HDFS

Giữ nguyên JSONL plain text (UTF-8, không BOM, LF `\n`) để HDFS/Spark chia block và đọc song song:

```bash
hdfs dfs -mkdir -p /project/citation-network/v10/processed/v1/papers_clean
hdfs dfs -mkdir -p /project/citation-network/v10/processed/v1/citation_edges_internal
hdfs dfs -mkdir -p /project/citation-network/v10/processed/v1/reference_targets_unresolved

hdfs dfs -put papers_clean.jsonl /project/citation-network/v10/processed/v1/papers_clean/
hdfs dfs -put citation_edges_internal.jsonl /project/citation-network/v10/processed/v1/citation_edges_internal/
hdfs dfs -put reference_targets_unresolved.jsonl /project/citation-network/v10/processed/v1/reference_targets_unresolved/
```

---

## 3. Đọc dữ liệu trong PySpark bằng Explicit Schema (Không dùng `inferSchema`)

Không dùng `inferSchema` trên dữ liệu lớn (~3.49 GB+ nodes + ~2.97 GB edges) và **không** dùng `.collect()`. Khai báo tường minh `StructType` khớp với [Data Contract v1.0.0](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md):

```python
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, ArrayType

spark = SparkSession.builder.appName("CitationGraphConstruction-V10").getOrCreate()

paper_schema = StructType([
    StructField("paper_id", StringType(), nullable=False),
    StructField("title", StringType(), nullable=True),
    StructField("authors", ArrayType(StringType()), nullable=True),  # nullable per D2 (4 records have null authors)
    StructField("venue", StringType(), nullable=True),
    StructField("year", IntegerType(), nullable=True),
    StructField("n_citation_source", IntegerType(), nullable=True),
    StructField("abstract", StringType(), nullable=True),
    StructField("metadata_quality_flags", ArrayType(StringType()), nullable=False),
    StructField("extra_fields_json", StringType(), nullable=True),  # deterministic sorted-key JSON string or null per D3
])

edge_schema = StructType([
    StructField("citing_paper_id", StringType(), nullable=False),
    StructField("cited_paper_id", StringType(), nullable=False),
])

nodes_df = spark.read.schema(paper_schema).json(
    "/project/citation-network/v10/processed/v1/papers_clean/"
)
edges_df = spark.read.schema(edge_schema).json(
    "/project/citation-network/v10/processed/v1/citation_edges_internal/"
)
```

---

## 4. Kiểm tra Graph Invariants trước khi Materialize (`/project/citation-network/v10/graph/v1/`)

Thực hiện các kiểm tra sau bằng Spark DataFrame API (ghi kết quả vào `input_validation.json` và `graph_validation.json`):

1. **Node uniqueness:** `nodes_df.count() == nodes_df.select("paper_id").distinct().count()` (kỳ vọng `3,079,007`).
2. **No null IDs:** `nodes_df.filter("paper_id IS NULL").count() == 0` và `edges_df.filter("citing_paper_id IS NULL OR cited_paper_id IS NULL").count() == 0`.
3. **No self-loops:** `edges_df.filter("citing_paper_id = cited_paper_id").count() == 0`.
4. **No duplicate directed edges:** `edges_df.count() == edges_df.distinct().count()` (kỳ vọng `25,166,994`).
5. **Referential integrity (no dangling endpoints):**
   - `edges_df.join(nodes_df, edges_df.citing_paper_id == nodes_df.paper_id, "left_anti").count() == 0`
   - `edges_df.join(nodes_df, edges_df.cited_paper_id == nodes_df.paper_id, "left_anti").count() == 0`

---

## 5. Lưu trữ Graph Output & Bàn giao cho Hadoop MapReduce

- Lưu nodes & internal edges (edge list, không tạo adjacency matrix) vào HDFS theo cấu trúc:
  - `/project/citation-network/v10/graph/v1/nodes/` (ví dụ Parquet để MapReduce/Spark đọc nhanh, hoặc JSONL nếu MapReduce job yêu cầu plain text — thống nhất với `@DHieu2105`).
  - `/project/citation-network/v10/graph/v1/edges/internal/`
- Xuất các báo cáo:
  - `reports/input_validation.json`
  - `reports/graph_validation.json`
  - `reports/graph_stats.json` (chỉ chứa `node_count`, `edge_count`, `density`, validation counts — **không** tính `in_degree`, `out_degree`, `degree_distribution`, hay `PageRank` vì thuộc phạm vi thành viên khác).
  - `manifest/graph_manifest.json` (ghi rõ `data_contract_version: "1.0.0"`, `citing_paper_id -> cited_paper_id`, Spark version, HDFS paths, counts).
- Chỉ ghi vào thư mục staging trước, kiểm tra invariants đạt 100% mới publish sang `/graph/v1/`.
