# [HISTORICAL] Bàn giao dữ liệu đồ thị cho Hadoop MapReduce

> **Tài liệu lưu trữ lịch sử — không phải runbook hiện hành.** Đây là kế hoạch bàn giao cho consumer Java Hadoop MapReduce trước đây. Java MapReduce đã được retire theo [ADR-0001](../adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md). Không dùng các bước cấu hình/chạy MapReduce dưới đây cho pipeline hiện tại. Consumer analytics hiện hành là PySpark; xem [Graph Analytics schema và runbook](graph_analytics_schema.md). Tài liệu này được giữ lại để truy vết lịch sử thiết kế và quy ước dữ liệu.

Người nhận chính là **Tuân Ngô (@vantuann205)**. Hoàng Phong dùng cùng graph run để ghép metadata paper với kết quả downstream.

## 1. Nhận gói `graph-handoff/` từ Google Drive

Tải và giải nén gói do Hiếu gửi. Gói V2 có 56 file, khoảng 6,41 GB trước khi nén. Manifest trong gói giữ nguyên `run_id` của run đã kiểm chứng trên WSL. Hai trường `outputs.nodes_path` và `outputs.edges_path` là đường dẫn tương đối từ thư mục `graph-handoff/`. Đường dẫn trong báo cáo gốc ghi lại môi trường Spark đã dựng và kiểm định run. [Manifest của run nguồn](../../reports/graph/graph_manifest.json)

| Nguồn | Cách sử dụng |
|---|---|
| `nodes/part-*.json` | 27 file, từ `part-00000.json` đến `part-00026.json`. Một paper mỗi dòng JSONL UTF-8. |
| `edges/internal/part-*.json` | 23 file, từ `part-00000.json` đến `part-00022.json`. Một cạnh mỗi dòng, theo chiều `citing_paper_id → cited_paper_id`. |
| `manifest/graph_manifest.json` | Run ID, Data Contract 1.0.0, đường dẫn, số bản ghi và SHA-256 theo từng part. |
| `reports/input_validation.json` | Kiểm tra schema, số bản ghi và SHA-256 của đầu vào DE-07. |
| `reports/graph_validation.json` | Xác nhận kết luận kiểm định và số lỗi theo loại. |
| `reports/graph_stats.json` | Đối chiếu số node, cạnh nội bộ, unresolved references và density. |
| `SHA256SUMS`, `README_HANDOFF.md` | Kiểm tra 55 file sau khi giải nén và đọc hướng dẫn đi kèm gói. |

## 2. Kiểm tra gói sau khi giải nén

Trong Ubuntu hoặc WSL, thay đường dẫn `cd` bằng thư mục gói trên máy Tuân. Khi checksum hợp lệ, lệnh in run ID, trạng thái, đường dẫn và số bản ghi.

```bash
(
  set -e
  cd ~/Downloads/graph-handoff
  sha256sum --strict -c SHA256SUMS
  python3 - <<'PY'
import json
from pathlib import Path

manifest = json.loads(Path("manifest/graph_manifest.json").read_text(encoding="utf-8"))
status = manifest["validation_status"]
if status not in {"SUCCESS", "PASS_WITH_WARNINGS"}:
    raise SystemExit(f"Trạng thái run không hợp lệ: {status}")

outputs = manifest["outputs"]
counts = manifest["counts"]
print("run_id", manifest["run_id"])
print("status", status)
print("data_contract_version", manifest["data_contract_version"])
print("nodes", outputs["nodes_path"], counts["node_count"])
print("edges", outputs["edges_path"], counts["published_edge_count"])
print("unresolved_references", counts["unresolved_reference_count"])
print("warnings", manifest["warnings"])
PY
)
```

Kỳ vọng cả 55 checksum báo `OK`, Data Contract `1.0.0`, trạng thái `SUCCESS`, **3.079.007 nodes**, **25.166.994 cạnh nội bộ** và **0 unresolved references**. `reports/graph_validation.json` của gói ghi `integrity_status: PASS`. [Báo cáo kiểm định V2](../../reports/graph/graph_validation.json)

## 3. Cấu hình input cho job MapReduce

- Khi chạy Hadoop ở local mode, dùng đường dẫn `file:///...` tới hai thư mục đã giải nén. Khi chạy trên cụm, chép `nodes/` và `edges/internal/` lên filesystem của cụm rồi dùng đường dẫn mới làm input. Gắn glob `part-*.json` cho mỗi thư mục và đăng ký hai nguồn riêng nếu một job đọc cả hai.
- Dùng `TextInputFormat`. Parse **value** của mỗi record thành một object JSON. Key do input format sinh là byte offset, còn khóa ghép metadata là `paper_id` trong JSON.
- Giữ `paper_id`, `citing_paper_id` và `cited_paper_id` ở dạng chuỗi. Với cạnh `A → B`, A trích dẫn B. Nếu job tính degree, A tăng out-degree và B tăng in-degree. Lấy tập paper từ nodes để giữ cả paper có degree bằng 0.
- Đối chiếu `Map input records` của từng lượt đọc với counts trong manifest. Nếu job đọc chung hai nguồn, dùng counter riêng cho nodes và edges.
- Khi chuyển kết quả cho Ranking & Evaluation, ghi kèm `run_id` của graph nguồn và giữ `paper_id` dạng chuỗi để ghép lại với metadata của cùng run.

[Schema đầy đủ](graph_data_contract.md)

## 4. Chạy thử mapper và xác nhận

Có thể chạy thử mapper bằng fixture trong repo trước khi xử lý dữ liệu V2. Fixture có 3 nodes và 2 cạnh `A → B`, `B → C`. Nếu job tính degree, kỳ vọng lần lượt `(in, out)` là A `(0, 1)`, B `(1, 1)`, C `(1, 0)`. Dùng runbook nếu cần tái lập cả bước kiểm định và xuất graph bằng Spark. [Nodes mẫu](../../tests/fixtures/graph/valid/nodes.jsonl) · [Edges mẫu](../../tests/fixtures/graph/valid/edges.jsonl) · [Runbook](graph_pipeline_runbook.md)

Sau khi job đọc được graph V2, Tuân ghi kết quả vào PR hoặc issue bàn giao theo mẫu dưới đây. Nếu có lệch số bản ghi hoặc lỗi parse, ghi kèm đường dẫn input và thông báo lỗi để đối chiếu lại run.

```text
Run ID:
Kiểm tra SHA-256:
Nodes path:
Edges path:
Số node đọc được:
Số cạnh đọc được:
Số dòng lỗi parse:
Chiều cạnh đã kiểm tra: citing_paper_id → cited_paper_id
Kết luận: Tiếp nhận / Cần đối chiếu
```
