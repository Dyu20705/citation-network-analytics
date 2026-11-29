# Bàn giao dữ liệu đồ thị cho Hadoop MapReduce

Người nhận chính là **Tuân Ngô (@vantuann205)**. Hoàng Phong dùng cùng graph run để ghép metadata paper với kết quả downstream.

## 1. Lấy thông tin bàn giao

DHieu2105 gửi Tuân URI đầy đủ của thư mục run trên HDFS dùng chung, kèm `run_id`. Đọc `manifest/graph_manifest.json` ngay trong thư mục đó để lấy `outputs.nodes_path`, `outputs.edges_path`, phiên bản contract và số bản ghi. Dùng một run trong `runs/` có trạng thái `SUCCESS` hoặc `PASS_WITH_WARNINGS`. Nếu có cảnh báo, đọc mục `warnings` trước khi chạy job.

Project Lead đã duyệt layout `/project/citation-network/v10/graph/v1/`. Để bàn giao run, nhóm cần URI NameNode dùng chung và quyền đọc cho Tuân. URI `hdfs://localhost:9000` trong báo cáo GitHub chỉ truy cập được trên WSL của máy kiểm chứng. [Quyết định layout](graph_storage_layout.md#7-decision-and-review-record) · [Manifest kiểm chứng V2](../../reports/graph/graph_manifest.json)

| Nguồn | Cách sử dụng |
|---|---|
| `nodes/part-*.json` | Một paper mỗi dòng JSONL UTF-8. Giữ `paper_id` dạng chuỗi và metadata theo DE-04. |
| `edges/internal/part-*.json` | Một cạnh mỗi dòng. `citing_paper_id → cited_paper_id` là chiều từ bài trích dẫn đến bài được trích dẫn. |
| `reports/graph_validation.json` | Xác nhận kết luận kiểm định và số lỗi theo loại. |
| `reports/graph_stats.json` | Đối chiếu số node, cạnh nội bộ, unresolved references và density. |

## 2. Kiểm tra quyền đọc và dữ liệu trên HDFS

Trong Ubuntu hoặc máy có Hadoop CLI, thay giá trị `RUN` bằng URI được bàn giao rồi chạy khối lệnh sau. Dùng Python 3 để đọc manifest và lấy đường dẫn đầu vào chính xác. Hai lệnh `-head` xem phần đầu của một part file mỗi bên.

```bash
(
  set -euo pipefail
  RUN='hdfs://<namenode>/project/citation-network/v10/graph/v1/runs/run_id=<run_id>'
  RUN="${RUN%/}"

  manifest_fields=$(
    hdfs dfs -cat "$RUN/manifest/graph_manifest.json" |
      python3 -c '
import json
import sys

manifest = json.load(sys.stdin)
status = manifest["validation_status"]
if status not in {"SUCCESS", "PASS_WITH_WARNINGS"}:
    sys.exit(f"Run chưa sẵn sàng để bàn giao: {status}")

outputs = manifest["outputs"]
print(manifest["run_id"])
print(status)
print(outputs["nodes_path"])
print(outputs["edges_path"])
print(outputs["files"]["nodes"]["parts"][0]["name"])
print(outputs["files"]["edges"]["parts"][0]["name"])
print(manifest["counts"]["node_count"])
print(manifest["counts"]["published_edge_count"])
print(json.dumps(manifest["warnings"], ensure_ascii=False))
'
  )
  mapfile -t fields <<< "$manifest_fields"
  NODES_PATH="${fields[2]}"
  EDGES_PATH="${fields[3]}"
  printf 'run_id=%s\nstatus=%s\nnodes_path=%s\nedges_path=%s\nnodes=%s\nedges=%s\nwarnings=%s\n' \
    "${fields[0]}" "${fields[1]}" "$NODES_PATH" "$EDGES_PATH" \
    "${fields[6]}" "${fields[7]}" "${fields[8]}"

  hdfs dfs -ls "${NODES_PATH}/part-*.json"
  hdfs dfs -ls "${EDGES_PATH}/part-*.json"
  hdfs dfs -head "${NODES_PATH}/${fields[4]}"
  hdfs dfs -head "${EDGES_PATH}/${fields[5]}"
  hdfs dfs -cat "$RUN/reports/graph_validation.json"
)
```

V2 đã kiểm chứng có **3.079.007 nodes**, **25.166.994 cạnh nội bộ** và **0 unresolved references**. `hdfs dfs -ls` kiểm tra được quyền liệt kê part file. Đối chiếu số bản ghi toàn bộ bằng counter `Map input records` của từng lượt đọc nodes hoặc edges, hoặc bằng counter riêng theo dataset nếu chung một job. [Báo cáo kiểm định V2](../../reports/graph/graph_validation.json)

## 3. Cấu hình input cho job MapReduce

- Truyền `<nodes_path>/part-*.json` cho input nodes và `<edges_path>/part-*.json` cho input edges. Nếu job đọc cả hai, đăng ký hai nguồn riêng để mapper dùng đúng schema cho mỗi nguồn.
- Dùng `TextInputFormat`. Parse **value** của mỗi record thành một object JSON. Key do input format sinh là byte offset, còn khóa ghép metadata là `paper_id` trong JSON.
- Giữ `paper_id`, `citing_paper_id` và `cited_paper_id` ở dạng chuỗi. Với cạnh `A → B`, A trích dẫn B. Nếu job tính degree, A tăng out-degree và B tăng in-degree. Lấy tập paper từ nodes để giữ cả paper có degree bằng 0.
- Khi chuyển kết quả cho Ranking & Evaluation, ghi kèm `run_id` của graph nguồn và giữ `paper_id` dạng chuỗi để ghép lại với metadata của cùng run.

[Schema đầy đủ](graph_data_contract.md)

## 4. Chạy thử mapper và xác nhận

Trong lúc chờ HDFS dùng chung, có thể chạy thử mapper bằng fixture trong repo. Fixture có 3 nodes và 2 cạnh `A → B`, `B → C`. Nếu job tính degree, kỳ vọng lần lượt `(in, out)` là A `(0, 1)`, B `(1, 1)`, C `(1, 0)`. Dùng runbook nếu cần tái lập cả bước kiểm định và xuất graph bằng Spark. [Nodes mẫu](../../tests/fixtures/graph/valid/nodes.jsonl) · [Edges mẫu](../../tests/fixtures/graph/valid/edges.jsonl) · [Runbook](graph_pipeline_runbook.md)

Sau khi job đọc được run dùng chung, Tuân ghi kết quả vào PR hoặc issue bàn giao theo mẫu dưới đây. Nếu có lệch số bản ghi hoặc lỗi parse, ghi kèm đường dẫn input và thông báo lỗi để đối chiếu lại run.

```text
Run ID:
Nodes path:
Edges path:
Số node đọc được:
Số cạnh đọc được:
Số dòng lỗi parse:
Chiều cạnh đã kiểm tra: citing_paper_id → cited_paper_id
Kết luận: Tiếp nhận / Cần đối chiếu
```
