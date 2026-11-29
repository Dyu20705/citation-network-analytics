# Báo cáo xây dựng đồ thị trích dẫn CG-01 đến CG-07

**Người thực hiện** DHieu2105

Phần Graph chuyển dữ liệu AMiner DBLP-Citation V10 đã làm sạch thành đồ thị trích dẫn có hướng trên HDFS. Kết quả kiểm chứng trên WSL gồm 3.079.007 bài báo và 25.166.994 cạnh nội bộ, với các bộ đếm lỗi cấu trúc bằng 0.

## Nhận dữ liệu

DE-07 bàn giao bản processed V2 gồm `papers_clean.jsonl`, `citation_edges_internal.jsonl`, `reference_targets_unresolved.jsonl` và `manifest.json`. Paper dùng khóa `paper_id`. Mỗi cạnh mang hai ID dạng chuỗi, từ bài trích dẫn đến bài được trích dẫn. Unresolved references được giữ riêng để kiểm toán. Schema và chiều cạnh theo Data Contract 1.0.0 đã được DE-04 phê duyệt. [Hợp đồng dữ liệu](../../docs/graph/graph_data_contract.md)

## Kiểm tra đầu vào

Pipeline xác minh phiên bản, trạng thái handoff và các đường dẫn trong manifest. Preflight đọc từng dòng JSONL, kiểm tra UTF-8, schema, số bản ghi, dung lượng và SHA-256. File unresolved rỗng đúng theo manifest. Spark đọc lại bằng schema tường minh và đối chiếu counts. [Báo cáo kiểm tra đầu vào](../../docs/graph/input_validation_report.md)

## Thực hiện và kiểm định

Đồ thị dùng hai tập riêng gồm danh sách paper và danh sách cạnh. Spark kiểm tra paper trùng, cạnh trùng, self-loop, ID rỗng và endpoint thiếu bằng phép gom nhóm và join phân tán. Output chỉ được publish nếu input và các invariant đạt. Quá trình ghi xuất JSONL theo nhiều part, đo số dòng đi qua thao tác ghi và đối chiếu với counts đã kiểm định. Run ID tách staging, output đã publish và kết quả lỗi để bảo toàn các lượt chạy trước. [Dựng graph trên HDFS](../../docs/graph/spark_graph_construction.md) · [Kiểm định cấu trúc](../../docs/graph/graph_validation_report.md)

## Đầu ra và tái lập

| Đầu ra | Kết quả kiểm chứng |
|---|---:|
| Nodes | 3.079.007 bản ghi |
| Internal edges | 25.166.994 bản ghi |
| Unresolved references | 0 bản ghi |
| Các bộ đếm lỗi cấu trúc | 0 |
| Mật độ đồ thị có hướng | Khoảng 2,655 × 10⁻⁶ |
| File HDFS | 27 node part, 23 edge part |

Mỗi run có `nodes/`, `edges/internal/`, các báo cáo kiểm tra và `graph_manifest.json`. Hai lượt full V2 đều publish thành công. Phép tái lập xác nhận cùng checksum manifest, fingerprint mã nguồn và số bản ghi. Bộ kiểm thử tự động có 58 ca pass. [Manifest V2](graph_manifest.json) · [Báo cáo thực thi](spark_execution_report.md) · [Kết quả đối chiếu](reproduction.json)

Hình dưới đây gom toàn bộ 25.166.994 cạnh vào 75 cặp nhóm năm xuất bản. Dải nối càng rộng thì có càng nhiều trích dẫn giữa hai nhóm.

![Đồ thị full V2 theo nhóm năm của bài trích dẫn và bài được trích dẫn](figures/cg-epic-v2-overview.png)

## Bàn giao

Gói `graph-handoff/` đã xuất từ lượt V2 đầu tiên với đầy đủ 50 part JSONL, manifest và ba báo cáo. Số dòng và SHA-256 đã được đối chiếu trước khi chuẩn bị gửi qua Drive. Tuân Ngô đọc hai tập part bằng Hadoop `TextInputFormat` và xác nhận số bản ghi sau khi nhận. Hoàng Phong dùng `paper_id` để ghép metadata từ cùng run với kết quả downstream. [Runbook](../../docs/graph/graph_pipeline_runbook.md) · [Hướng dẫn bàn giao](../../docs/graph/graph_handoff_to_mapreduce.md)
