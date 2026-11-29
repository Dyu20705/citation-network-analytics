# Kiểm định cấu trúc đồ thị V2

Lượt full V2 đối chiếu **3.079.007 node** và **25.166.994 cạnh nội bộ** với handoff DE-07. Các bộ đếm kiểm định cấu trúc đều bằng `0`. [Kết quả kiểm định](../../reports/graph/graph_validation.json)

| Nhóm kiểm tra | Phương pháp | Full V2 |
|---|---|---:|
| Paper trùng hoặc ID rỗng, null | Gom nhóm `paper_id` và kiểm tra ID | 0 |
| Cạnh trùng hoặc endpoint rỗng, null | Gom nhóm cặp có hướng và kiểm tra từng ID | 0 |
| Self-loop | So sánh hai endpoint | 0 |
| Source hoặc target nằm ngoài nodes | Spark anti-join riêng cho hai endpoint | 0 |
| Unresolved sai phân loại | Kiểm tra source có trong nodes, target nằm ngoài nodes | 0 |
| Sai lệch counts | Đối chiếu số record đọc được với manifest | 0 |

`input_validation.json` ghi lỗi đầu vào như checksum sai, schema sai hoặc chiều cạnh chưa được duyệt. `graph_validation.json` ghi lỗi cấu trúc theo `finding_stage`, từng bộ đếm, danh tính manifest và Spark application ID. `integrity_status` dùng `PASS`, `PASS_WITH_WARNINGS` hoặc `FAIL` khi có kết quả cấu trúc và `NOT_RUN` khi dừng trước khi hoàn tất kiểm định. `validation_status` giữ trạng thái chạy và publish của pipeline.

Chỉ giao các run trong `runs/` có manifest `SUCCESS` hoặc `PASS_WITH_WARNINGS`. Nếu có `failure.json`, đọc file đó để xác định nguyên nhân và bước xử lý. [Runbook](graph_pipeline_runbook.md)
