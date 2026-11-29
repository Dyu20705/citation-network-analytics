# Định nghĩa thống kê đồ thị

Các chỉ số mô tả một run và một manifest DE-07 đã được kiểm tra. [Kết quả thống kê V2](../../reports/graph/graph_stats.json)

| Trường | Ý nghĩa |
|---|---|
| `node_count` | Số `paper_id` hợp lệ và duy nhất. Bao gồm paper cô lập. |
| `candidate_edge_count` | Số dòng cạnh nội bộ Spark đọc trước kiểm định cấu trúc. |
| `valid_edge_count` | Số cặp có hướng hợp lệ và duy nhất, có hai đầu mút tồn tại và khác nhau. |
| `published_edge_count` | Số dòng cạnh Spark đo khi ghi output của lượt đã publish. |
| `unresolved_reference_count` | Số dòng audit được kiểm tra với manifest. Giá trị này nằm ngoài `|E|`. |
| `density` | `|E| / (|V| × (|V| − 1))` trên đồ thị nội bộ. Dùng `null` khi có ít hơn hai node hoặc lượt kiểm định thất bại. |
| `validation_counts` | Số lỗi theo từng loại. Duplicate đếm bản ghi dư. Dangling đếm cạnh có ID đúng định dạng nhưng thiếu đầu mút trong nodes. Hai bộ đếm unresolved phân biệt thiếu source và target đã có trong nodes. |

Manifest ghi phiên bản dataset và contract, SHA-256 và số bản ghi của đầu vào, file inventory ở đầu ra, application ID, chế độ chạy và dấu vân tay SHA-256 của mã Python graph. Số bản ghi đầu ra lấy từ Spark khi ghi. Phạm vi checksum là đầu vào. Degree, PageRank và ranking do downstream tính. [Manifest V2](../../reports/graph/graph_manifest.json)
