# Báo cáo thực thi và tái lập Spark Graph

## Kiểm thử tự động

Chạy `python3 -m unittest discover -s tests/graph` trong Ubuntu 24.04 WSL với Spark 4.3.0 và Python 3.12.3. Cả 58 ca đều pass, bao phủ đọc schema, chiều cạnh, node cô lập, duplicate, self-loop, thiếu endpoint, unresolved và publish mà vẫn giữ nguyên run trước đó.

Ca tái lập fixture chạy hai lần từ cùng manifest. Cả hai lượt giữ **4 node, 2 cạnh nội bộ và 1 unresolved reference**. Hai lượt có run ID riêng và cùng fingerprint của mã thực thi cùng counts.

Kiểm tra riêng thao tác ghi một tập cạnh rỗng cho kết quả 0 bản ghi và 0 byte. Density của đồ thị chỉ có một node là `null`.

## Kiểm chứng trên toàn bộ V2

Môi trường kiểm chứng dùng Spark `local[4]` trong WSL và HDFS thử nghiệm trên cùng máy. Nguồn là bản sao nguyên trạng của các file DE-07. Pipeline so sánh SHA-256 của bản sao với manifest trước khi xử lý. Các kết quả JSON giữ Spark application ID, trạng thái, thời gian xử lý và đường dẫn thật:

- [Materialization lượt thứ nhất](spark_materialization_summary.json)
- [Materialization lượt thứ hai](spark_materialization_rerun.json)
- [Đối chiếu nguồn, mã và counts của hai lượt](reproduction.json)

| Lượt | Kết luận | Thời gian xử lý và kiểm kê | Nodes | Cạnh đã ghi |
|---|---|---:|---:|---:|
| 1 | `SUCCESS`, `PASS` | 373,972 giây | 3.079.007 | 25.166.994 |
| 2 | `SUCCESS`, `PASS` | 362,564 giây | 3.079.007 | 25.166.994 |

Mỗi lượt ghi 27 node part và 23 edge part. Lượt đầu đo 3.517.095.652 byte cho nodes và 2.894.204.310 byte cho edges. Phép tái lập trả `match: true`. Hai lượt có cùng checksum manifest, fingerprint mã nguồn, counts và mật độ. Cả hai báo cáo kiểm định đều có các bộ đếm lỗi bằng 0.

Run ID, thời gian, application ID và tên part file gắn với từng lần chạy. Việc đối chiếu dùng dấu vân tay của các file Python graph trong worktree, nhờ đó vẫn nhận diện được mã thực thi khi đang phát triển trên nhánh tính năng. Commit trong manifest ghi Git HEAD tại thời điểm gọi job.

## Hạn chế và xử lý lỗi

Một lượt bị `BLOCKED` vì WSL dọn mất bản sao nguồn trong `/tmp` khi khởi động lại. Báo cáo ghi rõ manifest không tồn tại ở đường dẫn đã khai báo. Lượt retry dùng bản sao trong `/var/tmp` và tạo run ID khác. HDFS dùng tên `localhost`, nên minh chứng phản ánh môi trường kiểm thử trên WSL.

Project Lead đã duyệt layout CG-02. Lượt V2 đầu tiên đã được xuất thành gói `graph-handoff/` để gửi qua Drive. Chờ người nhận xác nhận checksum và đọc đúng số bản ghi. Một thành viên khác cần chạy lại fixture để xác nhận khả năng tái lập. [Runbook](../../docs/graph/graph_pipeline_runbook.md) · [Hướng dẫn bàn giao](../../docs/graph/graph_handoff_to_mapreduce.md)
