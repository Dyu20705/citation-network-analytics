# Kế hoạch triển khai TE-01 — issue #32

Phụ trách: Hoàng Phong. Mốc hoàn thành triển khai nội bộ: 2026-12-03; hạn issue:
2026-12-04; bằng chứng phân tích tiến hóa/khai phá chi tiết tại dòng 24 bảng tính BTL: 2026-12-08.
Bản sửa đổi này giải quyết các góp ý đánh giá cho kế hoạch Antigravity ban đầu.

## Phạm vi dashboard hiện tại — hiệu chỉnh theo yêu cầu người dùng

Chế độ mặc định được yêu cầu hiện nay là dashboard chỉ đọc các báo cáo đã commit trên Git.
Bỏ qua `graph-handoff.zip`; không giải nén tệp lưu trữ hay chạy lại bước phân tích thượng nguồn.
Đọc trực tiếp phân phối bậc, bảng so sánh xếp hạng, báo cáo thực thi và manifest đồ thị từ một
`HEAD` đã ghim. Hiển thị các thống kê đồ thị toàn cục, biểu đồ histogram bậc, hệ số tương quan
và từng danh sách top 20 đã báo cáo. Bộ lọc năm/tiêu đề chỉ hoạt động trên bảng xếp hạng đang
chọn; các chuỗi theo năm của toàn kho và thuật ngữ/chủ đề chưa có sẵn được lược bỏ. Giữ hiển thị
rõ nguồn gốc lịch sử và trạng thái `NOT_CONVERGED`. Pipeline cohort bên dưới vẫn là chế độ tùy
chọn tường minh, không chặn việc bàn giao dashboard được yêu cầu này.

## Phạm vi và đầu vào

- Giữ nguyên Data Contract 1.0.0 và chiều cạnh trích dẫn. Sử dụng metadata chuẩn hóa và các chỉ
  số GA-01 từ cùng một lượt chạy đồ thị. Nhãn cộng đồng là hạng mục P1 tùy chọn.
- Đọc đường dẫn và định dạng do manifest khai báo. Kiểm định ID, schema, trạng thái thượng nguồn,
  phiên bản contract và `source_run_id` của GA-01 trước khi nối bảng. Nối trái (left join) từ
  bảng nút; `n_citation_source` chuẩn hóa vẫn là nguồn có thẩm quyền cao nhất. Báo cáo rõ các
  dòng thiếu chỉ số đồ thị.
- Dùng PySpark cho mọi bước xử lý bài báo; không bao giờ thu gom toàn bộ bảng bài báo/cạnh về driver.
- Không dự báo xu hướng tương lai, không thêm framework mới và không chỉnh sửa contract thượng nguồn.

## Tổng hợp và lọc dữ liệu chính xác

- Tổng hợp theo `(year, scope_kind, scope_value)`: toàn bộ bài báo, một chủ đề hoặc một thuật
  ngữ được giữ lại. Loại trừ các năm null hoặc ngoài khoảng hợp lệ; bảo toàn giá trị chỉ số null.
  Mỗi chỉ số có số đếm hợp lệ riêng. Công bố độ chính xác của trung vị xấp xỉ.
- Bộ chọn chủ đề (`topic`) và thuật ngữ (`term`) loại trừ lẫn nhau. Mọi biểu đồ và dòng bài báo
  đều dùng chung một phạm vi và khoảng năm. Các chỉ số KPI nhiều năm cộng dồn số đếm; tuyệt đối
  không lấy trung bình cộng của các trung vị.
- Tính phân vị thứ hạng (`percentile`) theo cohort trên các giá trị khác null trong toàn bộ năm
  xuất bản. Dùng công thức `(rank-1)/(N-1)`, tập chỉ có 1 phần tử có giá trị 1, các phần tử đồng
  hạng nhận thứ hạng nhỏ nhất.
- Lưu top K cho mỗi năm, phạm vi và chỉ số được hỗ trợ, sắp xếp theo giá trị chỉ số giảm dần
  (`DESC`), sau đó `paper_id ASC`. Truy vấn theo khoảng năm sẽ hợp nhất các ứng viên của chỉ số
  đó. Tìm kiếm được giới hạn rõ ràng trong tập bài báo đại diện, không phải tìm kiếm toàn kho.

## Xu hướng văn bản có thể tái lập

- Chỉ sử dụng tiêu đề/tóm tắt thực tế. Chuẩn hóa về chữ thường gồm ký tự chữ-số ASCII, thay dấu
  câu và gạch nối bằng khoảng trắng, loại bỏ token chỉ có số / quá ngắn và danh sách từ dừng
  (`stop list`) có đánh phiên bản. Bổ sung một bộ lexicon cụm từ công nghệ / chủ đề có thể kiểm tra.
- Đếm mỗi thuật ngữ/chủ đề tối đa một lần trên mỗi bài báo. Chọn bộ từ vựng theo độ hỗ trợ tối
  thiểu trên toàn kho, số năm hoạt động tối thiểu, sau đó sắp xếp theo độ hỗ trợ tài liệu giảm
  dần (`DESC`) / tên thuật ngữ tăng dần (`ASC`), giới hạn tối đa `max_terms`. Ghi nhận chính sách
  chọn lọc này cùng số lượng ứng viên bị lược bỏ.
- Mẫu số là toàn bộ bài báo có năm hợp lệ và có văn bản sử dụng được trong năm đó, kể cả khi
  đang chọn một chủ đề hoặc thuật ngữ cụ thể. Điền 0 cho thuật ngữ vắng mặt trong năm có văn bản;
  năm không có văn bản sử dụng được sẽ có tần suất tương đối là null.
- So sánh tần suất tài liệu gộp giữa giai đoạn đầu và giai đoạn cuối, đồng thời ước lượng độ dốc
  (`slope`) trên toàn bộ chuỗi. Nhãn `emerging` yêu cầu số lần xuất hiện ở giai đoạn đầu bằng 0
  và độ hỗ trợ giai đoạn cuối đủ lớn; các nhãn `rising`/`declining` yêu cầu sự thống nhất giữa
  tỉ số và độ dốc. Các nhãn mô tả toàn bộ giai đoạn của lượt chạy và không thay đổi khi đổi bộ
  lọc năm trên dashboard.

## Đầu ra và dashboard

- Đánh phiên bản độc lập cho schema tiến hóa là `1.0.0`. Ghi các bảng phân tán theo năm,
  thuật ngữ/chủ đề và bài báo đại diện; báo cáo độ phủ; bảng loại trừ; một bundle JSON giới hạn
  kích thước; và manifest ghi nhận tham số, nguồn dữ liệu, cảnh báo cùng checksum.
- Áp đặt giới hạn tổng số dòng và kích thước byte tuần tự hóa trước khi thu gom bất kỳ dữ liệu
  bundle nào. Vượt giới hạn phải dừng lỗi kèm thông tin chẩn đoán thay vì âm thầm cắt bớt dữ liệu.
- Công bố nguyên tử từ `_staging/<run_id>` sang `runs/<run_id>` bất biến; cập nhật con trỏ
  `latest.json` production sau cùng. Bảo toàn thông tin chẩn đoán khi lỗi. Các lượt chạy tổng hợp
  (synthetic) dùng thư mục gốc cục bộ độc lập và không bao giờ cập nhật con trỏ production `latest.json`.
- Phục vụ dữ liệu cục bộ/đồng bộ hoặc trên HDFS qua máy chủ HTTP dùng thư viện chuẩn Python kết
  hợp HTML/CSS/JS/SVG. Cung cấp bộ lọc năm/chủ đề/thuật ngữ, sản lượng, trích dẫn/ảnh hưởng, xu
  hướng, bảng bài báo, độ phủ và nguồn gốc. Không thay thế giá trị null bằng 0.
- Hợp đồng Airflow đã được thiết lập sẵn trên nhánh `origin/feat/airflow-orchestration`: `stdout`
  của pipeline chỉ in đường dẫn manifest đã công bố; log ghi ra `stderr`; lệnh kiểm tra sẵn sàng
  trả về mã thoát khác 0 khi đầu vào không hợp lệ. Không cần triển khai thêm phần Airflow mới.

## Kiểm chứng và bàn giao

- Kiểm thử Python thuần: bộ nạp/kiểm tra sẵn sàng, bộ lọc HTTP, các tổ hợp tham số không hợp lệ,
  giá trị null, tìm kiếm đại diện và truy vết nguồn dữ liệu.
- Kiểm thử fixture Spark: đối soát số đếm, năm null/ngoài khoảng, bản ghi thiếu chỉ số, thứ hạng
  cohort và đồng hạng, mẫu số thuật ngữ và năm bằng 0, top K theo chủ đề, lệch `run_id`, giới hạn
  kích thước và hành vi công bố bất biến / xử lý lỗi.
- Chạy smoke test trên fixture cục bộ và thu thập bằng chứng dashboard thực tế khi hạ tầng trình
  duyệt cho phép. Ghi nhận chính xác lệnh đã chạy và kết quả quan sát được, tuyệt đối không dùng
  giá trị demo để thay thế cho số đo trên bộ dữ liệu thực.
- Bàn giao tài liệu schema/hướng dẫn chạy, phương pháp luận, độ phủ, giới hạn và báo cáo thực thi.
  Việc chạy đầy đủ trên bộ V2 và HDFS/YARN đòi hỏi dữ liệu thượng nguồn đã gắn kết và cụm hoạt động.
  Nếu chưa sẵn sàng, cần ghi nhận chính xác đầu vào/môi trường còn thiếu như các điểm nghẽn (blocker);
  kiểm thử cục bộ không thay thế cho cổng nghiệm thu này.
