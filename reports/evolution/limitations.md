# Giới hạn và phạm vi kiểm chứng của TE-01

Dashboard mặc định hiện tại chỉ sử dụng các báo cáo đã commit trên Git; xem thêm
[bằng chứng dashboard từ báo cáo repository](repository_dashboard.md). Dashboard này hiển thị
các thống kê toàn cục, biểu đồ phân phối (histogram), hệ số tương quan và các danh sách top 20
đã báo cáo, không cần đến tệp ZIP, HDFS hay toàn bộ bộ dữ liệu chỉ số. Các giới hạn liên quan
đến phân tích theo năm của toàn kho và thuật ngữ bên dưới mô tả cho pipeline cohort tùy chọn
tách biệt, không phải lý do để chặn chế độ xem báo cáo mặc định đó.

- Số lượt trích dẫn và PageRank là ảnh chụp trạng thái (snapshot) tại thời điểm thu thập dữ liệu
  được nhóm theo năm xuất bản. Các bài báo cũ hơn có nhiều thời gian tích lũy trích dẫn hơn; việc
  xếp hạng theo phân vị (`percentile`) không loại bỏ được sai lệch chọn mẫu. Module này không hỗ
  trợ khẳng định về diễn biến hoạt động trích dẫn theo thời gian thực hay dự báo tương lai.
- Bậc đồ thị chỉ đếm các tham chiếu nội bộ được chấp nhận. Các mục tiêu chưa phân giải chỉ phục
  vụ kiểm toán và không bao giờ được thêm làm nút hay cạnh; các tham chiếu thiếu và bản ghi bị
  cách ly (quarantine) có thể ảnh hưởng đến mức độ ảnh hưởng quan sát được. Không được suy diễn
  số lượng của chúng từ một lượt chạy khác.
- Các bài báo có năm null hoặc ngoài khoảng hợp lệ không thể tham gia chuỗi theo năm. Dòng thiếu
  lượt trích dẫn hoặc thiếu chỉ số đồ thị dùng các mẫu số riêng biệt; chỉ số vắng mặt không bao
  giờ bị suy diễn là 0.
- Độ phủ tiêu đề/tóm tắt, chuẩn hóa ASCII, ngôn ngữ, từ dừng và biến thể cụm từ đều ảnh hưởng đến
  độ phủ truy hồi (recall) thuật ngữ. Không tạo giả tóm tắt. Bộ lexicon xác định và danh sách từ
  vựng có giới hạn chỉ là heuristic minh bạch, chưa có đánh giá độ chính xác ngữ nghĩa. Các chủ đề
  có thể chồng lấp và số đếm của chúng không thể cộng dồn.
- Tần suất tương đối và các ngưỡng phân loại chỉ mang tính mô tả trên kho dữ liệu này. Không cung
  cấp khoảng bất định hay suy luận nhân quả; thuật ngữ mới xuất hiện không nhất thiết là công nghệ
  mới ra đời.
- Các danh mục chủ đề chỉ công bố chuỗi tần suất. Việc phân loại `rising`/`declining`/`emerging`
  hiện chỉ áp dụng cho thuật ngữ (`term`); các chủ đề tuyển chọn có chồng lấp chưa được gán nhãn
  xu hướng trong schema 1.0.0.
- Danh sách top K đại diện hỗ trợ lọc theo chỉ số/năm/phạm vi. Chức năng tìm kiếm chỉ quét trên
  các bài báo đại diện, không quét toàn bộ kho bài báo. Không hỗ trợ giao giữa chủ đề (`topic`)
  và thuật ngữ (`term`).
- Trạng thái PageRank `NOT_CONVERGED` từ thượng nguồn chỉ được chấp nhận kèm theo cảnh báo tường
  minh; việc xếp hạng ở hạ nguồn không chứng minh tính hội tụ. Nhãn cộng đồng tùy chọn chỉ hiển
  thị khi được cung cấp và không bao giờ là bắt buộc.
- Giới hạn số dòng và dung lượng byte của bundle áp dụng cơ chế dừng an toàn khi vượt ngưỡng
  (fail closed). Cấu hình từ vựng hoặc top-K quá lớn có thể vượt quá giới hạn của trình duyệt/driver;
  cần điều chỉnh tham số tường minh và lưu giữ manifest. Các phân vị tính bằng Spark là giá trị
  xấp xỉ và độ chính xác được ghi nhận trong manifest.
- Các artifact đầy đủ của V2 và GA-01 không có mặt tại các đường dẫn bàn giao/mặc định cục bộ
  được kiểm tra trong quá trình triển khai; lệnh `hdfs` cũng không khả dụng trong phiên làm việc
  này. Địa chỉ cụm và cấu hình cụm chưa được cung cấp. Kiểm thử cục bộ trên dữ liệu tổng hợp không
  xác nhận khả năng chạy thực tế trên HDFS/YARN, thời gian chạy, khả năng mở rộng hay kết quả trên
  toàn bộ bộ dữ liệu. Đây vẫn là các cổng nghiệm thu tường minh đang chờ quyền truy cập dữ liệu
  thượng nguồn và cụm máy chủ.
