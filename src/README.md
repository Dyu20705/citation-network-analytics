# src/

**Chức năng dự kiến:** khu vực dành cho implementation ứng dụng / Hadoop code ở giai đoạn tiếp theo. README này không hàm ý rằng mã nguồn Java hoặc MapReduce đã tồn tại.

**Trạng thái hiện tại:**
- Thư mục chỉ có .gitkeep; chưa có source implementation.
- pom.xml ở repository root hiện rỗng.
- Quyết định giữa Java + Jackson và Hadoop Streaming / khởi tạo Maven được ghi nhận là cần Project Lead quyết định (tham chiếu AGENTS.md, Issue #7).

Không tự ý chọn stack, thêm Maven dependencies hoặc tạo module trước khi có quyết định kiến trúc được phê duyệt. Khi bắt đầu, bổ sung build instructions và tests cùng implementation.
