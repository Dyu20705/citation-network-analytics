## Tóm tắt (Summary)
<!-- Mô tả ngắn gọn PR này giải quyết vấn đề gì và phạm vi thay đổi. -->

## Issue liên quan
<!-- Dùng `Closes #<số-issue>` nếu PR hoàn tất toàn bộ Issue, hoặc `Refs #<số-issue>` nếu chỉ liên quan một phần. -->
- Refs #

## Thay đổi chính
-

## Kiểm thử thực tế đã chạy
<!-- Chỉ ghi những lệnh bạn thực sự đã chạy và quan sát kết quả. Không đánh dấu nếu chưa chạy. -->
- Lệnh đã chạy:
  ```bash
  ```
- Kết quả thực tế (passed / failed / skipped / môi trường):
  -

## Ảnh hưởng tới Data Contract / Schema / Citation Semantics
- [ ] Không thay đổi Data Contract v1.0.0 (`docs/data/data-contract-v1.md`) hoặc chiều cạnh `citing_paper_id -> cited_paper_id`.
- [ ] Nếu có đề xuất thay đổi contract/schema, đã được Project Lead phê duyệt và ghi rõ bên dưới.

## Rủi ro, giới hạn & phần chưa kiểm chứng
<!-- Nêu rõ phần nào chưa chạy được (ví dụ: chưa có PySpark local, chưa test trên HDFS cluster thật). -->
-

## Ảnh hưởng tài liệu
- [ ] Không cần cập nhật tài liệu, hoặc đã cập nhật đồng bộ tài liệu liên quan.

## Checklist trước khi gửi review
- [ ] Đọc kỹ Issue và giữ phạm vi thay đổi gọn, dễ review.
- [ ] Không commit dữ liệu thô, credentials, file log/tạm hoặc báo cáo test tự sinh (`test-reports/`).
- [ ] Không tự ý bỏ qua record lỗi hoặc suy diễn lại semantics dữ liệu.
- [ ] Kết quả kiểm thử ở trên là trung thực với lần chạy gần nhất sau chỉnh sửa cuối cùng.
