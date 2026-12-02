# results/

**Chức năng:** khu vực dành cho output phát sinh khi chạy thử nghiệm, kết quả minh họa, log cục bộ và file phục vụ demo.

**Trạng thái hiện tại:** trong Git, thư mục chỉ có .gitkeep; chưa có run output được theo dõi. Runbook có ví dụ lưu log và hình sinh ra dưới results/generated/. Các output này là artifact runtime, không phải input canonical.

Không lưu raw dataset hoặc processed JSONL dung lượng lớn tại đây. Không commit credentials, temporary files hoặc log không cần thiết. Artifact cần giữ lại phải có run ID, source manifest, code revision và báo cáo mô tả nguồn gốc.
