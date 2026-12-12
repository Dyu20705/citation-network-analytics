# .github/ Configuration

**Chức năng:** cấu hình cộng tác, CI và tự động hóa chốt dự án / phát hành dành riêng cho GitHub.

**Nội dung:**
- [CODEOWNERS](CODEOWNERS): chỉ định quyền review mặc định của Repository Owner (`@Dyu20705`) đối với toàn bộ repository, contract chuẩn, ADR, CI/Release và chính sách bảo mật.
- [pull_request_template.md](pull_request_template.md): quy định phạm vi, lệnh kiểm thử và bằng chứng bắt buộc trong mỗi Pull Request.
- [workflows/](workflows/README.md): chứa GitHub Actions workflows:
  - `ci.yml`: kiểm thử tự động Python thuần (kể cả cổng chốt dự án) và PySpark trên synthetic fixtures.
  - `release-closure.yml`: workflow tạo GitHub Release, GitHub Environment Deployment (`project-closure`) và triển khai trang lưu trữ tĩnh lên GitHub Pages (`github-pages`) khi Owner đẩy tag chốt dự án (`v*.*.*` hoặc `project-final`) sau khi vượt qua cổng kiểm định Stage A–D & Airflow.

**Giới hạn & Bảo mật:**
- CI dùng synthetic fixtures, không chạy full dataset AMiner V10 và không chứng nhận trực tiếp cụm Hadoop/HDFS production.
- Mọi workflow đều sử dụng quyền tối thiểu (`permissions`), không lưu credentials hoặc khóa bí mật trong repository.
