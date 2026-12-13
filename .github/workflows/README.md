# .github/workflows/

**Chức năng:** chứa các GitHub Actions workflows phục vụ kiểm thử liên tục (CI) và chốt dự án / phát hành (Release & Deployment).

## Danh mục workflows

| Workflow | Trigger | Vai trò & Phạm vi |
|---|---|---|
| [`ci.yml`](ci.yml) | `pull_request` vào `main`, `push` lên `main`, `workflow_dispatch` | Chạy Python/PySpark tests trên synthetic fixtures, kiểm tra shell syntax và job `security-scan` quét cấu hình, code vận hành, tài liệu, DOCX, ảnh bằng Tesseract OCR; lỗi đọc/OCR là blocking. |
| [`release-closure.yml`](release-closure.yml) | `push` tag `v*.*.*` / `project-final`, hoặc `workflow_dispatch` (mặc định `dry_run=true`) | Kiểm tra tag/ref/commit provenance, chạy cổng Stage A–D + Airflow và redaction fail-closed (bao gồm OCR ảnh), chạy Python/PySpark tests, đóng gói checksum và chỉ tạo GitHub Release mới; từ chối overwrite hoặc tái sử dụng tag. |

## Lưu ý vận hành

- `release-closure.yml` xác minh tag/ref/commit trước khi phát hành; manual release phải bắt đầu từ HEAD mới nhất của `main`. Scanner cần Tesseract OCR và từ chối dữ liệu không thể kiểm tra.
- Chỉ phát hành sau khi Stage D và Airflow đã được xác minh chạy ổn định không lỗi (xem [Hướng dẫn Chốt dự án](../../docs/release/project-closure-and-evidence-guide.md)).
- Để bước `deploy-github-pages` hoạt động tự động, Owner cần bật `Settings → Pages → Source: GitHub Actions` một lần trên repository (hoặc truyền `deploy_pages=false` khi chạy qua `workflow_dispatch`).
- Trạng thái chạy thực tế mới nhất cần xem trực tiếp trên tab **Actions** của GitHub.
