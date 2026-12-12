# .github/workflows/

**Chức năng:** chứa các GitHub Actions workflows phục vụ kiểm thử liên tục (CI) và chốt dự án / phát hành (Release & Deployment).

## Danh mục workflows

| Workflow | Trigger | Vai trò & Phạm vi |
|---|---|---|
| [`ci.yml`](ci.yml) | `pull_request` vào `main`, `push` lên `main`, `workflow_dispatch` | Chạy kiểm tra cú pháp Python, kiểm tra cú pháp script `ops/ec2/*.sh`, bộ kiểm thử Python thuần (gồm data, graph run manager/preview, dashboard, release readiness gate) và bộ kiểm thử PySpark cục bộ (Java 17) trên synthetic fixtures; xuất JUnit report và Job Summary. |
| [`release-closure.yml`](release-closure.yml) | `push` tag `v*.*.*` / `project-final`, hoặc `workflow_dispatch` (mặc định `dry_run=true`) | Chạy cổng kiểm định fail-closed xác minh đủ Stage A–D (`dashboard_check=PASS`) & Airflow (`failed_tasks=0`), chạy toàn bộ test Python + PySpark, đóng gói evidence bundle + `SHA256SUMS.txt` + `RELEASE_NOTES.md`, phát hành GitHub Release trong environment `project-closure` và tùy chọn triển khai trang lưu trữ tĩnh lên GitHub Pages (`github-pages`). |

## Lưu ý vận hành

- `release-closure.yml` chỉ được Owner kích hoạt bằng cách đẩy tag sau khi Stage D và Airflow đã được xác minh chạy ổn định không lỗi (xem [Hướng dẫn Chốt dự án](../../docs/release/project-closure-and-evidence-guide.md)).
- Để bước `deploy-github-pages` hoạt động tự động, Owner cần bật `Settings → Pages → Source: GitHub Actions` một lần trên repository (hoặc truyền `deploy_pages=false` khi chạy qua `workflow_dispatch`).
- Trạng thái chạy thực tế mới nhất cần xem trực tiếp trên tab **Actions** của GitHub.
