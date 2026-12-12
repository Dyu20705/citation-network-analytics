# scripts/release/

[← scripts/](../README.md) · [Hướng dẫn Chốt dự án](../../docs/release/project-closure-and-evidence-guide.md)

**Chức năng:** chứa bộ công cụ Python chuẩn (không cần dependency ngoài) phục vụ kiểm định điều kiện chốt dự án, tạo tag dừng dự án và dựng gói lưu trữ tĩnh cho GitHub Release / GitHub Pages.

## Thành phần

| Tệp | Vai trò |
|---|---|
| `check_closure_readiness.py` | Cổng kiểm định **fail-closed**: chặn chốt dự án nếu Stage A/B/C/D chưa hoàn tất, PageRank chưa `CONVERGED`, `dashboard_check != PASS`, Airflow chưa chạy ổn định (`failed_tasks != 0`), thiếu `LICENSE`/ảnh dashboard hoặc lộ định danh cloud nhạy cảm. |
| `finalize_project.py` | CLI dành riêng cho **Repository Owner**: mặc định chạy `--dry-run` (chỉ đọc); khi truyền `--execute --confirm-project-closure` và vượt qua toàn bộ cổng + kiểm thử mới tạo annotated tag (`v1.0.0`, `project-final`) và tùy chọn `--push` để kích hoạt workflow Release & Deployment. |
| `build_closure_site.py` | Sinh `RELEASE_NOTES.md` có truy vết đầy đủ và trang HTML tĩnh lưu trữ chốt dự án (`index.html`, `cloud_run_lineage.json`, ảnh dashboard) để triển khai lên GitHub Pages. |

## Kiểm thử nhanh (Dry-run an toàn)

~~~bash
python -m scripts.release.check_closure_readiness
python -m pytest -v tests/release/test_closure_readiness.py
~~~
