# scripts/

**Chức năng:** chứa các điểm vào CLI và mã nguồn Python triển khai toàn bộ các tầng xử lý dữ liệu, xây dựng đồ thị, phân tích đồ thị, tiến hóa/dashboard, thiết lập môi trường và cổng chốt dự án.

## Thành phần

| Đường dẫn | Vai trò |
|---|---|
| `prepare_graph_data.py` & [aminer_v10/](aminer_v10/README.md) | **Stage A (DE):** parser streaming, normalizer, chỉ mục SQLite trên đĩa, quarantine và manifest theo Data Contract v1.0.0 (thuần thư viện chuẩn Python). |
| [graph/](graph/README.md) | **Stage B (Graph):** kiểm tra preflight, kiểm định schema/bất biến bằng PySpark, hiện thực hóa HDFS/LocalFS, quản lý vòng đời lượt chạy (`_staging/` → `runs/` hoặc `failed/`), thống kê và xem trước SVG. |
| `analytics/` | **Stage C (Analytics):** tính bậc nút (`degree.py`), PageRank lặp tối ưu hội tụ (`pagerank.py`), so sánh xếp hạng (`comparison.py`), phát hiện cộng đồng Label Propagation tùy chọn (`community.py`) và CLI điều phối (`pipeline.py`). |
| `evolution/` | **Stage D (Evolution & Dashboard):** tổng hợp cohort theo năm (`yearly.py`), xu hướng thuật ngữ/chủ đề (`trends.py`), bàn giao manifest (`handoff.py`), pipeline PySpark (`pipeline.py`) và máy chủ Dashboard HTTP thuần thư viện chuẩn Python (`dashboard.py`, `repository_reports.py`, `static/`). |
| [release/](release/README.md) | **Project Closure:** cổng kiểm định fail-closed trước khi chốt dự án (`check_closure_readiness.py`), CLI tạo tag chốt cho Owner (`finalize_project.py`) và bộ dựng trang lưu trữ tĩnh + release notes (`build_closure_site.py`). |
| `setup_env.py` | Tạo môi trường ảo `.venv`, cài dependency kiểm thử (`--with-spark` cho PySpark) và kiểm tra Python/Java/PySpark (`--check`). |

## Lưu ý kiến trúc

- Theo [ADR-0001](../docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md), không có mã nguồn Hadoop MapReduce viết bằng Java trong repository; tầng xử lý phân tán chuẩn hóa hoàn toàn trên **HDFS + YARN + Apache Spark**.
- Xem [hướng dẫn Evolution & Dashboard](../docs/evolution/dashboard_guide.md) và [hướng dẫn Chốt dự án](../docs/release/project-closure-and-evidence-guide.md) để biết lệnh chạy chi tiết.
