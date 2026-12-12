# Changelog

Mọi thay đổi quan trọng của dự án **Citation Network Analytics** được ghi nhận theo quy ước [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) và đánh phiên bản theo [Semantic Versioning](https://semver.org/).

> **Lưu ý:** Mốc phát hành chốt dự án `v1.0.0` (và tag dừng dự án `project-final`) chỉ được Owner chính thức cắt sau khi Stage D (Evolution full-cloud) và Apache Airflow vượt qua toàn bộ cổng kiểm định tại `scripts/release/check_closure_readiness.py`.

## [Unreleased]

### Added
- **Cổng chốt dự án & tự động hóa phát hành:**
  - Thêm `scripts/release/check_closure_readiness.py` (kiểm định fail-closed Stage A–D, PageRank `CONVERGED`, `dashboard_check=PASS`, Airflow `failed_tasks=0`, `LICENSE`, ảnh dashboard và redaction bảo mật).
  - Thêm `scripts/release/finalize_project.py` (CLI chốt dự án dành cho Owner với chế độ `--dry-run` mặc định) và `scripts/release/build_closure_site.py` (sinh `RELEASE_NOTES.md` cùng trang lưu trữ tĩnh).
  - Thêm workflow `.github/workflows/release-closure.yml` cho quy trình Tag (`v*.*.*` / `project-final`) → GitHub Release + `SHA256SUMS.txt` → GitHub Environment Deployment (`project-closure`) → GitHub Pages archival showcase (`github-pages`).
  - Thêm sổ tay chốt dự án & hướng dẫn chụp ảnh minh chứng tại `docs/release/project-closure-and-evidence-guide.md` và vị trí hiển thị ảnh Dashboard (`docs/assets/dashboard-overview.png`) trên `README.md` gốc.
- **Chuẩn hóa quản trị & pháp lý repository:**
  - Thêm giấy phép mã nguồn mở `LICENSE` (MIT License).
  - Thêm `CHANGELOG.md`, `CITATION.cff`, `SECURITY.md` và `.github/CODEOWNERS`.
- **Stage C hội tụ & đồng bộ Dashboard báo cáo mặc định:**
  - Tối ưu Stage C (`scripts/analytics/pagerank.py`, `comparison.py`, `pipeline.py`) đạt PageRank **`CONVERGED`** trên toàn bộ bộ dữ liệu AMiner DBLP-Citation V10 (`3,079,007` bài báo, `25,166,994` cạnh, vòng `50`, `L1 = 8.840672e-07 < 1e-6`, `warnings = []`).
  - Đồng bộ `reports/analytics/` (`analytics_execution_report.md`, `execution_report.md`, `ranking_comparison.md`, `influence_analysis.md`) sang bằng chứng Stage C đã `CONVERGED` để Dashboard chế độ mặc định hiển thị kết quả hội tụ mới nhất.
- **Stage D & Dashboard:**
  - Hoàn thiện pipeline phân tích tiến hóa theo năm/thuật ngữ/chủ đề (`scripts/evolution/`) và máy chủ Dashboard HTTP thuần thư viện chuẩn Python.
- **Hạ tầng Cloud EC2 & Chuẩn hóa tài liệu:**
  - Thiết lập môi trường phát triển EC2 dùng chung cho 5 thành viên (HDFS, YARN, Spark, PostgreSQL, Airflow, AWS SSM) và bộ script xác minh tại `ops/ec2/`.
  - Chuẩn hóa tài liệu và nhận xét mã nguồn sang tiếng Việt, ẩn toàn bộ định danh hạ tầng nhạy cảm.

### Changed
- **ADR-0001:** Chuẩn hóa tầng tính toán Hadoop trên **HDFS + YARN + Apache Spark** (`docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md`).
- Cập nhật đồng bộ toàn bộ `README.md` ở root và các thư mục con phản ánh đúng trạng thái hiện hành.
- Cải thiện `scripts/evolution/repository_reports.py` hỗ trợ đọc cả định dạng báo cáo Stage C `CONVERGED` kèm `Code Revision`.

### Removed
- Gỡ bỏ khung giữ chỗ Java MapReduce không còn sử dụng (`pom.xml`, `src/`) theo ADR-0001.

## [0.1.0] — 2026-12-07 (Baseline Stage A & Stage B)

### Added
- Nguồn gốc bộ dữ liệu AMiner DBLP-Citation-network V10 (`data/manifests/`), Canonical Data Contract `v1.0.0` (`docs/data/data-contract-v1.md`) và Graph Data Contract / Storage Layout (`docs/graph/`).
- **Stage A (`scripts/prepare_graph_data.py`, `scripts/aminer_v10/`):** Pipeline Python streaming + chỉ mục SQLite, quarantine và manifest bàn giao chuẩn (`3,079,007` bài báo, `25,166,994` cạnh nội bộ, `0` lỗi).
- **Stage B (`scripts/graph/`):** Pipeline PySpark kiểm định preflight, bất biến đồ thị, hiện thực hóa HDFS/LocalFS và công bố nguyên tử `_staging/` → `runs/` hoặc `failed/`.
- Bộ kiểm thử tự động Python thuần + PySpark cục bộ chạy trên GitHub Actions CI (`.github/workflows/ci.yml`).
