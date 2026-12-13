# Citation Network Analytics

> **Pipeline kỹ thuật dữ liệu, xây dựng đồ thị, phân tích ảnh hưởng và tiến hóa công nghệ có khả năng tái lập cho mạng trích dẫn khoa học.**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE) · **Bộ dữ liệu:** AMiner DBLP-Citation-network V10 (`3,079,007` bài báo · `25,166,994` cạnh nội bộ) · **Data Contract:** `v1.0.0` · **Kiến trúc:** HDFS + YARN + Apache Spark ([ADR-0001](docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md))

Citation Network Analytics xử lý bộ dữ liệu **AMiner DBLP-Citation-network V10**, chuẩn hóa siêu dữ liệu (metadata) bài báo và quan hệ trích dẫn thành dữ liệu chuẩn (canonical), xây dựng đồ thị trích dẫn có hướng bằng **PySpark + HDFS/YARN**, tính toán phân bố bậc và **PageRank hội tụ**, sau đó tổng hợp xu hướng tiến hóa theo năm xuất bản cùng [giao diện Dashboard không phụ thuộc thư viện ngoài](docs/evolution/dashboard_guide.md).

[Trung tâm tài liệu](docs/README.md) · [Bắt đầu nhanh](docs/getting-started.md) · [Cổng bảo mật & Release](docs/security/release-security-gates.md) · [Kết quả Cloud](results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md) · [Chốt dự án & Hướng dẫn chụp ảnh](docs/release/project-closure-and-evidence-guide.md) · [Xử lý sự cố](docs/troubleshooting.md) · [Đóng góp](CONTRIBUTING.md)

---

## Xem trước Dashboard (Dashboard Preview)

> **Vị trí ảnh minh chứng cho Owner:** sau khi chụp ảnh Dashboard hoàn thiện theo [Hướng dẫn chụp ảnh minh chứng](docs/release/project-closure-and-evidence-guide.md), hãy lưu tệp ảnh đúng đường dẫn `docs/assets/dashboard-overview.png` — ảnh sẽ tự động hiển thị ngay tại khung bên dưới trên GitHub.

![Citation Network Analytics — Dashboard Tổng quan](docs/assets/dashboard-overview.png)

*Hình 1: Giao diện tổng quan Citation Network Analytics Dashboard (KPI toàn kho `3,079,007` bài báo / `25,166,994` cạnh nội bộ, phân phối bậc / tiến hóa theo năm, xếp hạng ảnh hưởng và bảng truy vết nguồn gốc).*

---

## Mục lục

- [Tổng quan 30 giây](#tổng-quan-30-giây)
- [Cách hệ thống hoạt động](#cách-hệ-thống-hoạt-động)
- [Khởi chạy nhanh](#khởi-chạy-nhanh)
- [Cấu trúc repository](#cấu-trúc-repository)
- [Trạng thái triển khai & Bằng chứng thực thi](#trạng-thái-triển-khai--bằng-chứng-thực-thi)
- [Chốt dự án, Phát hành & Lưu trữ](#chốt-dự-án-phát-hành--lưu-trữ)
- [Đóng góp](#đóng-góp)
- [Tài liệu](#tài-liệu)
- [Dữ liệu và khả năng tái lập](#dữ-liệu-và-khả-năng-tái-lập)
- [Giấy phép (License)](#giấy-phép-license)

## Tổng quan 30 giây

| Câu hỏi | Trả lời |
|---|---|
| **Miền bài toán** | Phân tích mạng trích dẫn bài báo khoa học quy mô lớn |
| **Bộ dữ liệu** | AMiner DBLP-Citation-network V10 (`3,079,007` bài báo, `25,166,994` cạnh trích dẫn nội bộ) |
| **Stage A — Xử lý dữ liệu** | Pipeline Python 3.11+ streaming + chỉ mục lưu đĩa bằng SQLite (`scripts/prepare_graph_data.py`) |
| **Stage B — Xây dựng đồ thị** | Kiểm định & hiện thực hóa bằng PySpark trên Hadoop FileSystem / HDFS (`scripts/graph/`) |
| **Stage C — Phân tích đồ thị** | Bậc nút (in/out/total), PageRank lặp hội tụ (`tol=1e-6`), so sánh xếp hạng, cộng đồng tùy chọn (`scripts/analytics/`) |
| **Stage D — Tiến hóa & Dashboard** | Tổng hợp cohort theo năm, xu hướng thuật ngữ/chủ đề trên PySpark + Dashboard HTTP thuần Python (`scripts/evolution/`) |
| **Chốt dự án & Phát hành** | Cổng kiểm định fail-closed (`scripts/release/`) + GitHub Actions Release & Archival Deployment (`.github/workflows/release-closure.yml`) |

**Toàn cảnh pipeline**

~~~text
AMiner V10 raw JSONL
        |
        v
[Stage A] Python streaming parser + normalizer + chỉ mục SQLite
        |   -> JSONL chuẩn (Data Contract v1.0.0) + manifest + SHA-256
        v
[Stage B] PySpark preflight + kiểm định bất biến + hiện thực hóa đồ thị trên HDFS
        |   -> Lượt chạy bất biến (_staging -> runs / failed) + graph_manifest.json
        v
[Stage C] PySpark Graph Analytics trên YARN (Degree, PageRank hội tụ, Ranking Comparison)
        |   -> paper_metrics Parquet + latest.json + báo cáo phân tích
        v
[Stage D] PySpark Evolution Analytics + Dashboard HTTP (cohort theo năm, thuật ngữ/chủ đề)
        |   -> evolution_manifest.json + dashboard_bundle.json + giao diện web
        v
[Closure] Kiểm định đủ Stage A-D & Airflow -> Tag (v1.0.0 / project-final) -> GitHub Release & Deployment
~~~

**Ngữ nghĩa đồ thị:** mỗi cạnh hướng từ bài báo đi trích dẫn tới bài báo được trích dẫn.

~~~text
citing_paper_id  ─────>  cited_paper_id
     Bài báo A               Bài báo B
~~~

## Cách hệ thống hoạt động

### 1. Stage A — Kỹ thuật dữ liệu (Data Engineering)

Điểm vào: `scripts/prepare_graph_data.py`

- Đọc tệp JSONL AMiner theo luồng (streaming), không nạp toàn bộ bộ dữ liệu nhiều GB vào RAM.
- Chuẩn hóa siêu dữ liệu bài báo theo [Data Contract v1.0.0](docs/data/data-contract-v1.md).
- Dùng SQLite làm chỉ mục trên đĩa để tra cứu bài báo/tham chiếu và phát hiện trùng lặp xung đột.
- Sinh `papers_clean.jsonl`, `citation_edges_internal.jsonl`, cách ly bản ghi lỗi vào `quarantine/` và tách riêng đích chưa phân giải (`reference_targets_unresolved.jsonl`).
- Xuất báo cáo chất lượng dữ liệu, checksum SHA-256, số lượng bản ghi và `manifest.json`.

### 2. Stage B — Xây dựng đồ thị (Graph Construction)

Điểm vào: `python -m scripts.graph.pipeline`

- Phân giải đầu vào từ `manifest.json` bàn giao chuẩn và kiểm tra tiền điều kiện (checksum SHA-256, byte size, số dòng, UTF-8/LF, schema).
- Dùng schema Spark tường minh để kiểm định tính duy nhất của nút, tính hợp lệ của hai đầu mút, cạnh trùng lặp và self-loop.
- Công bố lượt chạy nguyên tử theo vòng đời `_staging/` → `runs/` (bất biến) hoặc `failed/` (lưu đầy đủ chẩn đoán).

### 3. Stage C — Phân tích đồ thị phân tán (Graph Analytics)

Điểm vào: `python -m scripts.analytics.pipeline`

- Tính `in_degree`, `out_degree`, `total_degree`, nút cô lập, nút dangling và phân vị bậc trên PySpark/YARN.
- Chạy PageRank lặp tối ưu bằng ánh xạ ID nội bộ `int64`, hỗ trợ `--strict-convergence` (đã xác minh hội tụ trên toàn bộ đồ thị full V10 ở vòng `50` với `L1 = 8.840672e-07 < 1e-6`).
- So sánh xếp hạng giữa `n_citation_source`, `in_degree`, `pagerank` và hỗ trợ tùy chọn Label Propagation.

### 4. Stage D — Tiến hóa công nghệ & Dashboard

Điểm vào: `python -m scripts.evolution.pipeline` và `python -m scripts.evolution.dashboard`

- Tổng hợp thống kê theo năm xuất bản (`yearly_metrics`), xu hướng thuật ngữ (`term_yearly_trends`, `term_summary`), chủ đề (`topic_yearly_trends`) và bài báo tiêu biểu (`top_papers`) kèm kiểm soát kích thước bundle an toàn (fail-closed).
- Cung cấp Dashboard HTTP dùng thư viện chuẩn Python: hỗ trợ cả chế độ đọc trực tiếp báo cáo đã commit trên Git (`python -m scripts.evolution.dashboard`) và chế độ đọc bundle đầy đủ từ Stage D (`--manifest` / `--latest`).

Các đặc tả có hiệu lực cao nhất là [Data Contract v1.0.0](docs/data/data-contract-v1.md), [Graph Data Contract](docs/graph/graph_data_contract.md) và [Graph Storage Layout](docs/graph/graph_storage_layout.md).

## Khởi chạy nhanh

Hướng dẫn này chuẩn bị môi trường Python phát triển cục bộ và chạy bộ kiểm thử nhẹ (không cài đặt Hadoop, HDFS, Spark hay Airflow).

**Yêu cầu:** Git và Python 3.11+.

~~~bash
git clone git@github.com:Dyu20705/citation-network-analytics.git
cd citation-network-analytics

python scripts/setup_env.py
~~~

Kích hoạt môi trường ảo:

**Linux / macOS / WSL**

~~~bash
source .venv/bin/activate
~~~

**Windows PowerShell**

~~~powershell
.\.venv\Scripts\Activate.ps1
~~~

Chạy toàn bộ kiểm thử Python thuần:

~~~bash
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py \
  tests/evolution/test_dashboard.py \
  tests/evolution/test_repository_reports.py \
  tests/release/test_closure_readiness.py
~~~

Khởi chạy nhanh Dashboard chế độ báo cáo đã commit (chỉ cần Python 3.11+ & Git):

~~~bash
python -m scripts.evolution.dashboard --check
python -m scripts.evolution.dashboard
# Mở http://127.0.0.1:8080 trên trình duyệt
~~~

Để chạy thêm bộ kiểm thử PySpark cục bộ (yêu cầu Java 17):

~~~bash
python scripts/setup_env.py --with-spark
python -m pytest -v \
  tests/graph/test_validation.py \
  tests/graph/test_stats.py \
  tests/graph/test_pipeline_integration.py \
  tests/analytics/test_analytics.py \
  tests/evolution/test_spark_transformations.py
~~~

Xem hướng dẫn đầy đủ tại [Hướng dẫn bắt đầu](docs/getting-started.md) và [Hướng dẫn xử lý sự cố](docs/troubleshooting.md).

## Cấu trúc repository

| Đường dẫn | Vai trò |
|---|---|
| [`.github/`](.github/CONFIGURATION.md) | GitHub Actions CI (`ci.yml`), workflow chốt dự án (`release-closure.yml`), `CODEOWNERS` và mẫu PR |
| [`data/`](data/README.md) | Siêu dữ liệu bộ dữ liệu, nguồn gốc (provenance), manifest và checksum SHA-256 |
| [`docs/`](docs/README.md) | Trung tâm tài liệu, contract, ADR, runbook cloud, hướng dẫn chốt dự án & chụp ảnh |
| [`docs/assets/`](docs/assets/README.md) | Thư mục lưu ảnh minh chứng Dashboard / Airflow / Spark hiển thị trên README |
| [`ops/ec2/`](docs/cloud/ec2-operations-runbook.md) | Script kiểm tra sức khỏe và xác minh dịch vụ HDFS/YARN/Spark/Airflow trên EC2 |
| [`reports/`](reports/README.md) | Ma trận quyết định contract, kiểm toán dữ liệu, báo cáo đồ thị/phân tích/tiến hóa |
| [`results/`](results/README.md) | Ảnh chụp kết quả chạy cloud đã chọn lọc và vùng đầu ra tạm (`results/generated/`) |
| [`scripts/`](scripts/README.md) | CLI và mã nguồn các tầng `aminer_v10`, `graph`, `analytics`, `evolution` và `release` |
| [`tests/`](tests/README.md) | Bộ kiểm thử Python thuần, PySpark, cổng chốt dự án và fixture tổng hợp |

Các tệp quan trọng ở thư mục gốc:

| Tệp | Mục đích |
|---|---|
| `README.md` | Tổng quan dự án, ảnh xem trước Dashboard và điểm vào chính |
| `LICENSE` | Giấy phép mã nguồn mở MIT License |
| `CHANGELOG.md` | Lịch sử các mốc thay đổi theo chuẩn Keep a Changelog |
| `CITATION.cff` | Siêu dữ liệu trích dẫn học thuật cho nút *Cite this repository* trên GitHub |
| `SECURITY.md` | Chính sách bảo mật, quy tắc ẩn định danh cloud và cách báo cáo lỗ hổng |
| `CONTRIBUTING.md` | Quy trình tạo nhánh, commit, kiểm thử và mở PR |
| `AGENTS.md` | Quy tắc kỹ thuật và thứ tự nguồn chân lý cho thành viên & AI agent |
| `requirements-test.txt` | Dependency gọn nhẹ cho kiểm thử Python thuần |
| `requirements-spark.txt` | Dependency cho kiểm thử PySpark cục bộ |
| `.gitignore` | Loại trừ bộ dữ liệu runtime, môi trường ảo và đầu ra tự sinh khỏi Git |

Mỗi thư mục chính đều có tệp `README.md` cục bộ mô tả trách nhiệm và trạng thái hiện hành.

## Trạng thái triển khai & Bằng chứng thực thi

Bảng này phản ánh mã nguồn và bằng chứng hiện đang được theo dõi trong repository (không phải trạng thái trực tiếp của máy chủ EC2 bên ngoài):

| Hạng mục | Trạng thái | Bằng chứng / Tài liệu |
|---|---|---|
| Nguồn gốc bộ dữ liệu (provenance) | Hoàn tất | [data/manifests/](data/manifests/README.md) · [provenance.md](docs/data/provenance.md) |
| Canonical Data Contract | Đã phê duyệt (`v1.0.0`) | [data-contract-v1.md](docs/data/data-contract-v1.md) |
| Stage A — Data Engineering | Đã xác minh trên cloud (`3,079,007` bài báo, `25,166,994` cạnh, `0` lỗi) | [CLOUD_RESULTS_SUMMARY.md](results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md) |
| Stage B — Spark Graph Construction | Đã xác minh trên cloud (`SUCCESS` / `PASS`, 27 node + 23 edge parts) | [CLOUD_RESULTS_SUMMARY.md](results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md) · [reports/graph/](reports/graph/README.md) |
| Stage C — PySpark Graph Analytics | Đã xác minh trên cloud (**`CONVERGED`** tại iter `50`, `L1=8.84e-7`, `warnings=[]`) | [stage_c_analytics_execution_report.md](results/cloud_snapshot_20261210/stage_c_analytics_execution_report.md) |
| Stage D — Evolution & Dashboard | Đã chạy full-cloud (`SUCCESS_WITH_WARNINGS`, `dashboard_check: PASS`) trên revision `243269c`; **chưa khớp code evolution hiện tại**, phải chạy lại trước release | [cloud_run_lineage.json](results/cloud_snapshot_20261212/cloud_run_lineage.json) · [Release Security Gates](docs/security/release-security-gates.md) |
| Điều phối Apache Airflow | Đã xác minh E2E `8/8` task **`success`** (`failed_tasks: 0`) trên tập mẫu thực `30,000` bài báo (`/cna_airflow_test`) | [cloud_run_lineage.json](results/cloud_snapshot_20261212/cloud_run_lineage.json) · [cna_citation_pipeline.py](airflow/dags/cna_citation_pipeline.py) |
| Hadoop MapReduce / Java thuần | Đã ngừng sử dụng (gỡ `pom.xml`, `src/`) | [ADR-0001](docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md) |
| Tự động hóa CI & Chốt dự án | Đã có CI (`ci.yml`), cổng chốt fail-closed và workflow `release-closure.yml` | [.github/workflows/](.github/workflows/README.md) · [scripts/release/](scripts/release/README.md) |

## Chốt dự án, Phát hành & Lưu trữ

Quy trình tạo **Tag → GitHub Release → Deployment lưu trữ → Dừng dự án vĩnh viễn** được thiết kế theo cơ chế **fail-closed** và chỉ do **Repository Owner** tự thực thi sau khi Stage D chạy từ code evolution hiện tại, Airflow chạy ổn định không lỗi và toàn bộ redaction/provenance gates đều PASS:

1. Cập nhật snapshot cloud cuối cùng (bao gồm Stage D `SUCCESS` + `dashboard_check: PASS` và Airflow `dag_run_state: success`, `failed_tasks: 0`) cùng ảnh minh chứng `docs/assets/dashboard-overview.png`.
2. Kiểm tra cổng chốt ở chế độ chỉ đọc (`dry-run`):
   ~~~bash
   python -m scripts.release.finalize_project --tag v1.0.0 --final-tag project-final
   ~~~
3. Khi toàn bộ cổng báo **`PASS`**, Owner chạy lệnh tạo & đẩy tag chốt dự án để kích hoạt `.github/workflows/release-closure.yml`:
   ~~~bash
   python -m scripts.release.finalize_project \
     --tag v1.0.0 \
     --final-tag project-final \
     --execute \
     --confirm-project-closure \
     --push
   ~~~

Chi tiết từng bước (mẫu JSON lineage cho Stage D & Airflow, hướng dẫn chụp ảnh minh chứng, khóa/archive repository và tắt tài nguyên AWS) được trình bày đầy đủ tại [Hướng dẫn Chốt dự án & Chụp ảnh Minh chứng](docs/release/project-closure-and-evidence-guide.md).

## Đóng góp

Mọi đóng góp nên gắn với một GitHub Issue rõ phạm vi và tiêu chí nghiệm thu. Đọc đầy đủ [CONTRIBUTING.md](CONTRIBUTING.md) và [AGENTS.md](AGENTS.md) trước khi mở Pull Request.

~~~bash
git switch main
git pull --ff-only origin main
git switch -c feat/short-description
~~~

## Tài liệu

Sử dụng [Trung tâm tài liệu](docs/README.md) để tra cứu theo chủ đề:

| Tôi muốn tìm hiểu... | Bắt đầu từ |
|---|---|
| Nguồn dữ liệu và bằng chứng gói lưu trữ | [Nguồn gốc bộ dữ liệu](docs/data/provenance.md) |
| Schema bài báo chuẩn và ngữ nghĩa trích dẫn | [Data Contract v1.0.0](docs/data/data-contract-v1.md) |
| Quy trình xử lý dữ liệu thô sang dữ liệu chuẩn | [Hướng dẫn sử dụng bộ xử lý](docs/data/processing_usage.md) |
| Nút, cạnh và bất biến của đồ thị | [Graph Data Contract](docs/graph/graph_data_contract.md) |
| Bố cục HDFS và vòng đời lượt chạy | [Graph Storage Layout](docs/graph/graph_storage_layout.md) |
| Chạy và tái lập pipeline đồ thị & phân tích | [Graph Pipeline Runbook](docs/graph/graph_pipeline_runbook.md) · [Graph Analytics Schema](docs/graph/graph_analytics_schema.md) |
| Chạy phân tích tiến hóa và Dashboard | [Hướng dẫn Evolution & Dashboard](docs/evolution/dashboard_guide.md) |
| Chốt dự án, tạo tag/release và chụp ảnh minh chứng | [Hướng dẫn Chốt dự án & Chụp ảnh](docs/release/project-closure-and-evidence-guide.md) |
| Cài đặt cục bộ và xử lý sự cố | [Hướng dẫn bắt đầu](docs/getting-started.md) · [Xử lý sự cố](docs/troubleshooting.md) |
| Những gì thực sự đã được kiểm chứng | [Danh mục báo cáo](reports/README.md) · [Kết quả Cloud](results/README.md) |

## Dữ liệu và khả năng tái lập

Tuyệt đối không commit lên Git các gói dữ liệu thô, tệp JSONL/Parquet dung lượng lớn, thông tin xác thực (credentials), khóa SSH, môi trường ảo cục bộ hay định danh hạ tầng nhạy cảm. Repository chỉ lưu mã nguồn, tài liệu, manifest dung lượng nhỏ, checksum SHA-256, báo cáo đã ẩn thông tin nhạy cảm và fixture tổng hợp phục vụ kiểm thử.

## Giấy phép (License)

Dự án được phát hành theo giấy phép **MIT License** — xem chi tiết tại tệp [LICENSE](LICENSE).

---

**Bộ dữ liệu:** AMiner DBLP-Citation-network V10 · **Data Contract:** v1.0.0 · **Chiều trích dẫn:** citing_paper_id → cited_paper_id · **Giấy phép:** MIT
