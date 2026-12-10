# Citation Network Analytics

> **Pipeline kỹ thuật dữ liệu và xây dựng đồ thị có khả năng tái lập cho mạng trích dẫn khoa học.**

Citation Network Analytics xử lý bộ dữ liệu **AMiner DBLP-Citation-network V10**, chuẩn hóa siêu dữ liệu (metadata) bài báo và quan hệ trích dẫn thành dữ liệu chuẩn (canonical), sau đó xây dựng đồ thị trích dẫn có hướng (directed citation graph) bằng **PySpark + Hadoop FileSystem/HDFS**.

Mục tiêu là tạo ra dữ liệu đồ thị có **schema tường minh, nguồn gốc dữ liệu (provenance), kiểm định (validation) và khả năng tái lập**. Tầng hạ lưu hiện có phân tích đồ thị (graph analytics) và [phân tích tiến hóa theo năm xuất bản / dashboard](docs/evolution/dashboard_guide.md). Kết quả kiểm chứng cục bộ và phạm vi HDFS/YARN chưa xác minh được ghi tách biệt trong báo cáo của từng module.

[Trung tâm tài liệu](docs/README.md) · [Bắt đầu nhanh](docs/getting-started.md) · [Xử lý sự cố](docs/troubleshooting.md) · [Hướng dẫn đóng góp](CONTRIBUTING.md)

---

## Mục lục

- [Tổng quan 30 giây](#tổng-quan-30-giây)
- [Cách hệ thống hoạt động](#cách-hệ-thống-hoạt-động)
- [Khởi chạy nhanh](#khởi-chạy-nhanh)
- [Cấu trúc repository](#cấu-trúc-repository)
- [Trạng thái triển khai](#trạng-thái-triển-khai)
- [Đóng góp](#đóng-góp)
- [Tài liệu](#tài-liệu)
- [Dữ liệu và khả năng tái lập](#dữ-liệu-và-khả-năng-tái-lập)

## Tổng quan 30 giây

| Câu hỏi | Trả lời |
|---|---|
| **Miền bài toán** | Mạng trích dẫn bài báo khoa học |
| **Bộ dữ liệu** | AMiner DBLP-Citation-network V10 |
| **Đầu vào** | Siêu dữ liệu bài báo thô và danh sách tham chiếu ở định dạng JSONL |
| **Xử lý dữ liệu** | Pipeline Python streaming + chỉ mục lưu trên đĩa bằng SQLite |
| **Tầng đồ thị** | Kiểm định bằng PySpark và hiện thực hóa trên Hadoop FileSystem / HDFS |
| **Đầu ra** | Bản ghi bài báo chuẩn, cạnh trích dẫn có hướng, lượt chạy đồ thị (graph runs), manifest và báo cáo kiểm định |
| **Phạm vi hiện tại** | Các module kỹ thuật dữ liệu, dựng đồ thị, phân tích đồ thị và tiến hóa/dashboard; mức độ xác minh triển khai phụ thuộc từng lượt chạy |

**Toàn cảnh pipeline**

~~~text
AMiner V10 raw JSONL
        |
        v
Python streaming parser + normalizer
        |
        v
Chỉ mục SQLite phân giải tham chiếu
        |
        v
JSONL chuẩn (Data Contract v1.0.0)
        |
        v
PySpark preflight + kiểm định đồ thị
        |
        v
Hiện thực hóa đồ thị trên Hadoop FileSystem / HDFS
        |
        v
Lượt chạy bất biến + manifest + báo cáo
        |
        v
Graph analytics → Bảng tiến hóa / dashboard
~~~

**Ngữ nghĩa đồ thị:** mỗi cạnh hướng từ bài báo đi trích dẫn tới bài báo được trích dẫn.

~~~text
citing_paper_id  ─────>  cited_paper_id
     Bài báo A               Bài báo B
~~~

## Cách hệ thống hoạt động

Phần triển khai cốt lõi gồm hai giai đoạn xử lý chính (trước tầng phân tích và tiến hóa).

### 1. Kỹ thuật dữ liệu (Data Engineering)

Điểm vào: `scripts/prepare_graph_data.py`

- Đọc tệp JSONL AMiner theo luồng (streaming), không nạp toàn bộ bộ dữ liệu vào RAM.
- Chuẩn hóa siêu dữ liệu bài báo theo Data Contract v1.0.0.
- Dùng SQLite làm chỉ mục trên đĩa để tra cứu bài báo/tham chiếu và phát hiện trùng lặp.
- Sinh bản ghi bài báo chuẩn (`papers_clean.jsonl`) và cạnh trích dẫn nội bộ (`citation_edges_internal.jsonl`).
- Lưu giữ bản ghi lỗi cú pháp, trùng lặp xung đột và mục tham chiếu không hợp lệ vào vùng cách ly (`quarantine/`).
- Tách riêng các đích tham chiếu chưa phân giải (`reference_targets_unresolved.jsonl`) để đối soát.
- Xuất báo cáo chất lượng dữ liệu, checksum SHA-256, số lượng bản ghi và tệp `manifest.json`.

### 2. Xây dựng đồ thị (Graph Construction)

Điểm vào: `python -m scripts.graph.pipeline`

- Phân giải danh sách tệp đầu vào từ manifest bàn giao chuẩn.
- Kiểm tra danh tính đầu vào, kích thước byte, checksum SHA-256, số lượng bản ghi, schema và mã hóa ký tự (UTF-8, LF).
- Dùng schema Spark tường minh để đọc nút và cạnh.
- Kiểm định tính duy nhất của nút, tính hợp lệ của hai đầu mút, cạnh trùng lặp, vòng lặp tự thân (self-loop) và các bất biến đồ thị.
- Ghi dữ liệu đồ thị và báo cáo theo vòng đời `_staging/` → `runs/` (công bố bất biến) hoặc `failed/`.
- Gán `run_id` duy nhất và bảo toàn báo cáo chẩn đoán cho các lượt chạy thất bại hoặc bị chặn.

Các đặc tả có hiệu lực cao nhất là [Data Contract v1.0.0](docs/data/data-contract-v1.md), [Graph Data Contract](docs/graph/graph_data_contract.md) và [Graph Storage Layout](docs/graph/graph_storage_layout.md).

## Khởi chạy nhanh

Hướng dẫn này chuẩn bị môi trường Python phát triển cục bộ và chạy nhóm kiểm thử nhẹ. Bước này **không** cài đặt Hadoop, HDFS, dịch vụ Spark hay Airflow.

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

Chạy nhóm kiểm thử Python thuần:

~~~bash
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py
~~~

Để chạy kiểm thử Spark cục bộ, cài đặt nhóm dependency PySpark của repository và cấu hình Java:

~~~bash
python scripts/setup_env.py --with-spark
java -version
python -c "import pyspark; print(pyspark.__version__)"
~~~

Để xem hướng dẫn cài đặt đầy đủ, chuẩn bị bộ dữ liệu, xử lý dữ liệu và chạy đồ thị trên HDFS, đọc [Hướng dẫn bắt đầu](docs/getting-started.md). Khi gặp lỗi, tham khảo [Hướng dẫn xử lý sự cố](docs/troubleshooting.md).

## Cấu trúc repository

| Đường dẫn | Vai trò |
|---|---|
| [`.github/`](.github/CONFIGURATION.md) | GitHub Actions CI, mẫu PR và cấu hình tự động hóa repository |
| [`data/`](data/README.md) | Siêu dữ liệu bộ dữ liệu, nguồn gốc (provenance), manifest và checksum |
| [`docs/`](docs/README.md) | Trung tâm tài liệu, contract, hướng dẫn cài đặt và runbook vận hành |
| [`ops/ec2/`](docs/cloud/ec2-operations-runbook.md) | Script kiểm tra sức khỏe và xác minh dịch vụ trên máy chủ EC2 dùng chung |
| [`reports/`](reports/README.md) | Quyết định contract, kiểm toán dữ liệu và bằng chứng thực thi |
| [`results/`](results/README.md) | Ảnh chụp kết quả chạy cloud đã chọn lọc và vùng đầu ra runtime bị gitignore (`results/generated/`) |
| [`scripts/`](scripts/README.md) | CLI Python và mã nguồn các tầng data / graph / analytics / evolution |
| [`tests/`](tests/README.md) | Kiểm thử đơn vị, kiểm thử đồ thị/phân tích/tiến hóa và bộ dữ liệu fixture tổng hợp |

Các tệp quan trọng ở thư mục gốc:

| Tệp | Mục đích |
|---|---|
| `README.md` | Giới thiệu 30 giây và điểm vào chính của dự án |
| `CONTRIBUTING.md` | Quy trình tạo nhánh, commit, kiểm thử và mở PR |
| `AGENTS.md` | Quy tắc kỹ thuật và thứ tự nguồn chân lý cho thành viên & AI agent |
| `requirements-test.txt` | Danh sách dependency gọn nhẹ cho kiểm thử Python |
| `requirements-spark.txt` | Nhóm dependency cho kiểm thử PySpark |
| `.gitignore` | Loại trừ bộ dữ liệu runtime, môi trường ảo và đầu ra tự sinh khỏi Git |

Mỗi thư mục chính đều có tệp README cục bộ mô tả trách nhiệm và trạng thái hiện tại.

## Trạng thái triển khai

Bảng này mô tả mã nguồn và báo cáo đang được theo dõi trong repository. Đây **không phải** trạng thái trực tiếp (live) của EC2, HDFS hay hệ thống Airflow bên ngoài.

| Hạng mục | Trạng thái |
|---|---|
| Nguồn gốc bộ dữ liệu (provenance) | Đã lưu manifest và SHA-256 cho gói dữ liệu thô |
| Canonical Data Contract | Data Contract v1.0.0 đã được phê duyệt |
| Kỹ thuật dữ liệu (DE) | Đã triển khai parser streaming, normalizer, chỉ mục SQLite, báo cáo chất lượng và quarantine |
| Dữ liệu bàn giao chuẩn | Báo cáo ghi nhận đã hoàn tất bàn giao v1.0.0; tệp dữ liệu lớn nằm ngoài Git |
| Xây dựng đồ thị (Graph) | Đã triển khai PySpark preflight, kiểm định, hiện thực hóa, quản lý lượt chạy và thống kê đồ thị |
| Kiểm thử tự động | Đã có bộ test Python/PySpark và fixture tổng hợp chạy trên CI |
| Hadoop MapReduce / Java | Đã ngừng sử dụng theo [ADR-0001](docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md); tầng Hadoop chuẩn hóa trên HDFS + YARN + Apache Spark (đã gỡ `pom.xml` và `src/`) |
| Degree / PageRank / xếp hạng / cộng đồng | `scripts/analytics/` triển khai degree, PageRank hội tụ và P1 Label Propagation tùy chọn; xem [schema và runbook](docs/graph/graph_analytics_schema.md) |
| Tiến hóa công nghệ / phân tích xu hướng | Đã có bảng cohort/term/topic trên PySpark và dashboard Python; xem [hướng dẫn chạy](docs/evolution/dashboard_guide.md) và [giới hạn kiểm chứng](reports/evolution/limitations.md) |
| Điều phối bằng Airflow | Chưa có DAG Airflow nào được commit trong repository |

Báo cáo thực thi toàn bộ dữ liệu trước đây ghi nhận **3.079.007 nút** và **25.166.994 cạnh nội bộ** trong môi trường thử nghiệm WSL/Spark/HDFS (xem [Spark Execution Report](reports/graph/spark_execution_report.md)), cùng bản chụp thực thi cloud đã xác minh tại [results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md](results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md). Luôn xem các báo cáo này như bằng chứng gắn với ngữ cảnh lượt chạy cụ thể, không mặc nhiên suy diễn cho trạng thái hạ tầng hiện tại.

## Đóng góp

Mọi đóng góp nên gắn với một GitHub Issue được giao rõ phạm vi và tiêu chí nghiệm thu.

~~~bash
git switch main
git pull --ff-only origin main
git switch -c feat/short-description
~~~

Chạy các kiểm thử liên quan, giữ phạm vi thay đổi gọn gàng, tôn trọng các contract đã phê duyệt và mở Pull Request vào `main`. Sử dụng [mẫu PR](.github/pull_request_template.md) của repository và chỉ báo cáo các lệnh/kết quả kiểm thử thực tế đã quan sát được.

Đọc đầy đủ [Hướng dẫn đóng góp](CONTRIBUTING.md) trước khi gửi PR.

## Tài liệu

Sử dụng [Trung tâm tài liệu](docs/README.md) để tra cứu theo chủ đề hoặc theo câu hỏi cần giải đáp.

| Tôi muốn tìm hiểu... | Bắt đầu từ |
|---|---|
| Nguồn dữ liệu và bằng chứng gói lưu trữ | [Nguồn gốc bộ dữ liệu](docs/data/provenance.md) |
| Schema bài báo chuẩn và ngữ nghĩa trích dẫn | [Data Contract v1.0.0](docs/data/data-contract-v1.md) |
| Quy trình xử lý dữ liệu thô sang dữ liệu chuẩn | [Hướng dẫn sử dụng bộ xử lý](docs/data/processing_usage.md) |
| Nút, cạnh và bất biến của đồ thị | [Graph Data Contract](docs/graph/graph_data_contract.md) |
| Bố cục HDFS và vòng đời lượt chạy | [Graph Storage Layout](docs/graph/graph_storage_layout.md) |
| Cách chạy và tái lập hiện thực hóa đồ thị | [Graph Pipeline Runbook](docs/graph/graph_pipeline_runbook.md) |
| Cài đặt và thực hành end-to-end | [Hướng dẫn bắt đầu](docs/getting-started.md) |
| Các lỗi môi trường và thực thi thường gặp | [Hướng dẫn xử lý sự cố](docs/troubleshooting.md) |
| Những gì thực sự đã được kiểm chứng | [Danh mục báo cáo](reports/README.md) |

## Dữ liệu và khả năng tái lập

Tuyệt đối không commit lên Git các gói dữ liệu thô, tệp JSONL đã giải nén, tập dữ liệu đã xử lý, thông tin xác thực (credentials), khóa SSH, môi trường ảo cục bộ hay đầu ra sinh ra khi chạy.

Repository chỉ lưu mã nguồn, tài liệu, manifest dung lượng nhỏ, checksum, báo cáo và fixture tổng hợp phục vụ kiểm thử. Với mỗi lượt xử lý hoặc dựng đồ thị, luôn bảo toàn source manifest, phiên bản contract, checksum, số lượng bản ghi, mã commit Git (`code_revision`), `run_id` và các báo cáo kiểm định theo đúng contract tương ứng.

Kiểm tra [data/README.md](data/README.md), [Data Contract v1.0.0](docs/data/data-contract-v1.md) và [Graph Storage Layout](docs/graph/graph_storage_layout.md) trước khi thêm hoặc chuyển giao dữ liệu.

---

**Bộ dữ liệu:** AMiner DBLP-Citation-network V10 · **Data Contract:** v1.0.0 · **Chiều trích dẫn:** citing_paper_id → cited_paper_id
