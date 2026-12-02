# Citation Network Analytics

Dự án xây dựng pipeline dữ liệu và phân tích mạng trích dẫn khoa học từ **AMiner DBLP-Citation-network V10**. Mục tiêu là chuẩn hóa metadata bài báo, biểu diễn quan hệ trích dẫn thành directed graph và tạo nền tảng có thể kiểm chứng, tái lập cho các phân tích mạng lưới và nghiên cứu xu hướng công nghệ.

## Pipeline

~~~text
AMiner V10 raw JSONL
       |
       v
Python streaming parser + SQLite index
       |
       v
Canonical data (Data Contract v1.0.0)
  | papers_clean.jsonl
  | citation_edges_internal.jsonl
  | unresolved references + quarantine
       |
       v
PySpark graph pipeline
       |
       v
Preflight + graph validation + HDFS materialization
       |
       v
Run manifest + validation reports + graph statistics
       |
       v
Downstream graph analytics (chưa triển khai đầy đủ)
~~~

Chiều cạnh canonical: **citing_paper_id → cited_paper_id** (bài trích dẫn → bài được trích dẫn).

## Công nghệ

| Thành phần | Công nghệ |
|---|---|
| Data engineering | Python 3.11+, JSONL, SQLite |
| Distributed graph processing | PySpark, Spark, Hadoop FileSystem / HDFS |
| Data interchange | UTF-8 JSONL, manifest, SHA-256 |
| Testing | pytest, synthetic fixtures |
| CI / collaboration | GitHub Actions, Issues, Pull Requests |

## Cấu trúc repository

| Thư mục | Chức năng |
|---|---|
| [.github/](.github/README.md) | GitHub Actions và PR template |
| [data/](data/README.md) | Dataset manifests, checksum và quy ước lưu trữ |
| [docs/](docs/README.md) | Data / graph contracts và runbooks |
| [reports/](reports/README.md) | Báo cáo kiểm toán và kết quả thực thi |
| [results/](results/README.md) | Kết quả chạy và hình ảnh sinh ra |
| [scripts/](scripts/README.md) | CLI và implementation Python hiện tại |
| [src/](src/README.md) | Placeholder cho Hadoop / Java implementation |
| [tests/](tests/README.md) | Unit tests, graph tests và fixtures |

Các thư mục con có README riêng nêu rõ chức năng và trạng thái.

## Trạng thái triển khai

Đây là trạng thái của **mã và tài liệu được theo dõi trong repository**, không phải trạng thái realtime của EC2/HDFS.

| Hạng mục | Trạng thái |
|---|---|
| Dataset provenance | Có manifest và SHA-256 của raw archive |
| Data contract | v1.0.0 được ghi nhận là đã phê duyệt |
| Data engineering | Có streaming parser, normalizer, SQLite index, quality reports và quarantine |
| Canonical data handoff | Báo cáo ghi nhận handoff v1.0.0 đã hoàn thành; dữ liệu lớn không commit vào Git |
| Graph construction | Có PySpark pipeline, validation, run management và graph statistics |
| Hadoop MapReduce | Chưa có implementation trong source tree |
| Degree / PageRank / ranking / evolution analytics | Chưa có implementation trong các module hiện tại |
| Airflow | Chưa có DAG được commit trong repository |
| Java application | src/ chỉ có placeholder; pom.xml rỗng, lựa chọn kiến trúc còn chờ Project Lead |

Báo cáo graph ghi nhận một lượt kiểm chứng trên WSL với Spark và HDFS thử nghiệm: **3.079.007 nodes** và **25.166.994 internal edges**. Đây là bằng chứng của các run được ghi trong [Spark execution report](reports/graph/spark_execution_report.md), không phải chứng nhận cho AWS cluster hiện tại. CI có Python tests và PySpark tests trên synthetic fixtures; xem [.github/workflows/ci.yml](.github/workflows/ci.yml).

## Bắt đầu

Yêu cầu cơ bản: Python 3.11+ và Git. Java 17 / PySpark cần thiết cho nhóm Spark tests.

~~~bash
python scripts/setup_env.py --check
python scripts/setup_env.py
python scripts/setup_env.py --with-spark
~~~

Xem [CONTRIBUTING.md](CONTRIBUTING.md), [AGENTS.md](AGENTS.md), [Data Contract v1.0.0](docs/data/data-contract-v1.md), [Graph Data Contract](docs/graph/graph_data_contract.md), [Data processing guide](docs/data/processing_usage.md) và [Graph runbook](docs/graph/graph_pipeline_runbook.md).

## Quy tắc dữ liệu

Không commit raw archive, dữ liệu đã giải nén, processed JSONL dung lượng lớn, credentials, SSH keys hoặc runtime logs. Git chỉ lưu mã nguồn, manifests, checksum, tài liệu và synthetic test fixtures. Kiểm tra [data README](data/README.md) và [.gitignore](.gitignore) trước khi thêm dữ liệu.

**Dataset:** AMiner DBLP-Citation-network V10 · **Canonical data contract:** 1.0.0
