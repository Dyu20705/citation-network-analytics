# Hướng dẫn bắt đầu

[← Trung tâm tài liệu](README.md) · [← README gốc](../README.md)

Hướng dẫn này đưa người đóng góp đi từ bản clone mới đến chạy kiểm thử cục bộ, và khi có sẵn hạ tầng cùng bộ dữ liệu cần thiết, tiến tới xử lý dữ liệu và hiện thực hóa đồ thị.

> **Phạm vi:** script thiết lập chỉ cài đặt các dependency Python. Script không cài đặt Hadoop, HDFS, bản phân phối Spark, dịch vụ cụm hay Airflow. Hãy xem kiểm thử đơn vị cục bộ, kiểm thử tích hợp Spark cục bộ và lượt chạy đồ thị đầy đủ trên HDFS là các cấp độ thực thi khác nhau.

## 1. Chọn cấp độ thiết lập

| Cấp độ | Những việc có thể thực hiện | Yêu cầu |
|---|---|---|
| Phát triển Python | Đọc hiểu các module, chạy unit test xử lý dữ liệu và kiểm thử run-manager / preview đồ thị | Python 3.11+, Git |
| Kiểm thử Spark cục bộ | Chạy kiểm thử schema Spark, kiểm định, thống kê và kiểm thử tích hợp trên dữ liệu fixture tổng hợp | Môi trường Python, JDK 17, bộ gói PySpark của repository |
| Xử lý dữ liệu đầy đủ | Xử lý JSONL thô của AMiner V10 thành đầu ra chuẩn (canonical) | Bộ dữ liệu thô, Python 3.11+, đủ dung lượng đĩa |
| Hiện thực hóa đồ thị | Kiểm định dữ liệu đầu vào chuẩn và công bố lượt chạy đồ thị lên lưu trữ cục bộ/HDFS | Gói bàn giao chuẩn (canonical handoff), runtime Spark/Hadoop tương thích, quyền truy cập filesystem và đủ tài nguyên |

## 2. Yêu cầu tiên quyết

### Bắt buộc cho phát triển

- Git.
- Python 3.11 trở lên.
- pip.
- Dung lượng đĩa cho repository, môi trường ảo và các artifact kiểm thử.

### Bắt buộc cho kiểm thử Spark cục bộ

- JDK khả dụng trong PATH.
- JDK 17 là cấu hình chuẩn (baseline) trên CI.
- Gói PySpark được cài từ requirements-spark.txt.

### Bắt buộc cho chạy đồ thị đầy đủ

- Một gói bàn giao dữ liệu đã xử lý chuẩn kèm manifest.
- Runtime Spark tương thích với môi trường Python, Java và Hadoop.
- Cấu hình Hadoop cho filesystem đích.
- Quyền đọc đối với tệp nguồn và quyền ghi đối với thư mục gốc đầu ra đồ thị.
- Đủ dung lượng đĩa cục bộ/dùng chung, dung lượng HDFS, bộ nhớ và năng lực xử lý tương ứng với kích thước đầu vào.

Workflow CI được theo dõi trong Git sử dụng Python 3.11 và Java 17 cho job PySpark. Báo cáo lượt chạy đồ thị đầy đủ lịch sử mô tả một môi trường WSL riêng biệt dùng Spark 4.3.0. Không giả định đây là cùng một cấu hình runtime. Xem [Báo cáo thực thi Spark](../reports/graph/spark_execution_report.md).

## 3. Clone Repository

SSH:

~~~bash
git clone git@github.com:Dyu20705/citation-network-analytics.git
cd citation-network-analytics
~~~

HTTPS:

~~~bash
git clone https://github.com/Dyu20705/citation-network-analytics.git
cd citation-network-analytics
~~~

Repository này ở chế độ riêng tư (private). Tài khoản GitHub dùng để clone bắt buộc phải có quyền truy cập repository.

## 4. Thiết lập môi trường Python

### Khuyến nghị: script thiết lập của repository

~~~bash
python scripts/setup_env.py
~~~

Script sẽ tự tạo .venv khi cần, cài đặt requirements-test.txt và chạy bộ kiểm thử gọn nhẹ.

Kích hoạt môi trường ảo.

**Linux / macOS / WSL**

~~~bash
source .venv/bin/activate
~~~

**Windows PowerShell**

~~~powershell
.\.venv\Scripts\Activate.ps1
~~~

Nếu PowerShell chặn việc kích hoạt, chỉ cho phép chạy script trong phạm vi tiến trình hiện tại:

~~~powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
~~~

### Thiết lập thủ công

**Linux / macOS / WSL**

~~~bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-test.txt
~~~

**Windows PowerShell**

~~~powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements-test.txt
~~~

### Các tùy chọn của script thiết lập

~~~bash
python scripts/setup_env.py --check
python scripts/setup_env.py --skip-tests
python scripts/setup_env.py --no-venv
~~~

| Tùy chọn | Hành vi |
|---|---|
| --check | In thông tin chẩn đoán Python, Java và các gói mà không cài đặt |
| --skip-tests | Cài đặt nhóm dependency đã chọn mà không chạy pytest |
| --no-venv | Cài đặt vào trình thông dịch Python hiện tại thay vì .venv |
| --with-spark | Cài đặt requirements-spark.txt, bao gồm kiểm thử gọn nhẹ và PySpark |

## 5. Kích hoạt kiểm thử Spark cục bộ

Cài đặt nhóm dependency PySpark của repository:

~~~bash
python scripts/setup_env.py --with-spark
~~~

Hoặc cài thủ công sau khi đã kích hoạt .venv:

~~~bash
python -m pip install -r requirements-spark.txt
~~~

Kiểm tra lại môi trường:

~~~bash
java -version
python -c "import pyspark; print(pyspark.__version__)"
python scripts/setup_env.py --check
~~~

Tệp requirements ràng buộc phiên bản gói PySpark dùng cho kiểm thử cục bộ. Không tự ý nâng cấp riêng lẻ PySpark, Spark và Java mà chưa kiểm tra tương thích runtime. Bước này không cài đặt binary Hadoop hay cấu hình HDFS.

## 6. Kiểm chứng Repository

Chạy bộ kiểm thử gọn nhẹ:

~~~bash
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py
~~~

Chạy các kiểm thử liên quan đến Spark sau khi đã cài Java và PySpark:

~~~bash
python -m pytest -v \
  tests/graph/test_validation.py \
  tests/graph/test_stats.py \
  tests/graph/test_pipeline_integration.py
~~~

Chạy toàn bộ bộ kiểm thử khi mọi dependency cần thiết đã được cài đặt:

~~~bash
python -m pytest -v
~~~

Các bài kiểm thử dùng fixture tổng hợp và không yêu cầu toàn bộ bộ dữ liệu AMiner. Vượt qua kiểm thử không đồng nghĩa với việc chứng nhận thông lượng toàn quy mô hay hành vi trên cụm production.

## 7. Tải về và xác minh AMiner V10

Bản thân bộ dữ liệu không được commit lên Git. Repository theo dõi nguồn gốc và checksum của gói lưu trữ thô tại:

- [Nguồn gốc dữ liệu](data/provenance.md)
- [Manifest gói lưu trữ thô](../data/manifests/aminer_dblp_v10_manifest.json)
- [Tệp SHA-256](../data/manifests/aminer_dblp_v10.sha256)

URL nguồn đã ghi nhận:

https://lfs.aminer.cn/lab-datasets/citation/dblp.v10.zip

Kiểm tra điều khoản sử dụng của AMiner trước khi tải về hoặc phân phối lại gói lưu trữ hay dữ liệu phái sinh.

Tạo thư mục lưu dữ liệu thô cục bộ:

~~~bash
mkdir -p data/raw
~~~

Sau khi tải gói lưu trữ về data/raw/dblp.v10.zip, xác minh checksum:

~~~bash
sha256sum data/raw/dblp.v10.zip
cat data/manifests/aminer_dblp_v10.sha256
~~~

Trên Windows PowerShell:

~~~powershell
Get-FileHash data/raw/dblp.v10.zip -Algorithm SHA256
~~~

Kiểm tra nội dung và giải nén:

~~~bash
unzip -l data/raw/dblp.v10.zip
mkdir -p data/raw/dblp.v10
unzip -q data/raw/dblp.v10.zip -d data/raw/dblp.v10
find data/raw -type f -name 'dblp-ref-*.json' -print
~~~

Cấu trúc thư mục sau giải nén có thể khác nhau. Hãy dùng đúng thư mục thực sự chứa các tệp dblp-ref-*.json làm thư mục đầu vào. Không giả định mọi máy đều có cùng đường dẫn sau giải nén.

## 8. Chạy Pipeline xử lý dữ liệu

Điểm vào triển khai: [scripts/prepare_graph_data.py](../scripts/prepare_graph_data.py).

Ví dụ dưới đây giả định các tệp JSONL thô nằm trong data/raw/dblp.v10/dblp-ref/. Hãy thay đường dẫn đầu vào nếu gói lưu trữ của bạn giải nén theo bố cục khác.

Chọn một **thư mục đầu ra mới, có đánh phiên bản**. Tuyệt đối không dùng lại thư mục chuẩn (canonical) sẵn có cho lượt chạy thử nghiệm.

~~~bash
python scripts/prepare_graph_data.py \
  --input-dir data/raw/dblp.v10/dblp-ref \
  --output-dir data/processed/aminer_dblp_v10/local-run-01 \
  --contract-direction paper_to_ref \
  --data-contract-version 1.0.0
~~~

Đường dẫn đầu ra trên chỉ là ví dụ. Hãy chọn một tên duy nhất chưa chứa dữ liệu.

### Các tùy chọn CLI chính

| Tùy chọn | Mục đích |
|---|---|
| --input-dir | Thư mục chứa các tệp dblp-ref-*.json |
| --input-files | Danh sách tệp đầu vào tường minh; có độ ưu tiên cao hơn --input-dir |
| --output-dir | Thư mục đích bắt buộc |
| --overwrite | Cho phép ghi đè tường minh lên thư mục đầu ra không rỗng; tránh dùng với dữ liệu chuẩn |
| --progress-interval | Ghi log tiến độ sau mỗi N dòng vật lý; mặc định 100,000 |
| --temp-dir | Thư mục chứa chỉ mục SQLite tạm thời |
| --contract-direction paper_to_ref | Dùng chiều trích dẫn đã phê duyệt citing_paper_id → cited_paper_id |
| --data-contract-version 1.0.0 | Ghi nhận phiên bản contract đã phê duyệt |

### Xác minh đầu ra

Kiểm tra tối thiểu các tệp sau:

- manifest.json: trạng thái xử lý, phiên bản contract, chiều trích dẫn, định danh đầu vào/đầu ra, checksum và các bộ đếm.
- reports/data_quality/quality_summary.json: các chỉ số chất lượng dữ liệu và kết quả kiểm tra bất biến.
- reports/reference_direction_evidence.json: bằng chứng xác thực chiều trích dẫn.
- quarantine/: các bản ghi bài báo sai định dạng/xung đột và các mục tham chiếu không hợp lệ.
- README_HANDOFF.md: ghi chú bàn giao dễ đọc cho người dùng (khi đầu ra chuẩn có hướng được sinh ra).

Để sử dụng chuẩn ở các tầng hạ lưu, bắt buộc phải có processing_status là SUCCESS, data_contract_version là 1.0.0, reference_direction_status là RESOLVED và invariants_check.all_passed là true. Tuân thủ tài liệu chính thức [Data Contract v1.0.0](data/data-contract-v1.md) và [Hướng dẫn xử lý dữ liệu](data/processing_usage.md).

## 9. Chạy Pipeline đồ thị

Điểm vào triển khai: python -m scripts.graph.pipeline.

Quá trình dựng đồ thị bắt buộc phải tiêu thụ gói bàn giao chuẩn đã phê duyệt thông qua manifest của nó. Repository ghi nhận rằng gói bàn giao chuẩn v1.0.0 được tạo tại vị trí runtime data/processed/aminer_dblp_v10/v2/. Thư mục dữ liệu này không được lưu trong Git; hãy lấy từ kho lưu trữ đã phê duyệt của nhóm và xác minh manifest cùng checksum trước khi chạy.

Trước khi thực thi:

1. Xác nhận manifest khai báo Data Contract v1.0.0 đã phê duyệt.
2. Xác nhận processing_status là SUCCESS và reference_direction_status là RESOLVED.
3. Xác nhận các tệp nút, cạnh và tham chiếu chưa phân giải được khai báo đều tồn tại và khớp với manifest.
4. Cấu hình môi trường Spark/Hadoop và quyền trên HDFS.
5. Chọn thư mục gốc đầu ra không chồng lấn với thư mục gốc đầu vào.
6. Tạo một run ID mới cho lượt thực thi này.

Ví dụ dựa trên [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md):

~~~bash
set -o pipefail
V2="$PWD/data/processed/aminer_dblp_v10/v2"
HDFS_URI=$(hdfs getconf -confKey fs.defaultFS)
GRAPH="${HDFS_URI%/}/tmp/citation-network/graph/v1"
RUN_ID=$(python3 -c 'from scripts.graph.run_manager import new_run_id; print(new_run_id())')

python3 -m scripts.graph.pipeline \
  --source-manifest "file://$V2/manifest.json" \
  --output-root "$GRAPH" \
  --run-id "$RUN_ID" \
  --data-contract-version 1.0.0 \
  --target-part-mib 128
~~~

Lệnh này giả định HDFS đã được cấu hình sẵn và có thể truy cập. Lệnh không tự khởi động HDFS hay cấp phát các dịch vụ Spark.

### Kiểm tra lượt chạy đã công bố

~~~bash
RUN="$GRAPH/runs/run_id=$RUN_ID"

hdfs dfs -ls "$RUN"
hdfs dfs -cat "$RUN/reports/input_validation.json"
hdfs dfs -cat "$RUN/reports/graph_validation.json"
hdfs dfs -cat "$RUN/reports/graph_stats.json"
hdfs dfs -cat "$RUN/manifest/graph_manifest.json"
~~~

Một lượt chạy thất bại hoặc bị chặn sẽ được lưu giữ trong khu vực failed kèm theo tệp chẩn đoán. Một manifest chẩn đoán nằm trong failed không có nghĩa là đồ thị đã được công bố thành công. Luôn dùng một run ID mới cho mỗi lần chạy lại.

Xem [Hướng dẫn dựng đồ thị](graph/graph_construction_guide.md), [Graph Storage Layout](graph/graph_storage_layout.md) và [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md) để biết quy trình theo từng môi trường cụ thể.

## 10. Các sự cố thiết lập thường gặp

Để xem chẩn đoán chi tiết, câu lệnh kiểm tra và hướng dẫn khôi phục, sử dụng [Hướng dẫn xử lý sự cố](troubleshooting.md).

Các lệnh kiểm tra nhanh ban đầu:

~~~bash
python --version
python scripts/setup_env.py --check
java -version
python -c "import pyspark; print(pyspark.__version__)"
hdfs getconf -confKey fs.defaultFS
hdfs dfs -ls /
~~~

## 11. Nên đọc gì tiếp theo

- [Trung tâm tài liệu](README.md): chọn lộ trình đọc theo vai trò hoặc câu hỏi.
- [Data Contract v1.0.0](data/data-contract-v1.md): ngữ nghĩa trường dữ liệu chuẩn và chiều trích dẫn.
- [Graph Data Contract](graph/graph_data_contract.md): schema nút/cạnh và các bất biến đồ thị.
- [Graph Storage Layout](graph/graph_storage_layout.md): cấu trúc staging, lượt chạy thành công và lượt chạy thất bại.
- [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md): chạy, kiểm tra, đối chiếu và khôi phục các lượt chạy đồ thị.
- [Hướng dẫn đóng góp](../CONTRIBUTING.md): yêu cầu về nhánh, commit, kiểm thử và pull request.
