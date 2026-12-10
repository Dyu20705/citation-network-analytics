# Sổ tay Pipeline End-to-End cho 5 Thành viên trên EC2 Dùng chung

> **Phạm vi:** Vận hành các giai đoạn hiện đã triển khai của Citation Network Analytics trên môi trường phát triển EC2 đơn nút dùng chung. Đây là luồng phát triển ở quy mô tập mẫu (sample-scale), không phải triển khai production hay cụm sẵn sàng cao (HA).

**Tài liệu liên quan:** [Môi trường EC2 dùng chung](shared-ec2-development-environment.md) · [Vận hành EC2](ec2-operations-runbook.md) · [Báo cáo năng lực tài nguyên](resource-capacity-report.md) · [Hướng dẫn xử lý dữ liệu](../data/processing_usage.md) · [Pipeline đồ thị](../graph/graph_pipeline_runbook.md) · [Phân tích đồ thị](../graph/graph_analytics_schema.md) · [Tiến hóa và dashboard](../evolution/dashboard_guide.md)

## 1. Mức độ sẵn sàng và các giới hạn

PR #48 đã kiểm chứng nền tảng dùng chung và các tài khoản Linux của thành viên phát triển, nhưng các cổng chặn sau vẫn còn tồn tại:

| Cổng kiểm soát | Bằng chứng hiện tại | Hệ quả vận hành |
|---|---|---|
| Onboarding IAM/SSM của từng thành viên | **Bị chặn:** đợt kiểm toán ngày 2026-12-03 ghi nhận cả năm tài khoản IAM đều chưa đăng ký thiết bị MFA nào | Mỗi thành viên phải tự đăng ký thiết bị MFA và xác minh phiên SSM Run As tương tác |
| Các dịch vụ nền tảng | **Đã xác minh:** cả chín dịch vụ `systemd` bắt buộc tự phục hồi sau reboot; host healthcheck đạt | HDFS, YARN, Spark History Server, PostgreSQL và Airflow đã được cài đặt và quản lý bởi `systemd` |
| Năm tài khoản Linux | **Đã xác minh:** các kiểm tra tài khoản, workspace, HDFS, Spark và Airflow đều đạt | Danh tính Linux đã tồn tại; điều này không đồng nghĩa đã kiểm chứng đăng nhập IAM của người dùng thật hay các phiên SSM đồng thời |
| Chạy toàn bộ AMiner V10 trên EBS hiện tại | **Bị chặn:** ổ đĩa gốc 30 GiB, còn trống khoảng 21 GiB; chưa thực hiện giải nén/xử lý toàn bộ bộ dữ liệu | Không tải lên, giải nén hoặc xử lý toàn bộ tệp lưu trữ trên ổ đĩa này |
| Airflow DAG ở mức ứng dụng | **Chưa triển khai trong repository** | Smoke DAG hiện tại của nền tảng không phải pipeline nghiên cứu. Chạy tuần tự từng giai đoạn ứng dụng qua các CLI bên dưới cho tới khi có DAG dự án đã được review |

Báo cáo năng lực tài nguyên ước tính rằng tệp nén gốc, dữ liệu JSONL đã giải nén, đầu ra chuẩn hóa, bản sao HDFS và dữ liệu làm việc của Spark vượt quá ngân sách của ổ đĩa gốc hiện tại. HDFS DataNode lưu dữ liệu ngay trên chính host EC2 này, vì vậy sao chép thư mục bàn giao cục bộ lên HDFS cũng tiêu thụ cùng dung lượng EBS đó. Báo cáo khuyến nghị giữ tổng tải mẫu phát triển (cục bộ + HDFS) dưới khoảng 1–2 GiB. Hãy bắt đầu với một mẫu nhỏ có đo đạc rõ ràng (ví dụ 10k–100k bài báo); không giả định rằng số bản ghi này tự động đảm bảo một dung lượng byte cụ thể.

**Mục tiêu hiện tại:** hoàn thành một lượt chạy mẫu có khả năng tái lập xuyên suốt mọi giai đoạn ứng dụng đã triển khai, đồng thời lưu lại đầy đủ manifest và bằng chứng kiểm định. Một lượt chạy cloud trên toàn bộ bộ dữ liệu đòi hỏi phương án lưu trữ riêng được phê duyệt rõ ràng cùng đánh giá năng lực mới.

## 2. Kiến trúc pipeline và vị trí lưu trữ

Luồng ứng dụng đã triển khai như sau:

~~~text
AMiner raw JSONL
    |
    v
Bảo: Bộ xử lý streaming Python + chỉ mục tham chiếu SQLite
    |
    v
Thư mục bàn giao chuẩn hóa cục bộ + manifest.json
    |
    | Sao chép toàn bộ thư mục bàn giao, giữ nguyên tên tệp và manifest
    v
HDFS /cna/processed/<handoff-id>/
    |
    v
Hiếu: Kiểm định & hiện thực hóa đồ thị PySpark trên YARN
    |
    v
HDFS /cna/graph/v1/runs/run_id=<graph-run-id>/
    |   manifest/graph_manifest.json
    v
Tuân: Tính bậc nút (Degree) + PageRank + so sánh mức độ ảnh hưởng trên YARN
    |
    v
HDFS /cna/analytics/ (bao gồm latest.json)
    |
    v
Phong: Tiến hóa theo năm + xu hướng thuật ngữ/chủ đề trên YARN
    |
    v
HDFS /cna/evolution/ (bao gồm latest.json)
    |
    v
Kiểm tra sẵn sàng dashboard + giao diện nội bộ trên cổng 8090
~~~

Sử dụng các đường dẫn sau trên môi trường EC2 này:

| Mục đích | Đường dẫn |
|---|---|
| Đầu vào mẫu thô dùng chung | /opt/cna/shared/data/raw/<dataset-id>/ |
| Thư mục bàn giao chuẩn hóa cục bộ | /opt/cna/shared/data/processed/<handoff-id>/ |
| Thư mục bàn giao chuẩn hóa trên HDFS | /cna/processed/<handoff-id>/ |
| Các lượt chạy đồ thị đã công bố | /cna/graph/v1/runs/run_id=<graph-run-id>/ |
| Đầu ra phân tích đồ thị | /cna/analytics/ |
| Đầu ra tiến hóa | /cna/evolution/ |
| Báo cáo thực thi cục bộ dùng chung | /opt/cna/shared/reports/<stage>/<run-id>/ |

Tài liệu thiết kế lưu trữ đồ thị trước đây có nêu `/project/citation-network/v10/...` như một đường dẫn gốc minh họa ban đầu. Trên môi trường EC2 này, hãy truyền tường minh `/cna/graph/v1` qua `--output-root`; không phụ thuộc vào giá trị mặc định cũ của graph CLI.

### Chuỗi bàn giao manifest

Mỗi giai đoạn tiêu thụ một tệp manifest khác nhau. Truyền sai manifest là lỗi pipeline.

| Bên tạo (Producer) | Đầu vào bên nhận (Consumer) | Quan hệ bắt buộc |
|---|---|---|
| Bảo / bộ xử lý dữ liệu | manifest.json | Data Contract 1.0.0, trạng thái xử lý `SUCCESS`, chiều trích dẫn đã phân giải `citing_paper_id -> cited_paper_id` |
| Hiếu / pipeline đồ thị | manifest/graph_manifest.json | Kiểm định đồ thị `SUCCESS` hoặc `PASS_WITH_WARNINGS`; ghim chặt gói bàn giao dữ liệu và lượt chạy đồ thị |
| Tuân / phân tích đồ thị | latest.json | `source_run_id` phải khớp với `run_id` của graph manifest; khai báo `paper_metrics_path`, `output_format` và trạng thái hội tụ PageRank |
| Phong / tiến hóa | latest.json cùng với evolution_manifest.json | Evolution manifest ghim cùng lượt chạy đồ thị và lượt chạy phân tích |

Manifest checksum của tệp lưu trữ gốc nằm trong `data/manifests/` không phải gói bàn giao DE đã xử lý. Giai đoạn đồ thị tiêu thụ tệp `manifest.json` do bộ xử lý dữ liệu sinh ra.

## 3. Trách nhiệm nhóm và quyền bàn giao

| Thành viên | Trách nhiệm trong luồng cloud này | Đầu ra bàn giao bắt buộc |
|---|---|---|
| **Duy** | Project Lead, vận hành EC2/Airflow, điều phối lượt chạy, triển khai có review và nghiệm thu end-to-end | Một phiên bản Git đã review, các run ID và đường dẫn manifest, triển khai DAG có kiểm soát và biên bản chạy cuối cùng |
| **Bảo** | Nguồn gốc/kiểm kê dữ liệu thô, rà soát chất lượng, xử lý chuẩn hóa và bàn giao DE | Gói bàn giao chuẩn hóa bất biến trên HDFS, `manifest.json`, tóm tắt chất lượng, số đếm và checksum |
| **Hiếu** | Xây dựng đồ thị, kiểm tra tiền điều kiện nguồn, kiểm định đồ thị và công bố đồ thị lên HDFS | `graph_manifest.json` đã ghim, báo cáo kiểm định và thống kê đồ thị |
| **Tuân** | Các chỉ số đồ thị P0: in-degree, out-degree, tổng bậc, nút cô lập, PageRank và so sánh xếp hạng | `latest.json` của analytics, đường dẫn `paper_metrics`, báo cáo phân bố bậc/xếp hạng và trạng thái hội tụ |
| **Phong** | Tiến hóa theo năm xuất bản, xu hướng thuật ngữ/chủ đề, xếp hạng chuẩn hóa theo năm và dashboard | `latest.json` của evolution, `evolution_manifest.json`, độ phủ dữ liệu và bằng chứng kiểm tra dashboard |

**Quy tắc bàn giao:** bên tạo công bố một lượt chạy bất biến và cung cấp cho người phụ trách bước kế tiếp chính xác đường dẫn manifest, run ID cùng bằng chứng kiểm định. Bên nhận phải xác minh gói bàn giao trước khi bắt đầu. Thông báo “job đã chạy xong” mà không kèm manifest và run ID không phải là bàn giao hợp lệ. Không dùng con trỏ `latest` có thể thay đổi làm bản ghi duy nhất cho buổi demo; hãy lưu lại nội dung JSON của nó và run ID mà nó trỏ tới.

Một ghi chú lưu trữ đồ thị cũ có mô tả kế hoạch phân công MapReduce cho Tuân. Đối với luồng làm việc trên EC2 dùng chung này, hãy tuân theo phân công vai trò ở trên: Tuân phụ trách chỉ số đồ thị/PageRank, còn Phong phụ trách tiến hóa/dashboard. Phân công vận hành này không làm thay đổi bất kỳ ngữ nghĩa dữ liệu hay đồ thị đã được phê duyệt nào.

## 4. Onboarding một lần cho thành viên phát triển

Hoàn tất [Môi trường Phát triển EC2 Dùng chung](shared-ec2-development-environment.md) trước tiên.

1. Mỗi thành viên tự đăng ký thiết bị MFA của mình. Đợt kiểm toán PR #48 ghi nhận 0/5 tài khoản đã đăng ký; đây vẫn là thao tác thủ công của từng người.
2. Mỗi thành viên xác thực AWS CLI có MFA trên máy trạm của mình và kiểm chứng danh tính caller.
3. Mở phiên SSM Run As tương tác từ máy trạm:

~~~bash
aws ssm start-session \
  --region ap-southeast-1 \
  --target <EC2_INSTANCE_ID>
~~~

4. Trong shell EC2, kiểm chứng tài khoản và nền tảng dùng chung:

~~~bash
whoami
id
umask
/opt/cna/scripts/cna-healthcheck
~~~

5. Clone repository riêng tư vào workspace cá nhân bằng thông tin xác thực GitHub của riêng bạn. Không đặt khóa SSH, PAT hoặc mật khẩu dưới `/opt/cna/shared`.

Để có một lượt chạy nhóm tái lập được, cả năm thành viên phải dùng cùng một Git commit đã được review. Từ thư mục checkout đã chọn, ghi nhận lại:

~~~bash
git rev-parse HEAD
git status --short
~~~

Working tree phải sạch. Không chạy các giai đoạn khác nhau từ các phiên bản chưa được review khác nhau. Profile đăng nhập đã cung cấp sẵn môi trường Python 3.11 dùng chung, Java, Hadoop và Spark. Không tạo thêm virtual environment mới, không cài thêm bản phân phối Spark khác và không tự tay khởi chạy các dịch vụ Hadoop/Airflow.

## 5. Chạy tuần tự pipeline ứng dụng

Chạy các giai đoạn dưới đây từ thư mục gốc repository trong workspace của thành viên trên phiên bản đã review thống nhất. Trước mỗi giai đoạn Spark, hãy kiểm tra các ứng dụng YARN đang hoạt động. Máy ảo EC2 có 2 vCPU và được cấu hình chủ đích chỉ cho phép tối đa một ứng dụng Spark hoạt động tại một thời điểm. Không chạy đồng thời các job đồ thị, phân tích và tiến hóa.

### Giai đoạn A — Bảo: chuẩn bị dữ liệu chuẩn hóa

Bộ xử lý hiện tại đọc tệp đầu vào cục bộ và xuất ra thư mục đầu ra cục bộ; nó chưa ghi trực tiếp lên HDFS. Sau khi rà soát xong, sao chép toàn bộ thư mục bàn giao lên HDFS.

PR này không cấp phát một S3 bucket riêng hay dịch vụ tải lên hàng loạt độc lập. Hãy xác nhận rằng các tệp mẫu đã thống nhất đã được đặt sẵn dưới đường dẫn dữ liệu thô dùng chung trước khi chạy bộ xử lý.

**Ghi chú về Kafka:** Kafka không nằm trong nền tảng EC2 tiêu chuẩn hiện tại. Luồng đẩy trực tiếp từ tệp/micro-batch lên HDFS vẫn là đường dẫn P0. Bộ producer/consumer và HDFS sink tùy chọn dùng Kafka của Bảo được theo dõi riêng tại [ING-02 #49](https://github.com/Dyu20705/citation-network-analytics/issues/49). Không cài đặt hay chạy broker trên host dùng chung cho tới khi đáp ứng ngân sách tài nguyên và cổng phê duyệt của Duy trong #49. Kafka không phải điều kiện tiên quyết của sổ tay pipeline này.

~~~bash
RAW_DIR="/opt/cna/shared/data/raw/aminer-v10-sample"
HANDOFF_ID="aminer-v10-sample-20261203-01"
LOCAL_HANDOFF="/opt/cna/shared/data/processed/$HANDOFF_ID"

test -d "$RAW_DIR"
test ! -e "$LOCAL_HANDOFF"
mkdir -p /opt/cna/shared/data/processed

python scripts/prepare_graph_data.py \
  --input-dir "$RAW_DIR" \
  --output-dir "$LOCAL_HANDOFF" \
  --contract-direction paper_to_ref \
  --data-contract-version 1.0.0 \
  --progress-interval 10000
~~~

Dùng một `HANDOFF_ID` và thư mục đầu ra mới cho mỗi lần chạy thử. Không sử dụng `--overwrite` cho gói bàn giao chuẩn hóa.

Kiểm tra manifest và báo cáo chất lượng:

~~~bash
python -m json.tool "$LOCAL_HANDOFF/manifest.json" | less
python -m json.tool \
  "$LOCAL_HANDOFF/reports/data_quality/quality_summary.json" | less
ls -lh "$LOCAL_HANDOFF"
~~~

Bảo phải xác nhận:

- `processing_status` là `SUCCESS`.
- `data_contract_version` là `1.0.0`.
- `reference_direction_status` là `RESOLVED`.
- `reference_direction_convention` là `citing_paper_id -> cited_paper_id`.
- Manifest khai báo đầy đủ `papers_clean.jsonl`, `citation_edges_internal.jsonl` và `reference_targets_unresolved.jsonl`, kèm số lượng bản ghi, kích thước byte và giá trị SHA-256.
- Đã rà soát báo cáo tóm tắt chất lượng và số lượng bản ghi cách ly (`quarantine`). Không âm thầm loại bỏ bản ghi lỗi hoặc biến tham chiếu chưa phân giải thành cạnh đồ thị nội bộ.

Công bố toàn bộ thư mục đầu ra mà không đổi tên tệp hay chỉnh sửa manifest:

~~~bash
HANDOFF_PARENT="/cna/processed"

hdfs dfs -mkdir -p "$HANDOFF_PARENT"
if hdfs dfs -test -e "$HANDOFF_PARENT/$HANDOFF_ID"; then
  echo "HDFS handoff already exists; choose a new HANDOFF_ID." >&2
  exit 1
fi

hdfs dfs -put -p "$LOCAL_HANDOFF" "$HANDOFF_PARENT/"
hdfs dfs -ls "$HANDOFF_PARENT/$HANDOFF_ID"
hdfs dfs -cat "$HANDOFF_PARENT/$HANDOFF_ID/manifest.json"
~~~

Trình kiểm định đồ thị phân giải tên tệp chuẩn hóa theo đường dẫn tương đối so với thư mục chứa manifest trên HDFS và đối chiếu checksum nội dung, kích thước byte cùng số lượng bản ghi. Phải giữ nguyên toàn bộ cấu trúc thư mục để các đường dẫn tương đối đó còn hợp lệ.

**Bàn giao Bảo → Hiếu:** cung cấp chính xác đường dẫn manifest sau:

~~~text
hdfs://localhost:9000/cna/processed/<handoff-id>/manifest.json
~~~

Đồng thời cung cấp `HANDOFF_ID`, phiên bản Data Contract, số lượng bài báo/cạnh, báo cáo tóm tắt chất lượng và các cảnh báo đã biết.

### Giai đoạn B — Hiếu: kiểm định và công bố đồ thị trích dẫn

Lấy source manifest từ gói bàn giao HDFS của Bảo. Đường dẫn gốc đầu ra bên dưới khớp với không gian tên đã cấp phát trên EC2.

~~~bash
HDFS_URI="$(hdfs getconf -confKey fs.defaultFS)"
HANDOFF_ID="aminer-v10-sample-20261203-01"
HANDOFF_MANIFEST="$HDFS_URI/cna/processed/$HANDOFF_ID/manifest.json"
GRAPH_ROOT="$HDFS_URI/cna/graph/v1"
GRAPH_RUN_ID="$(python -c 'from scripts.graph.run_manager import new_run_id; print(new_run_id())')"

mkdir -p /opt/cna/shared/reports/graph
set -o pipefail

python -m scripts.graph.pipeline \
  --source-manifest "$HANDOFF_MANIFEST" \
  --output-root "$GRAPH_ROOT" \
  --run-id "$GRAPH_RUN_ID" \
  --data-contract-version 1.0.0 \
  --target-part-mib 128 \
  2>&1 | tee "/opt/cna/shared/reports/graph/$GRAPH_RUN_ID.log"
~~~

Sau khi nhận mã thoát `0`, kiểm tra lượt chạy đồ thị đã công bố:

~~~bash
GRAPH_MANIFEST="$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/manifest/graph_manifest.json"

hdfs dfs -test -e "$GRAPH_MANIFEST"
hdfs dfs -cat "$GRAPH_MANIFEST"
hdfs dfs -cat "$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/reports/graph_validation.json"
hdfs dfs -cat "$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/reports/graph_stats.json"
~~~

Hiếu phải xác nhận:

- Trạng thái kiểm định đồ thị là `SUCCESS` hoặc `PASS_WITH_WARNINGS`.
- Data Contract `1.0.0` và chiều trích dẫn `citing_paper_id -> cited_paper_id` được bảo toàn.
- Số nút/cạnh của đồ thị khớp với gói bàn giao nguồn và báo cáo kiểm định.
- Đã ghi nhận đường dẫn graph manifest đã công bố cùng `GRAPH_RUN_ID` và bàn giao cho Tuân.

Mã thoát tiến trình đồ thị là `1` biểu thị lỗi thực thi, `2` biểu thị kiểm định thất bại và `3` biểu thị điều kiện chặn hoặc xung đột run ID. Kiểm tra `failed/run_id=.../failure.json` và các báo cáo tương ứng. Không tái sử dụng run ID thất bại hoặc ghi đè lượt chạy thành công.

### Giai đoạn C — Tuân: tính chỉ số đồ thị và PageRank

Chạy P0 trước tiên: các chỉ số bậc nút, phát hiện nút cô lập, PageRank và so sánh số trích dẫn nguồn (`n_citation_source`), in-degree và PageRank. Label Propagation là P1 tùy chọn và không được phép chặn P0.

~~~bash
HDFS_URI="$(hdfs getconf -confKey fs.defaultFS)"
GRAPH_ROOT="$HDFS_URI/cna/graph/v1"
GRAPH_RUN_ID="<graph-run-id-from-stage-B>"
GRAPH_MANIFEST="$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/manifest/graph_manifest.json"
ANALYTICS_ROOT="$HDFS_URI/cna/analytics"
ANALYTICS_REPORTS="/opt/cna/shared/reports/analytics/$GRAPH_RUN_ID"

mkdir -p "$ANALYTICS_REPORTS"

python -m scripts.analytics.pipeline \
  --master yarn \
  --manifest "$GRAPH_MANIFEST" \
  --output-root "$ANALYTICS_ROOT" \
  --reports-dir "$ANALYTICS_REPORTS" \
  --output-format parquet \
  --driver-memory 1g \
  --shuffle-partitions 4
~~~

Cấu hình driver 1 GiB và 4 phân vùng shuffle là **thông số thí điểm** thận trọng, không phải cấu hình đã benchmark cho toàn bộ bộ dữ liệu. Hãy kiểm chứng chúng trên tập mẫu đã thống nhất trước khi cân nhắc tải lớn hơn. Không thêm `--run-p1-lpa` cho tới khi P0 hoàn tất và đã xác nhận đủ dư địa tài nguyên.

Kiểm tra con trỏ analytics và các báo cáo:

~~~bash
ANALYTICS_LATEST="$ANALYTICS_ROOT/latest.json"

hdfs dfs -cat "$ANALYTICS_LATEST"
cat "$ANALYTICS_REPORTS/degree_distribution.json"
less "$ANALYTICS_REPORTS/ranking_comparison.md"
less "$ANALYTICS_REPORTS/analytics_execution_report.md"
~~~

Tuân phải xác nhận:

- `paper_metrics` có đúng một dòng cho mỗi nút đồ thị; số dòng bằng đúng số nút trong graph manifest.
- Các bất biến bậc nút đạt: `sum(in_degree)` và `sum(out_degree)` đều khớp với số cạnh có hướng hợp lệ.
- `n_citation_source` được giữ tách biệt với `in-degree` tự tính toán.
- Trạng thái hội tụ PageRank được ghi nhận rõ ràng. `NOT_CONVERGED` là một cảnh báo, không phải bằng chứng đã hội tụ; không được mô tả các điểm số đó là đã hội tụ hoàn toàn.
- Trường `source_run_id` của con trỏ analytics bằng đúng `GRAPH_RUN_ID`.

**Bàn giao Tuân → Phong:** cung cấp chính xác đường dẫn graph manifest, đường dẫn con trỏ `latest` của analytics, analytics run ID, đường dẫn/định dạng `paper_metrics`, trạng thái hội tụ và các báo cáo. Con trỏ `latest` có thể thay đổi; hãy lưu lại nội dung JSON hiện tại và run ID của nó cho buổi demo.

### Giai đoạn D — Phong: tạo đầu ra tiến hóa và dashboard

Giai đoạn tiến hóa yêu cầu cả graph manifest đã ghim lẫn con trỏ analytics của Tuân. Mã nguồn triển khai sẽ kiểm tra xem con trỏ analytics có tham chiếu tới cùng một lượt chạy đồ thị hay không.

~~~bash
HDFS_URI="$(hdfs getconf -confKey fs.defaultFS)"
GRAPH_ROOT="$HDFS_URI/cna/graph/v1"
GRAPH_RUN_ID="<graph-run-id-from-stage-B>"
GRAPH_MANIFEST="$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/manifest/graph_manifest.json"
ANALYTICS_ROOT="$HDFS_URI/cna/analytics"
ANALYTICS_LATEST="$ANALYTICS_ROOT/latest.json"
EVOLUTION_ROOT="$HDFS_URI/cna/evolution"
EVOLUTION_REPORTS="/opt/cna/shared/reports/evolution/$GRAPH_RUN_ID"

mkdir -p "$EVOLUTION_REPORTS"

EVOLUTION_MANIFEST="$(
  python -m scripts.evolution.pipeline \
    --graph-manifest "$GRAPH_MANIFEST" \
    --analytics-latest "$ANALYTICS_LATEST" \
    --output-root "$EVOLUTION_ROOT" \
    --reports-dir "$EVOLUTION_REPORTS" \
    --output-format parquet \
    --master yarn \
    --driver-memory 1g \
    --shuffle-partitions 4 \
    2> "$EVOLUTION_REPORTS/evolution.log"
)"

printf 'Evolution manifest: %s\n' "$EVOLUTION_MANIFEST"
hdfs dfs -test -e "$EVOLUTION_MANIFEST"
hdfs dfs -cat "$EVOLUTION_ROOT/latest.json"
cat "$EVOLUTION_REPORTS/data_coverage.md"
cat "$EVOLUTION_REPORTS/execution_report.md"
~~~

Các đầu ra kỳ vọng gồm chỉ số theo năm, xu hướng thuật ngữ/chủ đề theo năm, bảng tóm tắt thuật ngữ, các bài báo nổi bật và gói dữ liệu dashboard có giới hạn kích thước. Phong phải ghi nhận đường dẫn evolution manifest, các run ID của đồ thị/phân tích, các ngưỡng đã chọn và độ phủ dữ liệu. Diễn giải các trường xếp hạng chuẩn hóa theo năm theo đúng [Schema tiến hóa](../evolution/evolution_schema.md); không khẳng định khả năng dự báo từ các nhóm xu hướng mang tính mô tả.

Kiểm tra chính xác lượt chạy tiến hóa:

~~~bash
python -m scripts.evolution.dashboard \
  --check \
  --manifest "$EVOLUTION_MANIFEST"
~~~

Chạy dashboard trên cổng **8090**. Airflow đã sử dụng cổng 8080 trên máy chủ này.

~~~bash
python -m scripts.evolution.dashboard \
  --manifest "$EVOLUTION_MANIFEST" \
  --port 8090
~~~

Từ máy trạm của thành viên phát triển, mở một terminal thứ hai và chuyển tiếp cổng nội bộ trên EC2 thông qua SSM:

~~~bash
aws ssm start-session \
  --region ap-southeast-1 \
  --target <EC2_INSTANCE_ID> \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8090"],"localPortNumber":["8090"]}'
~~~

Mở `http://127.0.0.1:8090` trên máy trạm. Giữ tiến trình dashboard và đường hầm SSM hoạt động xuyên suốt buổi demo. Dùng `--manifest` để ghim chặt lượt chạy tiến hóa đã chọn; không chỉ dựa vào con trỏ `latest.json` có thể thay đổi khi trình bày kết quả tái lập.

Nếu khởi chạy dashboard mà không truyền `--manifest` hay `--latest`, chương trình sẽ đọc các báo cáo đã commit sẵn trong repository. Đó là một chế độ dữ liệu khác và không minh họa lượt chạy tiến hóa trực tiếp trên HDFS.

## 6. Airflow: năng lực hiện tại so với điều phối mục tiêu

**Năng lực hiện tại:** PR #48 báo cáo DAG `cna_platform_smoke_test` chạy thành công nhằm kiểm tra luồng nền tảng (Python → HDFS → Spark-on-YARN → kiểm chứng HDFS). README của repository nêu rõ hiện chưa có DAG ứng dụng dự án nào được commit. Do đó, Mục 5 là sổ tay chạy ứng dụng hiện hành. Không được tuyên bố rằng Airflow đã điều phối toàn bộ pipeline nghiên cứu khoa học.

**DAG dự án mục tiêu do Duy phụ trách:** sau khi lượt chạy mẫu tuần tự có thể tái lập ổn định, triển khai và review một DAG dự án với các quan hệ phụ thuộc sau:

~~~text
preflight
   |
   v
prepare_canonical_data (CLI/wrapper đã kiểm thử của Bảo)
   |
   v
verify_and_publish_data_handoff
   |
   v
build_and_validate_graph (CLI đã kiểm thử của Hiếu)
   |
   v
compute_graph_metrics (CLI đã kiểm thử của Tuân)
   |
   v
build_evolution_outputs (CLI đã kiểm thử của Phong)
   |
   v
dashboard_readiness_check
~~~

Các ràng buộc thiết kế DAG:

- Tầng điều phối chỉ truyền đường dẫn, run ID và metadata trạng thái gọn nhẹ; tuyệt đối không nhân bản logic biến đổi dữ liệu vào mã Python của DAG.
- Truyền chính xác đường dẫn manifest từ bước thượng nguồn cho từng bước hạ nguồn. Chỉ dùng XCom cho metadata bàn giao kích thước nhỏ, không bao giờ truyền nội dung bộ dữ liệu.
- Sử dụng `spark_pool` 1 slot hiện có và giữ mức chạy đồng thời của DAG/run phù hợp với chính sách tài nguyên đơn nút.
- Một giai đoạn thất bại hoặc bị chặn phải dừng các tác vụ hạ nguồn. Bảo toàn dữ liệu chẩn đoán của lượt chạy lỗi và không bao giờ ghi đè lượt chạy đã công bố bất biến.
- Giữ secret nằm ngoài mã nguồn DAG, XCom, log và Git. Tận dụng cấu hình thông tin xác thực do dịch vụ quản lý sẵn có.
- Chỉ triển khai tệp DAG thông qua PR đã được review và quy trình phát hành có kiểm soát tại [Vận hành EC2](ec2-operations-runbook.md).

Không triển khai toàn bộ DAG dự án trước khi luồng chạy mẫu thủ công hoàn tất end-to-end. Cách làm này tách bạch lỗi ứng dụng với lỗi điều phối và đảm bảo mỗi tác vụ đều có giao diện CLI rõ ràng.

**Dự báo tùy chọn:** Mô hình AI/ML dự báo tín hiệu khái niệm tương lai là một thử nghiệm P2 tách biệt tại [AI-01 #50](https://github.com/Dyu20705/citation-network-analytics/issues/50). Hạng mục này chỉ bắt đầu sau khi phần phát hiện/xếp hạng/đánh giá của GA-01 (Tuân) và TE-01 (Phong) đạt yêu cầu; tuyệt đối không được làm chặn dashboard cốt lõi hoặc buổi trình bày.

## 7. Danh sách kiểm tra nghiệm thu end-to-end

Chỉ nghiệm thu một lượt chạy khi mọi dòng áp dụng đều có đủ bằng chứng:

| Giai đoạn | Bằng chứng bắt buộc | Người phụ trách |
|---|---|---|
| Truy cập | Từng thành viên có thể mở phiên SSM Run As; `whoami` ánh xạ đúng sang tài khoản Linux tương ứng | Từng thành viên / Duy |
| Nền tảng | `cna-healthcheck` trả mã thoát `0`; dung lượng đĩa gốc duy trì dưới ngưỡng cảnh báo `80%` | Duy |
| Dữ liệu | Đã rà soát manifest của bộ xử lý, tóm tắt chất lượng, checksum, số bản ghi và chiều trích dẫn đã phân giải | Bảo |
| Bàn giao dữ liệu HDFS | Toàn bộ thư mục đầu ra chuẩn hóa tồn tại tại `/cna/processed/<handoff-id>` và không bị đổi tên tệp | Bảo |
| Đồ thị | Graph manifest đã công bố có trạng thái `SUCCESS` hoặc `PASS_WITH_WARNINGS`; số nút/cạnh và báo cáo kiểm định đối khớp | Hiếu |
| Phân tích đồ thị | Đúng một dòng metrics cho mỗi nút đồ thị; các bất biến bậc đạt; đã ghi nhận trạng thái hội tụ và lượt chạy đồ thị nguồn | Tuân |
| Tiến hóa | Evolution manifest đủ điều kiện công bố và ghim đúng các run ID của đồ thị/phân tích; đã ghi nhận độ phủ và các ngưỡng | Phong |
| Dashboard | `dashboard --check` trả mã thoát `0` với chính xác evolution manifest đó; dashboard phục vụ đúng lượt chạy HDFS trực tiếp đã chọn trên cổng 8090 | Phong |
| Điều phối | Một DAG đã review chạy cùng các giai đoạn và bảo toàn truy vết bàn giao; nếu chưa có thì ghi rõ lượt chạy là thực thi thủ công | Duy |

Với mỗi lượt chạy demo, phải ghi lại Git SHA đã review, `HANDOFF_ID`, `GRAPH_RUN_ID`, analytics run ID, evolution run ID, các đường dẫn manifest, số đếm, cảnh báo, báo cáo thực thi và bằng chứng healthcheck. Báo cáo cuối kỳ, slide, kịch bản demo, annotated Git tag và thư mục nộp bài `BigData_NhomXX` được theo dõi tại [REL-01 #51](https://github.com/Dyu20705/citation-network-analytics/issues/51).

## 8. Xử lý sự cố và quy tắc vận hành

| Triệu chứng | Kiểm tra đầu tiên | Cách xử lý |
|---|---|---|
| Bị từ chối truy cập SSM | Trạng thái đăng ký IAM MFA và danh tính AWS CLI đang xác thực | Hoàn tất đăng ký MFA của chính thành viên đó; không dùng chung thông tin xác thực IAM |
| Ổ đĩa gốc tiệm cận 80% | `df -h /`, `du -sh /opt/cna/shared/*`, báo cáo HDFS | Dừng các job dữ liệu mới; chỉ dọn dữ liệu staging/log tạm theo chính sách lưu giữ; tuyệt đối không xóa lượt chạy đã công bố khi chưa có chấp thuận của chủ sở hữu |
| Bị từ chối quyền trên HDFS | Danh tính Linux hiện tại và đường dẫn đích | Ghi vào `/cna/...` hoặc `/user/<username>`; không cố ghi vào thư mục gốc HDFS |
| Lượt chạy đồ thị bị `BLOCKED`/`FAILED` | `failed/run_id=.../failure.json` và báo cáo kiểm định đầu vào | Khắc phục gói bàn giao nguồn hoặc lỗi runtime; cấp một run ID mới |
| Spark đứng ở trạng thái `ACCEPTED` | `yarn application -list -appStates ACCEPTED,RUNNING` | Một ứng dụng Spark khác đang chiếm slot duy nhất; chờ ứng dụng đó hoàn tất |
| PageRank trả `NOT_CONVERGED` | Báo cáo thực thi analytics và số vòng lặp/ngưỡng sai số đã ghi nhận | Xem điểm số là chưa xác nhận hội tụ; đánh giá thêm số vòng lặp/ngưỡng sai số trên mẫu có kiểm soát trước khi báo cáo cuối cùng |
| Evolution từ chối đầu vào | Graph manifest, con trỏ `latest` của analytics và `source_run_id` | Xác nhận con trỏ tham chiếu tới cùng lượt chạy đồ thị; không thay thế bằng báo cáo cũ hay manifest của tệp lưu trữ gốc |
| Dashboard hiển thị báo cáo đã commit thay vì dữ liệu trực tiếp | Tham số khởi chạy dashboard | Khởi chạy kèm chính xác đường dẫn evolution qua `--manifest` hoặc `--latest` |

Các bất biến vận hành:

- Không bao giờ chạy `hdfs namenode -format` trên namespace HDFS đã khởi tạo.
- Không bao giờ dùng `--overwrite` trên dữ liệu chuẩn hóa hoặc tái sử dụng một run ID đã công bố.
- Không xóa bừa bãi `_staging`, `failed` hay dữ liệu đã công bố; phải kiểm tra lượt chạy sở hữu trước.
- Không chạy song song nhiều tải Spark. Chỉ dừng EC2 sau khi xác nhận không có ứng dụng YARN hay lượt chạy Airflow DAG nào đang hoạt động.
- Không commit dữ liệu thô, dữ liệu đã xử lý, thông tin xác thực, log cục bộ hay artifact sinh ra lúc chạy vào Git.

## 9. Cổng kiểm soát sẵn sàng cho toàn bộ bộ dữ liệu

Ổ đĩa EBS gốc 30 GiB hiện tại chưa được phê duyệt cho tải công việc toàn bộ AMiner V10. Báo cáo năng lực tài nguyên ghi nhận còn khoảng 21 GiB trống sau khi cài đặt nền tảng và ước tính rằng việc giải nén dữ liệu thô, xử lý chuẩn hóa, hiện thực hóa trên HDFS và Spark spill vượt quá ngân sách khả dụng.

Trước khi chạy toàn bộ dữ liệu, Duy phải xin phê duyệt rõ ràng cho một phương án lưu trữ (ví dụ gắn thêm một ổ đĩa dữ liệu EBS chuyên dụng hoặc thiết kế đường dẫn staging qua S3), sau đó cập nhật báo cáo năng lực và xác minh điểm mount, phân quyền, vị trí lưu trữ HDFS, dung lượng dự phòng trống, sao lưu/khôi phục và chính sách dọn dẹp. Không giả định rằng S3, ổ đĩa dữ liệu riêng hay IAM role tương ứng đã tồn tại sẵn.

Cho tới khi cổng này được phê duyệt, hãy sử dụng tập dữ liệu mẫu có kiểm soát và mô tả kết quả là kiểm chứng cloud ở quy mô mẫu, không phải thực thi toàn bộ AMiner V10 trên cloud.
