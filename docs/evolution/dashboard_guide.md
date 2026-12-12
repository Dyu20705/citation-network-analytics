# Hướng dẫn chạy pipeline tiến hóa TE-01 và dashboard

Dashboard mặc định chỉ đọc các báo cáo đã được commit trong bản checkout Git này.
Chế độ này chỉ cần Python 3.11+ và Git; không dùng đến Spark, HDFS hay giải nén tệp lưu trữ.
Máy chủ dashboard sử dụng thư viện chuẩn Python. Hãy kích hoạt `.venv` hoặc dùng
`.venv/bin/python` trong các lệnh bên dưới.

## Dashboard mặc định: dữ liệu báo cáo đã commit

```bash
python -m scripts.evolution.dashboard --check
python -m scripts.evolution.dashboard
```

Mở `http://127.0.0.1:8080`. Nếu dashboard fixture trước đó vẫn đang chạy, hãy dừng nó
và khởi động lại bằng lệnh này mà không truyền `--manifest`/`--latest`.

Máy chủ ghim `HEAD` tại thời điểm khởi động và đọc trực tiếp các Git blob sau:

- `reports/analytics/degree_distribution.json`: số đếm đồ thị, biểu đồ phân phối bậc (histogram),
  giá trị trung bình và các phân vị đã báo cáo.
- `reports/analytics/ranking_comparison.md`: ba danh sách top 20 độc lập và các hệ số
  tương quan Pearson.
- `reports/analytics/analytics_execution_report.md`: lượt chạy phân tích gốc và trạng thái
  hội tụ của PageRank.
- `reports/graph/graph_manifest.json`: lượt chạy dựng đồ thị và đối soát các số đếm dùng chung.

Dashboard hiển thị các thống kê thực tế đã báo cáo, phân phối bậc và các bài báo đứng đầu.
Người dùng có thể chuyển đổi giữa bậc vào / bậc ra / tổng bậc, dùng thang tuyến tính hoặc
`log(1+n)` cho số lượng bài báo, và chọn bảng xếp hạng hiện có theo lượt trích dẫn, bậc vào
(`in_degree`) hoặc PageRank. Bộ lọc theo năm/tiêu đề/ID chỉ áp dụng trên danh sách top 20
đã báo cáo đang chọn và giữ nguyên thứ hạng gốc. Các thẻ tóm tắt toàn kho dữ liệu không
thay đổi theo các bộ lọc bài báo này. Tiêu đề là chuỗi đã cắt gọn theo đúng báo cáo nguồn.
Các khoảng phân phối bậc là `[0]`, `[1]`, `[2–3]`, `[4–7]`, v.v.; tổng số đếm của các khoảng
bằng đúng số bài báo đã báo cáo. Các phân vị được lấy trực tiếp từ bảng tóm tắt nguồn,
không tính lại từ dữ liệu đã gom nhóm trên biểu đồ.

Commit nguồn và mã băm SHA-256 của các báo cáo được hiển thị trong bảng nguồn gốc (provenance).
Báo cáo Stage C đồng bộ mới nhất trong `reports/analytics/` ghi nhận trạng thái PageRank **`CONVERGED`**
sau **50 vòng lặp** (`max_iter=100`, `L1 = 8.840672e-07`, `code_revision = bac12cc9ec48a8afde5ea86bb4d84674fc2e701d`).
*(Lưu ý: vì chế độ mặc định đọc blob trực tiếp từ commit `HEAD`, thay đổi báo cáo chỉ có hiệu lực trên dashboard sau khi được commit vào Git.)*
Việc các số đếm đồ thị khớp nhau giữa `reports/graph/graph_manifest.json` và `reports/analytics/` không đồng nghĩa hai tệp xuất phát từ cùng một lượt chạy vật lý đơn lẻ.

Chế độ này không đọc `graph-handoff.zip`, bộ dữ liệu cục bộ, đầu ra fixture tự sinh hay các
chỉnh sửa báo cáo chưa commit. Không có tác vụ tính bậc hay PageRank nào được khởi chạy.
Các biểu đồ ảnh hưởng theo năm của toàn kho và biểu đồ thuật ngữ/chủ đề được lược bỏ vì
các báo cáo đã commit không chứa các chuỗi số liệu đó. Dùng `--repo-root <checkout>` để chọn
một repository Git khác có cùng bố cục báo cáo.

Pipeline sinh dữ liệu bên dưới là tùy chọn và yêu cầu truyền tham số tường minh; đây không
phải điều kiện tiên quyết để chạy dashboard báo cáo. PySpark 3.5 và Java 17 chỉ cần thiết
cho pipeline riêng biệt đó. Dữ liệu mô phỏng (mock), các kiểm thử Spark đi kèm và các báo cáo
demo tự sinh được giữ cục bộ và loại trừ khỏi Git.

## Dữ liệu thực cục bộ hoặc trên HDFS

Lấy manifest đồ thị đã ghim của Hiếu và gói bàn giao GA-01 hiện hành của Tuân. Xác nhận
con trỏ GA-01 tham chiếu tới cùng một `run_id` đồ thị. Không dùng manifest lưu trữ trong
`data/manifests/` hoặc đường dẫn báo cáo lịch sử để thay thế cho dữ liệu bàn giao trực tiếp.

```bash
python -m scripts.evolution.pipeline \
  --graph-manifest '<actual-graph-manifest-path-or-hdfs-uri>' \
  --analytics-latest '<actual-GA01-latest-json-path-or-hdfs-uri>' \
  --output-root '<actual-output-root-or-hdfs-uri>' \
  --reports-dir reports/evolution \
  --master yarn

python -m scripts.evolution.dashboard --check --latest '<output-root>/latest.json'
python -m scripts.evolution.dashboard --latest '<output-root>/latest.json'
```

`--master yarn` yêu cầu cấu hình Hadoop/YARN client của cụm và quyền truy cập HDFS hợp lệ.
Với dữ liệu bàn giao thực ở máy cục bộ, hãy dùng `--master 'local[4]'`. Các đường dẫn phía trên
là giá trị giữ chỗ (placeholder), không phải địa chỉ cụm đã phát hiện. Bộ từ vựng mặc định
yêu cầu tối thiểu 20 bài báo; hãy điều chỉnh ngưỡng tường minh phù hợp với kho dữ liệu và lưu
lại trong manifest. Các tham số `--split-year`, `--rising-ratio`, `--declining-ratio`,
`--min-active-years`, `--max-terms` điều khiển việc chọn lọc và phân loại xu hướng.

Để nạp dữ liệu dashboard từ HDFS, máy chạy server cần có CLI `hdfs`, cấu hình Hadoop và
quyền đọc; việc phục vụ dashboard không khởi chạy Spark. Ngoài ra, có thể sao chép toàn bộ
một lượt chạy bất biến (immutable run) về máy cục bộ và sửa lại đường dẫn đầu ra trong bản sao
cục bộ của manifest trỏ tới các artifact đã sao chép, đồng thời giữ nguyên thông tin nguồn gốc
đầu vào ban đầu. Checksum của bundle vẫn phải khớp. Giữ lại manifest gốc để phục vụ kiểm toán.

Hãy ghim `--manifest` cho các buổi demo có thể tái lập; `--latest` chỉ được đọc một lần khi
máy chủ khởi động. Địa chỉ bind mặc định là cục bộ. Hãy dùng SSH tunnel để truy cập dashboard
từ xa; máy chủ HTTP này chỉ dùng cho môi trường demo cục bộ/tin cậy, không phục vụ triển khai
công khai.

## Bàn giao và kiểm tra lỗi

Đặt `CNA_EVOLUTION_COMMAND` thành lệnh chạy pipeline dùng các đường dẫn XCom từ bước thượng nguồn;
đặt `CNA_DASHBOARD_DATA_CHECK_COMMAND` thành lệnh kiểm tra sẵn sàng dùng XCom manifest tiến hóa.
Log của Spark đi ra `stderr`; `stdout` chỉ chứa đúng một đường dẫn manifest.
CLI GA-01 hiện tại in ra bản tóm tắt số đếm dạng JSON, do đó Tuân/Duy cần cấu hình lệnh hoặc
wrapper Airflow tương ứng để trả về đúng đường dẫn bàn giao GA-01. Bản tóm tắt số đếm không phải
là manifest phân tích. Module này không suy đoán đường dẫn từ bản tóm tắt đó.
Khi thất bại, lệnh trả về mã thoát khác 0; hãy kiểm tra `<output-root>/failed/<run_id>/failure.json`.
Tuyệt đối không sửa các bảng đã công bố hoặc ghi đè lên một lượt chạy thành công.

Nếu vượt quá giới hạn kích thước bundle, hãy giảm `--max-terms`/`--top-k-papers`, hoặc chủ động
nâng giới hạn sau khi kiểm tra năng lực driver/trình duyệt. Quá trình nạp dashboard hiện giới hạn
mỗi bundle ở mức 16 MiB. Không có bundle không đầy đủ nào được công bố một cách âm thầm.

Chạy kiểm thử:

```bash
python -m pytest -v tests/evolution/test_dashboard.py
python -m pytest -v tests/evolution/test_repository_reports.py
```

Nghiệm thu trên HDFS/YARN vẫn yêu cầu một lượt chạy thật trên cụm, kèm manifest, số đếm bảng và
log thực tế; chỉ vượt qua các kiểm thử dashboard báo cáo là chưa đủ.
