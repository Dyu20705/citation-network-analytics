# AGENTS.md — Hướng dẫn cộng tác Repository & AI Agent

Chuẩn mực vận hành cơ sở dành cho thành viên phát triển và AI coding agent làm việc trên `citation-network-analytics`.

## 1. Bối cảnh dự án

- **Mục tiêu:** Phân tích mạng trích dẫn khoa học phân tán trên bộ dữ liệu AMiner DBLP-Citation-network V10 (`~3,08 triệu` bài báo, `~25,17 triệu` cạnh trích dẫn nội bộ) nhằm chuẩn bị dữ liệu đồ thị chuẩn và đánh giá xu hướng công nghệ mới nổi.
- **Ngăn xếp đã triển khai:**
  - **Kỹ thuật dữ liệu (`scripts/aminer_v10/`, `scripts/prepare_graph_data.py`):** Pipeline đọc JSONL theo luồng (streaming) bằng thư viện chuẩn Python 3.11+, kết hợp chỉ mục SQLite lưu trên đĩa.
  - **Xây dựng đồ thị (`scripts/graph/`):** PySpark tích hợp Hadoop FileSystem (`LocalFileSystem` / `HadoopFileSystem`), schema Spark tường minh, kiểm tra tiền điều kiện (preflight) và công bố lượt chạy nguyên tử (`_staging/` -> `runs/` hoặc `failed/`).
  - **Phân tích đồ thị & Tiến hóa (`scripts/analytics/`, `scripts/evolution/`):** Tính bậc nút, PageRank lặp trên Spark DataFrame, phát hiện cộng đồng Label Propagation tùy chọn, tổng hợp cohort theo năm và dashboard HTTP không phụ thuộc thư viện ngoài.
  - **Kiểm thử (`tests/`):** Unit test bằng `pytest` (dữ liệu tổng hợp), kiểm thử kiểm định đồ thị/phân tích/tiến hóa bằng PySpark và kiểm thử tích hợp Spark cục bộ.
- **Ngăn xếp đã ngừng sử dụng / ngoài phạm vi ([ADR-0001](docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md)):**
  - Hadoop MapReduce viết bằng Java thuần (`pom.xml`, `src/`) đã được gỡ bỏ; tầng hệ sinh thái Hadoop chuẩn hóa trên **HDFS + YARN + Apache Spark** (`scripts/graph/`, `scripts/analytics/`, `scripts/evolution/`).
- **Thư mục chính:**
  - `scripts/aminer_v10/` & `scripts/prepare_graph_data.py` — Parser streaming, normalizer và bộ tạo dữ liệu bàn giao DE.
  - `scripts/graph/` — Kiểm định đồ thị PySpark, thống kê, xem trước SVG và quản lý vòng đời lượt chạy.
  - `scripts/analytics/` & `scripts/evolution/` — Phân tích đồ thị phân tán và tổng hợp tiến hóa/dashboard.
  - `docs/data/` & `docs/graph/` — Các contract đã phê duyệt, hướng dẫn sử dụng và bố cục lưu trữ.
  - `reports/data/` — Ma trận quyết định và báo cáo kiểm toán/sẵn sàng chạy.
  - `data/manifests/` — Manifest bộ dữ liệu và mã băm SHA-256 được theo dõi trong Git.
  - `tests/` — Kiểm thử đơn vị, kiểm định và tích hợp Spark cục bộ dùng `tests/fixtures/`.

## 2. Nguồn chân lý (Source of Truth)

1. **Phạm vi công việc & tiêu chí nghiệm thu:** GitHub Issues quy định phạm vi tác vụ và cổng nghiệm thu.
2. **Canonical Data Contract:** [docs/data/data-contract-v1.md](docs/data/data-contract-v1.md) (`v1.0.0`, `APPROVED`) là tài liệu có hiệu lực cao nhất về `PaperRecord`, ngữ nghĩa thiếu/null/rỗng, quy tắc cách ly (`quarantine`) và chiều trích dẫn (`citing_paper_id -> cited_paper_id`).
3. **Graph Contract & Layout:** [docs/graph/graph_data_contract.md](docs/graph/graph_data_contract.md) và [docs/graph/graph_storage_layout.md](docs/graph/graph_storage_layout.md) quy định schema đồ thị, các bất biến và cấu trúc thư mục chạy trên HDFS/cục bộ.
4. **Hồ sơ quyết định:** [reports/data/contract_decision_matrix.md](reports/data/contract_decision_matrix.md).
5. **Không** suy diễn yêu cầu từ lịch sử trao đổi cũ hoặc bản đề xuất đã bị thay thế (`docs/data/data-contract-proposal-v1.md`).

## 3. Quy trình phát triển

1. Đọc kỹ GitHub Issue được giao và các contract liên quan trước khi chỉnh sửa.
2. Kiểm tra mã nguồn mục tiêu và bộ test hiện có trước khi thay đổi.
3. Làm việc trên một nhánh riêng (ví dụ `feat/issue-<id>-<slug>`, `fix/...`, `docs/...`, `chore/...`). Tuyệt đối không commit hay push trực tiếp lên `main`.
4. Thiết lập hoặc kiểm tra môi trường kiểm thử cục bộ:
   ```bash
   python scripts/setup_env.py          # kiểm thử Python gọn nhẹ
   python scripts/setup_env.py --check  # xem trạng thái Python, Java, PySpark
   ```
5. Thực hiện thay đổi gọn, dễ review và chạy các kiểm thử liên quan tại máy:
   ```bash
   python -m pytest -v tests/test_prepare_graph_data.py tests/graph/test_run_manager.py tests/graph/test_preview.py tests/evolution/test_dashboard.py tests/evolution/test_repository_reports.py
   ```
   Khi đã cài PySpark + Java 17, chạy thêm:
   ```bash
   python -m pytest -v tests/graph/test_validation.py tests/graph/test_stats.py tests/graph/test_pipeline_integration.py tests/analytics/test_analytics.py tests/evolution/test_spark_transformations.py
   ```
6. Mở Pull Request theo mẫu `.github/pull_request_template.md`, ghi rõ lệnh đã chạy và kết quả quan sát được.

## 4. Quy tắc kỹ thuật

- **Không thêm dependency không cần thiết:** Giữ `scripts/aminer_v10/` chỉ dùng thư viện chuẩn Python trừ khi được phê duyệt.
- **Chỉ xử lý streaming:** Không bao giờ nạp toàn bộ bộ dữ liệu nhiều GB hoặc toàn bộ đồ thị vào bộ nhớ driver/tiến trình.
- **Bảo toàn nguồn gốc và khả năng tái lập:** Không âm thầm bỏ qua bản ghi lỗi, xung đột trùng lặp hay tham chiếu chưa phân giải; tuân thủ chặt quy tắc cách ly và chặn (blocking).
- **Tôn trọng schema và ngữ nghĩa trích dẫn:** Giữ `paper_id` kiểu chuỗi (`string`), bảo toàn `extra_fields_json` và không bao giờ đảo chiều `citing_paper_id -> cited_paper_id`.
- **Giữ dữ liệu thô và tệp tự sinh ngoài Git:** Không commit `data/raw/`, `data/interim/`, `data/processed/`, credentials, `.venv/` hay `test-reports/`.
- **Báo cáo trung thực:** Không bịa đặt chỉ số, số lượng, checksum hay kết quả test; nêu rõ giả định và các phần chưa kiểm chứng.

## 5. Quy tắc dành cho AI Coding Agent

Các AI agent làm việc trên repository này bắt buộc phải:
- **Kiểm tra trước khi sửa:** Đọc tệp mục tiêu, contract và test trước khi đề xuất hoặc viết code.
- **Giữ đúng phạm vi:** Không sửa tệp ngoài phạm vi hoặc viết lại các module đang chạy tốt chỉ để đổi phong cách cá nhân.
- **Bảo vệ các contract đã phê duyệt:** Không âm thầm sửa ngữ nghĩa của `docs/data/data-contract-v1.md`, `docs/graph/graph_data_contract.md` hoặc chiều cạnh trích dẫn.
- **Kiểm chứng trước khi khẳng định:** Không tuyên bố test pass nếu chưa tự chạy sau chỉnh sửa cuối cùng và quan sát đầu ra thực tế; phân biệt rõ passed, failed, skipped và chưa chạy.
- **Leo thang quyết định kiến trúc:** Các thay đổi kiến trúc hoặc dependency lớn (như thêm compute framework mới hoặc đảo ngược [ADR-0001](docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md)) phải có phê duyệt của Project Lead.
- **Tránh code thừa (bloat):** Không sinh boilerplate thừa, tầng trừu tượng không dùng tới hay cấu hình suy đoán.
