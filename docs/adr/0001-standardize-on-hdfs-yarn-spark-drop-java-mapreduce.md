# ADR-0001: Chuẩn hóa trên HDFS + YARN + Apache Spark và gỡ bỏ Java MapReduce (`pom.xml`, `src/`)

- **Trạng thái:** `ACCEPTED`
- **Ngày:** `2026-12-10`
- **Người quyết định:** Project Lead (`Dyu20705`)
- **Đường dẫn chịu ảnh hưởng:** `pom.xml` (đã gỡ bỏ), `src/` (đã gỡ bỏ), `README.md`, `docs/README.md`, `AGENTS.md`, `results/`

## Bối cảnh

Mục tiêu cuối cùng của **Citation Network Analytics** là xây dựng một pipeline end-to-end có thể tái lập trên bộ dữ liệu **AMiner DBLP-Citation-network V10** (`3,079,007` bài báo, `25,166,994` cạnh trích dẫn có hướng nội bộ) nhằm tạo dữ liệu trích dẫn chuẩn, dựng và kiểm định đồ thị trích dẫn có hướng, xếp hạng mức độ ảnh hưởng của bài báo và làm nổi bật các xu hướng công nghệ mới nổi theo năm xuất bản trên một dashboard tương tác.

Các tài liệu kế hoạch giai đoạn đầu — đáng chú ý là đề xuất **parser Java + Jackson cho mapper Hadoop MapReduce** trong Issue #7 và hướng dẫn tiêu thụ hạ lưu tại `docs/graph/graph_handoff_to_mapreduce.md` — từng giả định MapReduce là thành phần tiêu thụ trong tương lai. Tại thời điểm ra quyết định này, `pom.xml` và `src/` chỉ là các tệp/thư mục giữ chỗ; repository không chứa triển khai Java MapReduce dùng cho production.

Trong quá trình triển khai và vận hành thực tế trên máy chủ phát triển AWS EC2 dùng chung (`Ubuntu 24.04.5 LTS`, `7.6 GiB` RAM, cài đặt ở mức host gồm `Apache Hadoop 3.5.0`, `Apache Spark 3.5.10`, `Python 3.11.18`, và `Airflow 3.4.0`):

1. **Chặng A (Kỹ thuật dữ liệu)** được triển khai bằng pipeline Python 3.11 streaming không phụ thuộc thư viện ngoài kết hợp chỉ mục SQLite trên đĩa (`scripts/aminer_v10/`), hoàn tất chuẩn hóa toàn bộ V10 trong ~9m 30s (`aminer-dblp-v10-v1.0.0-20261207`).
2. **Chặng B (Xây dựng đồ thị)** được triển khai bằng PySpark trên HDFS/YARN (`scripts/graph/`), hiện thực hóa `3,079,007` nút (`27` part) và `25,166,994` cạnh (`23` part) (`application_1796603992104_0007`).
3. **Chặng C (Phân tích đồ thị — Issue #31 / PR #39)** được triển khai end-to-end bằng PySpark trên HDFS/YARN (`scripts/analytics/`), bao gồm chỉ số bậc nút chính xác, PageRank có hướng lặp (`20` vòng lặp), đối chiếu xếp hạng và phát hiện cộng đồng Label Propagation tùy chọn (`application_1796733313458_0002`).
4. **Chặng D (Tiến hóa & Dashboard — Issue #32 / PR #42)** đã có mã triển khai trong `scripts/evolution/` tiêu thụ graph manifest và đầu ra analytics. Tuy nhiên, ảnh chụp trên cloud ghi nhận Chặng D ở trạng thái `NOT_YET_RUN`; ADR này không khẳng định Chặng D đã được kiểm chứng trên toàn bộ dữ liệu tại EC2.

Lượt chạy Chặng C trên cloud hoàn tất với trạng thái `SUCCESS_WITH_WARNINGS`: các bất biến về bậc nút đều đạt, nhưng PageRank **không** hội tụ trong 20 vòng lặp (`final_l1_diff=1.291350e-04`, `tol=1e-06`). Do đó, các giá trị PageRank này không được mô tả là đã xác nhận hội tụ. Airflow `3.4.0` đã được cài trên máy chủ host, nhưng chưa có Airflow DAG nào được commit vào repository; vì vậy tầng điều phối (orchestration) chưa phải là một chặng end-to-end đã được kiểm chứng.

Các chặng dựng đồ thị và phân tích đồ thị hiện đã đảm nhiệm đầy đủ các trách nhiệm tính toán phân tán được giao. Java MapReduce không còn vai trò riêng biệt nào trong phạm vi triển khai đã được phê duyệt.

### Bằng chứng đo đạc thực nghiệm trên EC2 thực tế (`2026-12-10`)

Trước khi gỡ bỏ Java MapReduce, một lượt đo đạc đã được ghi nhận (`job_1796733313458_0003`, Java 17 + Jackson 2.18.6 + Hadoop 3.5.0 MapReduce dùng combiner và 4 reducer) chạy trên cụm YARN EC2 thực tế trên cùng đồ thị đã công bố (`3,079,007` nút, `25,166,994` cạnh nội bộ). Đây là quan sát từ một lượt chạy đơn lẻ, không phải nghiên cứu hiệu năng lặp lại hay có kiểm soát thống kê:

| Chỉ số | PySpark Analytics (`application_1796733313458_0002`) | Thử nghiệm Java Hadoop MapReduce (`job_1796733313458_0003`) |
|---|---:|---:|
| Nút / Bài báo | `3,079,007` | `3,079,007` (khớp chính xác) |
| Cạnh (`sum(in) == sum(out)`) | `25,166,994` | `25,166,994` (khớp chính xác) |
| Bài báo cô lập (`in=0, out=0`) | `353,474` | `353,474` (khớp chính xác) |
| Bài báo cụt đầu ra (`out=0`) | `574,884` | `574,884` (khớp chính xác) |
| Xếp hạng Top-20 `in_degree` | 20 bài báo tham chiếu | **Trùng khớp 20/20** `paper_id` & `in_degree` |
| Thời gian thực thi chặng bậc nút (wall-clock) | **`123.0s`** | **`430.7s`** (chậm hơn ~3.5×) |

Trong lượt chạy được ghi nhận này, hai bản triển khai cho kết quả đồng nhất về các số đếm đồ thị đã liệt kê, số lượng nút cô lập/nút cụt đầu ra và toàn bộ 20 cặp `paper_id`/`in_degree` đứng đầu bảng xếp hạng. Thời gian quan sát được ở chặng tính bậc nút là 123.0s cho PySpark và 430.7s cho bản thử nghiệm MapReduce (khoảng 3.5× chỉ riêng trong lượt chạy này). Các con số này không phải là khẳng định hiệu năng tổng quát: repository không lưu bộ công cụ đo chuẩn (benchmark harness) hay log YARN thô, và bản thử nghiệm cũng không so sánh PageRank hay thời gian chạy pipeline end-to-end. Mô hình lặp của MapReduce cũng sẽ cần thiết kế và benchmark riêng cho PageRank lặp; không có so sánh thực nghiệm nào cho tải công việc đó được khẳng định tại đây.

## Quyết định

1. **Chuẩn hóa tầng hệ sinh thái Hadoop trên `HDFS + YARN + Apache Spark`.**
   - **HDFS** cung cấp lưu trữ phân tán bất biến trên `/cna/{raw,processed,graph,analytics,evolution,staging}`.
   - **YARN** quản lý tài nguyên cụm trên nút EC2 dùng chung.
   - **Apache Spark (PySpark)** là công cụ tính toán phân tán duy nhất cho xây dựng đồ thị, phân tích đồ thị (bậc nút, PageRank, phát hiện cộng đồng) và tổng hợp tiến hóa theo thời gian.
2. **Ngừng sử dụng Java Hadoop MapReduce thuần** và **gỡ bỏ vĩnh viễn** tệp `pom.xml` rỗng cùng thư mục giữ chỗ `src/` khỏi repository.
3. **Giữ lại `results/`** làm nơi lưu trữ có chọn lọc các ảnh chụp thực thi trên cloud và bằng chứng runtime có truy vết nguồn gốc (`results/generated/` tiếp tục được gitignore cho các đầu ra cục bộ tạm thời).
4. **Duy trì `docs/graph/graph_handoff_to_mapreduce.md`** như tài liệu lịch sử về contract trao đổi đồ thị JSONL mà không hàm ý tồn tại mã nguồn Java MapReduce đang hoạt động.

## Hệ quả

- **Tích cực:**
  - Các chặng đã triển khai có ranh giới trách nhiệm rõ ràng (`Python/SQLite` → `HDFS/YARN` → `PySpark` → đầu ra tiến hóa/dashboard). Airflow được cài đặt trên môi trường host dùng chung, nhưng tầng điều phối DAG ở mức repository vẫn chưa được triển khai.
  - Loại bỏ các khung giữ chỗ Maven/Java không dùng tới (`pom.xml`, `src/`), tránh gây nhầm lẫn cho người đóng góp và giảm gánh nặng bảo trì CI/EC2.
  - Thu gọn bề mặt vận hành trên máy chủ EC2 giới hạn 7.6 GiB RAM (không cần chuỗi công cụ Maven hay đầu ra MapReduce trùng lặp trên HDFS; dữ liệu thử nghiệm tạm `/cna/mapreduce` đã được gỡ bỏ).
- **Đánh đổi & Khả năng đảo ngược:**
  - Nếu trong tương lai có yêu cầu tường minh đòi hỏi một job Hadoop MapReduce thuần JVM mà Spark không đáp ứng được, bắt buộc phải phê duyệt một ADR mới trước khi đưa `pom.xml` và `src/` trở lại.
