# Tài liệu dự án (Documentation Hub)

[← README gốc](../README.md) · [Hướng dẫn bắt đầu](getting-started.md) · [Xử lý sự cố](troubleshooting.md)

Thư mục này là trung tâm tài liệu kỹ thuật của dự án **Citation Network Analytics**.

Tệp [README](../README.md) ở thư mục gốc là trang giới thiệu nhanh: cung cấp tổng quan dự án, kiến trúc sơ lược, khởi chạy nhanh, bản đồ repository và phạm vi triển khai hiện tại. Hãy dùng trung tâm này khi cần tra cứu mô hình dữ liệu chi tiết, quy trình triển khai, runbook vận hành hoặc bằng chứng thực thi.

> **Nguyên tắc đọc tài liệu:** hiểu bộ dữ liệu và contract đã phê duyệt trước; xem mã nguồn và bộ test thứ hai; bám theo runbook thứ ba; dùng báo cáo để xác định những gì thực sự đã diễn ra trong một lượt chạy cụ thể.

## Tóm tắt 30 giây

- **Bảo mật & phát hành:** [Release Security Gates](security/release-security-gates.md) mô tả ranh giới tin cậy Airflow, kiểm tra nguồn release, revision drift của Stage D và redaction fail-closed cho tài liệu/ảnh.

- **Bảo mật & phát hành:** [Release Security Gates](security/release-security-gates.md) mô tả ranh giới tin cậy Airflow, kiểm tra nguồn release và redaction fail-closed cho tài liệu/ảnh.

Dự án xử lý bộ dữ liệu AMiner DBLP-Citation-network V10. Pipeline Python streaming chuẩn hóa bản ghi bài báo và danh sách tham chiếu sang định dạng JSONL chuẩn theo Data Contract v1.0.0. Pipeline đồ thị PySpark kiểm định manifest, schema và các bất biến đồ thị, sau đó hiện thực hóa đồ thị trích dẫn có hướng trên hệ thống lưu trữ tương thích Hadoop / HDFS.

Repository bao gồm các module kỹ thuật dữ liệu, xây dựng đồ thị, phân tích đồ thị và [tiến hóa / dashboard](evolution/dashboard_guide.md). Bằng chứng thực thi và mức độ kiểm chứng trên cụm được ghi tách biệt; xem [giới hạn kiểm chứng evolution](../reports/evolution/limitations.md).

~~~text
AMiner V10
    |
    v
Python streaming + chỉ mục SQLite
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
Run manifest + báo cáo
    |
    v
Graph analytics → Bảng tiến hóa / dashboard
~~~

Chiều cạnh đã được phê duyệt:

~~~text
citing_paper_id  →  cited_paper_id
~~~

## Bắt đầu tại đây: Chọn lộ trình đọc

| Tôi muốn... | Đọc theo thứ tự sau |
|---|---|
| Nắm nhanh tổng quan dự án | [README gốc](../README.md) |
| Thiết lập môi trường phát triển cục bộ | [Hướng dẫn bắt đầu](getting-started.md) → [Xử lý sự cố](troubleshooting.md) |
| Kết nối môi trường EC2 dùng chung cho 5 thành viên và chạy pipeline cloud | [Môi trường EC2 dùng chung](cloud/shared-ec2-development-environment.md) → [Runbook pipeline 5 thành viên](cloud/five-member-pipeline-runbook.md) → [Runbook vận hành EC2](cloud/ec2-operations-runbook.md) |
| Chạy kiểm thử hoặc chuẩn bị môi trường Spark cục bộ | [Hướng dẫn bắt đầu](getting-started.md#4-thiết-lập-môi-trường-python) |
| Hiểu nguồn bộ dữ liệu gốc | [Nguồn gốc dữ liệu](data/provenance.md) → [Data Contract](data/data-contract-v1.md) |
| Hiểu ý nghĩa bản ghi bài báo và cạnh trích dẫn | [Data Contract](data/data-contract-v1.md) → [Graph Data Contract](graph/graph_data_contract.md) |
| Hiểu quy trình xử lý từ dữ liệu thô sang dữ liệu chuẩn | [Hướng dẫn xử lý dữ liệu](data/processing_usage.md) → [Data Contract](data/data-contract-v1.md) |
| Phát triển hoặc review phần xử lý dữ liệu | [Data Contract](data/data-contract-v1.md) → [Hướng dẫn xử lý dữ liệu](data/processing_usage.md) → [Báo cáo dữ liệu](../reports/data/README.md) |
| Hiểu cách biểu diễn đồ thị | [Graph Data Contract](graph/graph_data_contract.md) → [Định nghĩa thống kê đồ thị](graph/graph_statistics_definitions.md) |
| Phát triển hoặc review phần dựng đồ thị | [Hướng dẫn dựng đồ thị](graph/graph_construction_guide.md) → [Graph Storage Layout](graph/graph_storage_layout.md) |
| Chạy hoặc tái lập pipeline đồ thị Spark | [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md) → [Báo cáo kiểm định đầu vào](graph/input_validation_report.md) → [Báo cáo thực thi Spark](../reports/graph/spark_execution_report.md) |
| Chạy tầng phân tích đồ thị hạ lưu | [Graph Data Contract](graph/graph_data_contract.md) → [Schema và runbook Analytics](graph/graph_analytics_schema.md) |
| Chốt dự án, tạo tag/release và chụp ảnh minh chứng | [Hướng dẫn Chốt dự án & Chụp ảnh](release/project-closure-and-evidence-guide.md) |
| Gỡ lỗi cục bộ / Spark / HDFS | [Hướng dẫn xử lý sự cố](troubleshooting.md) |
| Xem những gì thực sự đã được kiểm chứng | [Báo cáo dữ liệu](../reports/data/README.md) → [Báo cáo đồ thị](../reports/graph/README.md) |
| Chạy phân tích tiến hóa theo năm xuất bản và dashboard | [Hướng dẫn Evolution](evolution/dashboard_guide.md) → [Schema đầu ra](evolution/evolution_schema.md) → [Phương pháp luận](../reports/evolution/methodology.md) |
| Xem lại đề xuất bàn giao MapReduce đã ngừng dùng | [Ghi chú bàn giao lịch sử](graph/graph_handoff_to_mapreduce.md) (chỉ tham khảo, không còn là runbook hiện hành) |
| Đóng góp mã nguồn hoặc tài liệu | [CONTRIBUTING.md](../CONTRIBUTING.md) → [AGENTS.md](../AGENTS.md) |

## Tài liệu theo miền chuyên môn

### 1. Thiết lập ban đầu và vận hành

| Tài liệu | Giải đáp câu hỏi gì | Mục đích sử dụng |
|---|---|---|
| [getting-started.md](getting-started.md) | Làm sao clone repo, cài Python / PySpark, chạy test, xác minh bộ dữ liệu và thực thi các pipeline hiện có? | Hướng dẫn cài đặt và thực hành end-to-end |
| [troubleshooting.md](troubleshooting.md) | Làm sao chẩn đoán lỗi Python, Java, PySpark, Hadoop/HDFS, manifest, graph-run, tài nguyên và Windows/WSL? | Tài liệu tra cứu gỡ lỗi và khôi phục |
| [cloud/shared-ec2-development-environment.md](cloud/shared-ec2-development-environment.md) | 5 tài khoản IAM/Linux kết nối tới máy chủ EC2 dùng chung và truy cập các dịch vụ đã cài sẵn ra sao? | Môi trường cloud dùng chung và onboarding |
| [cloud/five-member-pipeline-runbook.md](cloud/five-member-pipeline-runbook.md) | 5 thành viên bàn giao manifest và chạy từng chặng pipeline trên EC2/HDFS/YARN như thế nào? | **Runbook pipeline cloud end-to-end** |
| [cloud/ec2-operations-runbook.md](cloud/ec2-operations-runbook.md) | Làm sao giám sát, khôi phục dịch vụ nền tảng và triển khai an toàn trên EC2? | Vận hành và khôi phục EC2 |
| [release/project-closure-and-evidence-guide.md](release/project-closure-and-evidence-guide.md) | Điều kiện chốt dự án (Stage A–D & Airflow), quy trình Owner tạo tag/release/deployment và hướng dẫn chụp ảnh minh chứng cho README là gì? | **Sổ tay chốt dự án & chụp ảnh minh chứng** |

### 2. Bộ dữ liệu và Kỹ thuật dữ liệu

Nhóm tài liệu này giải thích nguồn gốc dữ liệu, cách biểu diễn bản ghi và cách tạo bộ dữ liệu bàn giao chuẩn.

| Tài liệu | Giải đáp câu hỏi gì | Hiệu lực / vai trò |
|---|---|---|
| [provenance.md](data/provenance.md) | Dùng bộ dữ liệu và gói lưu trữ nào? Siêu dữ liệu tải về và checksum ra sao? Phần nào chưa rõ? | Hồ sơ nguồn gốc bộ dữ liệu |
| [data-contract-v1.md](data/data-contract-v1.md) | Bản ghi bài báo chuẩn gồm gì? Giá trị null / missing có nghĩa gì? Xử lý lỗi và chiều trích dẫn thế nào? | **Data Contract v1.0.0 có hiệu lực chính thức** |
| [processing_usage.md](data/processing_usage.md) | Gọi CLI parser như thế nào? Có những cờ tham số và tệp đầu ra nào? | Hướng dẫn CLI xử lý dữ liệu và đầu ra |
| [data-contract-proposal-v1.md](data/data-contract-proposal-v1.md) | Bản đề xuất trước khi contract được phê duyệt có nội dung gì? | Đề xuất lịch sử; không còn hiệu lực thay thế contract |

**Thứ tự đọc khuyến nghị:** provenance → contract đã phê duyệt → hướng dẫn xử lý → báo cáo dữ liệu.

### 3. Kỹ thuật đồ thị (Graph Engineering)

Nhóm tài liệu này định nghĩa giao diện đồ thị, quy tắc kiểm định, vòng đời lưu trữ và quy trình vận hành.

| Tài liệu | Giải đáp câu hỏi gì | Hiệu lực / vai trò |
|---|---|---|
| [graph_data_contract.md](graph/graph_data_contract.md) | Nút và cạnh gồm trường nào? Cạnh biểu thị chiều nào? Những bất biến nào phải đạt? | **Contract / giao diện đồ thị** |
| [graph_construction_guide.md](graph/graph_construction_guide.md) | Cần kiểm tra gì trước khi dựng đồ thị? Tiêu thụ dữ liệu bàn giao chuẩn thế nào? | Hướng dẫn triển khai và môi trường |
| [spark_graph_construction.md](graph/spark_graph_construction.md) | Bước hiện thực hóa đồ thị bằng Spark được tổ chức như thế nào? | Hướng dẫn triển khai Spark |
| [graph_storage_layout.md](graph/graph_storage_layout.md) | Thư mục staging, runs thành công và failed nằm ở đâu? Quản lý run ID, manifest và part file ra sao? | **Bố cục lưu trữ và vòng đời lượt chạy đã phê duyệt** |
| [graph_pipeline_runbook.md](graph/graph_pipeline_runbook.md) | Thực thi, kiểm tra, chạy lại và đối chiếu hai lượt dựng đồ thị ra sao? | Runbook vận hành |
| [graph_statistics_definitions.md](graph/graph_statistics_definitions.md) | Các chỉ số đếm và thống kê cấp đồ thị được định nghĩa thế nào? | Định nghĩa chỉ số |
| [graph_validation_report.md](graph/graph_validation_report.md) | Những bất biến đồ thị nào được kiểm tra và bằng chứng lưu ở đâu? | Tài liệu tham chiếu kiểm định |
| [input_validation_report.md](graph/input_validation_report.md) | Những gì được kiểm tra trước khi Spark bắt đầu dựng đồ thị? | Tài liệu tham chiếu preflight đầu vào |
| [graph_handoff_to_mapreduce.md](graph/graph_handoff_to_mapreduce.md) | Đề xuất bàn giao JSONL ban đầu cho Java MapReduce từng được thiết kế ra sao? | **Chỉ lưu tham khảo lịch sử; đã bị thay thế bởi ADR-0001** |

**Thứ tự đọc khuyến nghị:** graph contract → hướng dẫn dựng đồ thị → storage layout → runbook → validation/statistics → handoff.

### 4. Bằng chứng thực thi và Báo cáo

Đặc tả mô tả hành vi kỳ vọng. Báo cáo thực thi ghi lại bằng chứng thực tế cho một đầu vào, mã commit và môi trường cụ thể.

Dùng [danh mục báo cáo](../reports/README.md) để tra cứu:

- [Báo cáo dữ liệu](../reports/data/README.md): ma trận quyết định contract, kiểm toán lượt chạy đầu tiên và đánh giá sẵn sàng bàn giao chuẩn.
- [Báo cáo đồ thị](../reports/graph/README.md): tổng kết epic đồ thị, bằng chứng thực thi Spark, manifest, ảnh chụp kiểm định và biểu đồ.

Khi diễn giải số liệu hoặc khẳng định một lượt chạy thành công, luôn kiểm tra báo cáo và ngữ cảnh thực thi tương ứng. Không coi kết quả chạy thử WSL/Spark/HDFS lịch sử là bằng chứng cho trạng thái môi trường AWS hiện tại.

## Điều hướng repository

Mỗi thư mục lớn đều có tệp README mô tả trách nhiệm cục bộ và trạng thái triển khai hiện tại.

| Thư mục | Hướng dẫn thư mục |
|---|---|
| Tự động hóa GitHub (CI & Release) | [../.github/CONFIGURATION.md](../.github/CONFIGURATION.md) |
| Ảnh minh chứng README | [assets/README.md](assets/README.md) |
| Siêu dữ liệu & lưu trữ dữ liệu | [../data/README.md](../data/README.md) |
| Tài liệu kỹ thuật | [README.md](README.md) |
| Chốt dự án & Phát hành | [release/README.md](release/README.md) |
| Báo cáo và bằng chứng | [../reports/README.md](../reports/README.md) |
| Kết quả đã chọn lọc & ảnh chụp cloud | [../results/README.md](../results/README.md) |
| Mã nguồn Python (Data/Graph/Analytics/Evolution/Release) | [../scripts/README.md](../scripts/README.md) |
| Quyết định kiến trúc (ADR) | [adr/README.md](adr/README.md) |
| Kiểm thử và fixture | [../tests/README.md](../tests/README.md) |
| Giấy phép mã nguồn mở | [../LICENSE](../LICENSE) |

Các tệp README theo thư mục chỉ đóng vai trò mục lục giải thích, không thay thế mã nguồn, contract đã phê duyệt hay kết quả kiểm thử.

## Tài liệu nào là nguồn chân lý?

Khi các tài liệu có điểm chưa đồng nhất, áp dụng thứ tự ưu tiên sau:

1. **Contract đã phê duyệt:** [Data Contract v1.0.0](data/data-contract-v1.md) và [Graph Data Contract](graph/graph_data_contract.md) định nghĩa ngữ nghĩa dữ liệu và giao diện dùng chung.
2. **Quyết định kiến trúc & bố cục lưu trữ đã phê duyệt:** [Graph Storage Layout](graph/graph_storage_layout.md) và các bản ghi quyết định (ADR / decision matrix) quy định ràng buộc vận hành.
3. **Mã nguồn và kiểm thử:** mã nguồn hiện hành và bộ test tự động phản ánh chính xác những gì repository đang triển khai.
4. **Runbook và hướng dẫn sử dụng:** hướng dẫn cách vận hành mã nguồn; cần cập nhật khi hành vi thay đổi.
5. **Báo cáo:** ghi nhận bằng chứng lịch sử của từng lượt chạy/quyết định cụ thể; không tự ý làm thay đổi contract.
6. **Đề xuất lịch sử:** lưu giữ bối cảnh thiết kế nhưng không ghi đè contract đã phê duyệt.

Tệp [AGENTS.md](../AGENTS.md) ở thư mục gốc cung cấp thêm quy tắc cộng tác toàn repo và nguyên tắc nguồn chân lý.

## Quy tắc bảo trì tài liệu

- Cập nhật README gốc khi mục tiêu dự án, kiến trúc tổng thể, hướng dẫn khởi chạy nhanh hoặc trạng thái triển khai thay đổi.
- Đặt quy trình cài đặt, thực thi và gỡ lỗi chi tiết trong các tài liệu chuyên đề dưới `docs/`.
- Cập nhật contract liên quan trước khi đổi ngữ nghĩa dữ liệu hoặc giao diện dùng chung; cần phê duyệt và đánh phiên bản cho thay đổi phá vỡ tương thích (breaking change).
- Cập nhật runbook khi cờ CLI, đường dẫn đầu vào, bố cục đầu ra hoặc hành vi vận hành thay đổi.
- Chỉ thêm báo cáo thực thi khi có đủ ngữ cảnh thực tế: source manifest, mã commit, môi trường và kết quả quan sát được.
- Giữ README của từng thư mục tập trung vào vai trò và nội dung hiện hành của thư mục đó.
- Đánh dấu rõ các đề xuất và báo cáo lịch sử; không trình bày chúng như triển khai hiện tại.
- Kiểm tra lại liên kết tương đối và lệnh mẫu trước khi merge thay đổi tài liệu.

## Độ phủ tài liệu hiện tại và khoảng trống

Hệ thống tài liệu hiện bao phủ nguồn gốc dữ liệu, schema chuẩn, hướng dẫn xử lý, graph contract, hiện thực hóa, kiểm định, lưu trữ, runbook, định nghĩa thống kê, bàn giao hạ lưu, onboarding và xử lý sự cố. Tài liệu [môi trường EC2 dùng chung](cloud/shared-ec2-development-environment.md) và [runbook pipeline 5 thành viên](cloud/five-member-pipeline-runbook.md) kết nối các hướng dẫn theo từng chặng thành một quy trình phối hợp hoàn chỉnh và nêu rõ các giới hạn hiện tại về MFA, lưu trữ và Airflow DAG.

Module evolution đã ghi nhận định nghĩa chỉ số, phương pháp luận từ vựng, kiểm thử dashboard báo cáo và giới hạn kiểm chứng. Kết quả chạy toàn dữ liệu Stage D trên HDFS/YARN vẫn cần bằng chứng thực tế trên cụm. Java/Hadoop MapReduce từng được cân nhắc trong kế hoạch ban đầu nhưng đã ngừng triển khai theo [ADR-0001](adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md). Tầng phân tích đồ thị hiện hành dùng PySpark; ghi chú bàn giao MapReduce cũ chỉ giữ lại cho mục đích tham khảo lịch sử.
