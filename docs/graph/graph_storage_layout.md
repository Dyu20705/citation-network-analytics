# Bố cục Lưu trữ HDFS cho Đồ thị Trích dẫn (Citation Graph HDFS Storage Layout)

**Người phụ trách:** Đức Hiếu (`DHieu2105`) — Graph Construction  
**Trạng thái:** `APPROVED` — Project Lead (`Dyu20705`) — `2026-11-28` (Bố cục đã triển khai, xác minh trên `data/processed/aminer_dblp_v10/v2/`)  
**Phiên bản hợp đồng đồ thị:** 1.0.0  
**Bộ dữ liệu:** AMiner DBLP-Citation-network V10

## 1. Nguyên tắc thiết kế

1. Giữ nguyên tính bất biến của dữ liệu đầu vào canonical DE-07; không sao chép hay đổi tên trừ khi hợp đồng bàn giao yêu cầu.
2. Lưu tách biệt nút đồ thị và cạnh đồ thị. Danh sách cạnh là biểu diễn chính.
3. Tách biệt vùng tạm (`staging`), các lượt chạy công bố bất biến (`runs`) và chẩn đoán lượt chạy lỗi (`failed`).
4. Sử dụng mã định danh lượt chạy tổ hợp duy nhất và tuyệt đối không ghi đè lên một lượt chạy đã công bố thành công.
5. Duy trì định dạng JSONL có thể chia khối và xử lý phân tán; không gom toàn bộ tập dữ liệu về driver của Spark.
6. Lưu báo cáo và manifest đi kèm ngay cạnh đầu ra đồ thị để các tác vụ downstream có thể kiểm định nguồn gốc trước khi đọc.

## 2. Bố cục HDFS đề xuất

Đường dẫn gốc đồ thị minh họa (cần xác nhận theo môi trường triển khai). Đường dẫn dữ liệu đầu vào đã xử lý **không** bị cố định tại đây; hãy phân giải từng đầu vào từ manifest DE-07:

```text
/project/citation-network/v10/
├── processed/
│   └── <manifest-declared-input-location>/  # do not infer canonical status
│       ├── papers_clean.jsonl
│       ├── citation_edges_internal.jsonl
│       ├── reference_targets_unresolved.jsonl  # audit only
│       └── manifest.json
└── graph/
    └── v1/
        ├── _staging/
        │   └── run_id=<YYYYMMDDTHHMMSSZ>-<full_git_sha>-<uuid4>/
        ├── runs/
        │   └── run_id=<YYYYMMDDTHHMMSSZ>-<full_git_sha>-<uuid4>/
        │       ├── nodes/
        │       ├── edges/
        │       │   └── internal/
        │       ├── reports/
        │       │   ├── input_validation.json
        │       │   ├── graph_validation.json
        │       │   ├── spark_materialization_summary.json
        │       │   └── graph_stats.json
        │       └── manifest/
        │           └── graph_manifest.json
        └── failed/
            └── run_id=<YYYYMMDDTHHMMSSZ>-<full_git_sha>-<uuid4>/
                ├── reports/
                ├── manifest/
                │   └── graph_manifest.json  # diagnostic only, when written
                └── failure.json
```

Thư mục gốc đầu ra đồ thị là đường dẫn đề xuất của nhóm. Các mục `output_files` trong manifest DE-07 là nguồn có hiệu lực cao nhất cho đường dẫn đầu vào. Mục đích chưa phân giải bắt buộc dùng tên `reference_targets_unresolved.jsonl`. Nếu thiếu mục khai báo hoặc thiếu tệp, bước preflight phải chặn lượt chạy. Luôn giữ tính bất biến của gói bàn giao nguồn.

Mỗi mã lượt chạy (`run_id`) có định dạng `YYYYMMDDTHHMMSSZ-<full_git_sha>-<uuid4>`. Mốc thời gian theo UTC, Git SHA là mã commit hiện tại của repository, và thành phần cuối là UUID4. Phải cấp phát mã này trước khi khởi tạo phiên Spark; nếu không thể xác minh Git SHA của repository, không được khởi chạy. Một `graph_manifest.json` thành công bắt buộc ghi nhận `code_revision` hợp lệ khớp với SHA nhúng trong `run_id`. Thiếu hoặc sai `code_revision` sẽ chặn việc công bố.

Pipeline tạo một thư mục staging duy nhất, từ chối nếu đường dẫn đích trong staging, `runs/` hoặc `failed/` đã tồn tại, và chỉ chuyển lượt chạy sang `runs/` sau khi kiểm tra đầu vào preflight, kiểm định đồ thị, ghi đầu ra và tạo `graph_manifest.json` đều thành công. Mọi lượt chạy bị chặn (`BLOCKED`) hoặc thất bại (`FAILED`) được lưu giữ trong `failed/` kèm dữ liệu chẩn đoán. Thư mục gốc đầu ra đồ thị được cấu hình không được trùng, chứa hoặc nằm bên trong thư mục gốc đầu vào do manifest khai báo; các đường dẫn chồng lấn sẽ chặn lượt chạy trước khi ghi bất kỳ đầu ra đồ thị nào. Phải chuẩn hóa đường dẫn cục bộ và HDFS trước khi so sánh thay vì chỉ so khớp tiền tố chuỗi.

## 3. Giao thức Staging và Công bố (Publish)

1. Trước khi khởi động Spark, sinh một `run_id` duy nhất theo định dạng `YYYYMMDDTHHMMSSZ-<full_git_sha>-<uuid4>`. Mốc thời gian theo UTC; từ chối khởi chạy nếu Git SHA hiện tại của repository bị thiếu hoặc không hợp lệ.
2. Phân giải nút, cạnh nội bộ và đích chưa phân giải từ manifest DE-07; xác minh checksum, dung lượng byte và số lượng bản ghi do manifest khai báo.
3. Chuẩn hóa thư mục gốc đầu ra đồ thị và thư mục gốc đầu vào do manifest khai báo. Nếu một trong hai trùng, chứa hoặc nằm trong thư mục kia, chặn ngay trước khi ghi đầu ra đồ thị.
4. Ghi các đầu ra ứng viên và báo cáo vào `graph/v1/_staging/run_id=...`.
5. Yêu cầu bắt buộc Data Contract `1.0.0`, `reference_direction_status=RESOLVED`, và `citing_paper_id -> cited_paper_id`.
6. Kiểm định mã hóa/schema JSONL và toàn bộ các bất biến của đồ thị. Cạnh có hướng trùng lặp, tự khuyên và đầu mút treo sẽ làm kiểm định thất bại; tuyệt đối không âm thầm xóa hoặc sửa. Các đích chưa phân giải chỉ dùng cho kiểm toán và không bao giờ trở thành nút hoặc cạnh nội bộ.
7. Tệp `graph_manifest.json` cho đồ thị công bố thành công chỉ được ghi khi đầy đủ metadata bắt buộc, `code_revision` là Git SHA hợp lệ khớp với `run_id`, và kết quả kiểm định là `SUCCESS` hoặc `PASS_WITH_WARNINGS`.
8. Đổi tên nguyên tử (atomic rename) thư mục staging sang `graph/v1/runs/run_id=...` trên cùng hệ thống tệp; kiểm tra kết quả đổi tên và thư mục đích.
9. Với các lượt chạy `BLOCKED` hoặc `FAILED`, pipeline có thể ghi một `graph_manifest.json` chẩn đoán trong staging trước khi chuyển lượt chạy cùng các tệp chẩn đoán vào `graph/v1/failed/run_id=...`. Một manifest nằm trong `failed/` chỉ phục vụ chẩn đoán; nó không đồng nghĩa một đồ thị hợp lệ đã được công bố. Không công bố lượt chạy.
10. Không bao giờ thay thế một thư mục `runs/run_id=...` đã tồn tại. Mỗi lần chạy lại phải nhận một `run_id` mới.

Tệp `data/manifests/aminer_dblp_v10_manifest.json` trong repository mô tả tệp nén đã tải về, không phải gói bàn giao DE-07 đã xử lý. Dữ liệu thăm dò `v1/` được giữ nguyên không chỉnh sửa ở trạng thái phi canonical; [Data Contract v1.0.0](../data/data-contract-v1.md) chính thức đã được phê duyệt (`2026-11-28`) và gói bàn giao canonical `v1.0.0` DE-07 đã được công bố tại `data/processed/aminer_dblp_v10/v2/manifest.json`, gỡ chặn cho Graph Construction (`DHieu2105`).

Thao tác đổi tên thư mục HDFS là ranh giới công bố (publish boundary). Không dùng một thư mục `latest` có thể thay đổi làm tham chiếu duy nhất; các tác vụ downstream phải chốt chính xác `run_id` từ manifest hoặc cấu hình điều phối.

<a id="4-file-format-and-partitioning"></a>
## 4. Định dạng tệp và phân vùng

- Định dạng đầu vào và đầu ra: JSONL, UTF-8, không BOM, chỉ dùng LF (không CRLF).
- Mọi nút đều chứa đủ các khóa đã phê duyệt, bao gồm `extra_fields_json`; giá trị của nó và `authors` có thể là `null`. Khi `authors` khác `null`, phải là mảng chuỗi.
- Cạnh nội bộ chỉ chứa `citing_paper_id` và `cited_paper_id`.
- Mục tiêu xấp xỉ 128 MiB JSONL chưa nén cho mỗi part đầu ra. Thiết lập `--target-part-mib` theo kích thước ưu tiên của cụm đích khi có khác biệt.
- Với mỗi tập dữ liệu, dùng số phân vùng ghi Spark là `max(1, min(record_count, ceil(verified_input_bytes / target_bytes)))`. Công thức này tạo ra 27 phân vùng nút và 23 phân vùng cạnh cho đầu vào V2 hiện tại ở cấu hình mặc định. Kích thước từng part dao động theo kích thước bản ghi và ranh giới phân vùng của Spark.
- Dùng `coalesce` khi giảm số phân vùng đầu vào, dùng `repartition` khi tăng số phân vùng và giữ nguyên khi số lượng bằng nhau. Giữ cấu trúc thư mục part của nút và cạnh ở dạng phẳng (flat). Manifest đồ thị ghi nhận kích thước mục tiêu đã chọn và số phân vùng ghi tại `outputs.partitioning`.
- Không bật nén một luồng gzip đơn khối. Chỉ được đưa nén/Parquet vào sau khi Tuân Ngô (`vantuann205`) và Hoàng Phong (`punnohoang`) xác nhận tính tương thích và manifest có ghi nhận định dạng cùng codec.

## 5. Báo cáo

| Tạo tác | Nội dung bắt buộc |
|---|---|
| `input_validation.json` | Đường dẫn đã phân giải từ manifest cho nút, cạnh nội bộ và đích chưa phân giải; danh tính manifest; dung lượng byte, checksum, số lượng bản ghi, kết quả kiểm tra JSONL/schema; trạng thái upstream |
| `graph_validation.json` | Tính duy nhất của nút, ID null/rỗng, cạnh trùng lặp, tự khuyên, đầu mút nguồn/đích treo, xác nhận loại trừ cạnh chưa phân giải, trạng thái |
| `spark_materialization_summary.json` | Application ID, chế độ thực thi và thời gian chạy, nguồn gốc dữ liệu, số dòng ghi thực tế quan sát được và bảng kiểm kê tệp part |
| `graph_stats.json` | Số nút, số cạnh ứng viên, số cạnh hợp lệ và số cạnh đã công bố, số tham chiếu chưa phân giải, mật độ và các bộ đếm kiểm định |
| `graph_manifest.json` | Phiên bản hợp đồng đồ thị/dữ liệu, mã/thời điểm lượt chạy, `code_revision`, phiên bản Spark/Hadoop/Python, đường dẫn/SHA-256 của manifest nguồn, tất cả đường dẫn đầu vào đã phân giải từ manifest kể cả đích chưa phân giải, đường dẫn/định dạng đầu ra, các số đếm và trạng thái kiểm định |

Mật độ (density) được tính theo công thức `|E| / (|V| × (|V| − 1))` đối với đồ thị đơn có hướng. Ghi `null` nếu có ít hơn hai nút hoặc nếu lượt chạy thất bại kiểm định. Xem [định nghĩa các chỉ số thống kê](graph_statistics_definitions.md).

## 6. Giao diện cho Downstream

- **Tuân Ngô (`vantuann205`) — Hadoop MapReduce:** đọc `nodes/part-*.json` và `edges/internal/part-*.json` từ manifest của một lượt chạy đã chốt bằng `TextInputFormat`. Phân tích mỗi giá trị văn bản thành một đối tượng JSON. Giữ các ID trích dẫn ở dạng chuỗi trong mapper. Xác nhận xem JSONL `TextInputFormat` đã đủ dùng hay cần một đầu ra xuất riêng định dạng TSV/SequenceFile có đánh phiên bản tường minh. Không âm thầm thay đổi định dạng đầu ra đồ thị canonical.
- **Hoàng Phong (`punnohoang`) — Ranking, Prediction & Evolution:** dùng `nodes_path` và `edges_path` từ cùng lượt chạy đó. Ghép (join) điểm đã tính vào nút theo khóa chuỗi `paper_id`. Cả trường nguồn và trường đích của cạnh đều ghép vào cùng khóa nút đó. Metadata của nút vẫn tách riêng và có thể ghép theo `paper_id`.
- **Project Lead/Airflow:** gọi tác vụ Spark với tham số đầu vào/đầu ra/lượt chạy tường minh. Tầng điều phối không được chứa logic biến đổi đồ thị.

<a id="7-decision-and-review-record"></a>
## 7. Hồ sơ quyết định và rà soát

| Hạng mục lựa chọn | Quyết định | Lý do |
|---|---|---|
| Biểu diễn đồ thị | `nodes/` cùng `edges/internal/` | Quét cạnh gọn nhẹ và tầng xếp hạng có thể ghép metadata khi cần. |
| Phiên bản đồ thị và thư mục gốc đầu ra | `/project/citation-network/v10/graph/v1/` | Quản lý phiên bản giao diện đồ thị độc lập với gói dữ liệu đã xử lý `v2`. |
| Cô lập lượt chạy | `_staging/`, `runs/`, và `failed/` kèm timestamp, commit SHA và UUID4 | Công bố bằng một lệnh đổi tên nguyên tử trên HDFS, bảo toàn truy xuất nguồn gốc và các lượt chạy trước. |
| Tuần tự hóa đầu ra | Kế thừa UTF-8 LF JSONL từ DE-04, giữ `null` tường minh và tệp part văn bản thuần | Spark và MapReduce cùng đọc chung một định dạng bản ghi bằng bộ đọc văn bản chuẩn. |
| Kích thước phân vùng | Mặc định mục tiêu 128 MiB, cấu hình được theo môi trường triển khai | Giới hạn số lượng part dựa trên dung lượng đầu vào đã xác minh mà không tạo một tệp đầu ra quá lớn. |

| Người rà soát | Xác nhận cần ghi nhận trong PR | Trạng thái trong hồ sơ này |
|---|---|---|
| Project Lead (`Dyu20705`) & DE-07 (`VuNgNgocBao04`) | Xác nhận đường dẫn gói bàn giao đầu vào `v2/` và bố cục đầu ra đồ thị HDFS (`/project/citation-network/v10/graph/v1/`) | `APPROVED` (Project Lead `Dyu20705` — `2026-11-29`) |
| Tuân Ngô (`vantuann205` — MapReduce) | Xác nhận các tệp part JSONL và ID chuỗi có hướng hoạt động tốt cho MapReduce | `READY FOR HANDOFF` (Bước tiếp theo: MapReduce) |
| Hoàng Phong (`punnohoang` — Ranking, Prediction & Evolution) | Xác nhận đường dẫn manifest lượt chạy và phép ghép metadata theo `paper_id` | `READY FOR HANDOFF` (Bước tiếp theo: Ranking & Evaluation) |

Trong lượt chạy khói (smoke run) trên WSL, Hadoop `TextInputFormat` đã đọc thành công cả 8 bản ghi cạnh JSONL từ HDFS. Spark ghép thành công cả hai đầu mút của toàn bộ 8 bản ghi với khóa nút `paper_id`.

Lượt chạy xác minh đầy đủ trên V2 cũng đã công bố thành công vào thư mục gốc kiểm thử HDFS trên WSL. Kết quả ghi nhận 3,079,007 nút và 25,166,994 cạnh hợp lệ, với không lỗi kiểm định nào. Đầu ra đã xác minh gồm 27 tệp part nút và 23 tệp part cạnh.

**Quyết định của Project Lead (`2026-11-29`):** Project Lead (`Dyu20705`) đã phê duyệt bản triển khai CG-02, bố cục lưu trữ HDFS và kết quả xác minh đầy đủ trên V2. Dự án chuyển sang giai đoạn tiếp theo: **Hadoop MapReduce (`vantuann205`)** và **Ranking, Prediction & Evolution (`punnohoang`)** tiêu thụ tệp `runs/run_id=.../manifest/graph_manifest.json` đã chốt.

Gói bàn giao V2 mang cùng `run_id` và các bản ghi JSONL với đường dẫn tương đối theo thư mục gốc của gói. Bên nhận có thể kiểm định các tệp part đã tải xuống và sao chép chúng lên hệ thống tệp dùng cho tác vụ MapReduce của mình. Xem [Hướng dẫn bàn giao di động](graph_handoff_to_mapreduce.md).

## 8. Kiểm tra một lượt chạy đã công bố

```bash
hdfs dfs -ls "$RUN"
hdfs dfs -cat "$RUN/manifest/graph_manifest.json"
```

Gán `RUN` bằng `published_path` của lượt chạy thành công. Xem [hướng dẫn chạy WSL và các bước chụp ảnh đồ thị](graph_construction_guide.md#6-chạy-v2-trên-wsl-và-xuất-ảnh-đồ-thị).
