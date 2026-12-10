# Hợp đồng Dữ liệu Đồ thị Trích dẫn (Citation Graph Data Contract)

**Người phụ trách:** Đức Hiếu (`DHieu2105`) — Graph Construction  
**Trạng thái:** `APPROVED` — Đồng bộ với [Data Contract v1.0.0](../data/data-contract-v1.md) (Project Lead `Dyu20705` — `2026-11-28`); sẵn sàng thực thi CG bằng `data/processed/aminer_dblp_v10/v2/`  
**Phiên bản hợp đồng đồ thị:** 1.0.0  
**Bộ dữ liệu:** AMiner DBLP-Citation-network V10

## 1. Mục đích và phạm vi

Hợp đồng này quy định biểu diễn đồ thị có hướng tối giản và ổn định dùng chung cho Spark Graph Construction, Hadoop MapReduce và Ranking & Evaluation. Đồ thị được biểu diễn bằng một tập dữ liệu nút và một tập dữ liệu danh sách cạnh có hướng. Danh sách cạnh là biểu diễn chính của đồ thị.

Tài liệu [DE-04 Data Contract v1.0.0](../data/data-contract-v1.md) đã được phê duyệt (`APPROVED — Project Lead Dyu20705 — 2026-11-28`) quy định schema canonical, chiều trích dẫn và định dạng tuần tự hóa. Gói bàn giao canonical DE-07 tại `data/processed/aminer_dblp_v10/v2/manifest.json` đã được xác minh và sẵn sàng cho bước kiểm tra tiền điều kiện (preflight) của Graph Construction. Xem [hướng dẫn xây dựng đồ thị](graph_construction_guide.md) về cách sử dụng gói bàn giao đã xử lý `v2`.

## 2. Ngữ nghĩa đồ thị

Đồ thị đơn có hướng được ký hiệu là `G = (V, E)`.

- `(V)` là tập hợp các giá trị `paper_id` hợp lệ, duy nhất trong đầu vào canonical `papers_clean.jsonl`.
- `(E)` là tập hợp các cặp trích dẫn nội bộ duy nhất mà cả hai đầu mút đều thuộc `(V)`.
- Một cạnh `u -> v` mang nghĩa **bài báo u trích dẫn bài báo v**.
- Các trường cạnh được tuần tự hóa là `citing_paper_id` và `cited_paper_id`.
- Một bài báo được bài báo khác tham chiếu sẽ không được tạo thành nút nếu nó không tồn tại trong tập đầu vào nút canonical.
- Các đích tham chiếu chưa phân giải/bên ngoài chỉ được lưu giữ trong dữ liệu kiểm toán upstream và bị loại khỏi `(E)`.

**Chiều trích dẫn đã phê duyệt:** `citing_paper_id -> cited_paper_id`; bài báo nguồn trích dẫn bài báo đích. Giá trị tương ứng trong manifest là `reference_direction_status=RESOLVED` và việc công bố yêu cầu một gói bàn giao DE-07 đã xác minh. Tuyệt đối không đảo ngược ánh xạ này.

## 3. Các tập dữ liệu đầu vào

Gói bàn giao DE-07 kỳ vọng bao gồm:

| Đầu vào logic | Tạo tác kỳ vọng | Mục đích sử dụng |
|---|---|---|
| Nút canonical | `papers_clean.jsonl` | Định nghĩa `(V)` và metadata của nút |
| Cạnh nội bộ có hướng | `citation_edges_internal.jsonl` | Định nghĩa tập ứng viên `(E)` trước khi kiểm định |
| Đích chưa phân giải | `reference_targets_unresolved.jsonl` | Chỉ kiểm toán; không bao giờ dùng để tạo nút đồ thị hoặc cạnh nội bộ |
| Manifest bàn giao | `manifest.json` | Nguồn gốc, phiên bản hợp đồng, trạng thái, dung lượng tệp, số lượng bản ghi và SHA-256 |
| Báo cáo chất lượng | `reports/data_quality/quality_summary.json` | Đối khớp và trạng thái chất lượng từ upstream |
| Bằng chứng chiều trích dẫn | `reports/reference_direction_evidence.json` | Chỉ là bằng chứng bổ trợ; không thay thế gói bàn giao DE-07 đã xác minh |

Phân giải toàn bộ đường dẫn đầu vào từ các mục `output_files` trong manifest DE-07. Mục đích chưa phân giải bắt buộc phải dùng tên tệp canonical `reference_targets_unresolved.jsonl`; nếu mục này vắng mặt hoặc tệp khai báo không khả dụng, phải chặn lượt chạy đồ thị (`BLOCKED`). Không suy diễn đường dẫn và không chấp nhận các tên cũ làm bí danh. `citation_edges_external.jsonl` và `reference_pairs_external_unresolved.jsonl` là đầu ra của phiên bản sinh dữ liệu cũ (legacy), không phải tệp thay thế hợp lệ nếu không có quy tắc chuyển đổi được phê duyệt.

## 4. Schema logic

### 4.1 Bản ghi nút

Mỗi bài báo là một đối tượng JSON, khóa chính là `paper_id`.

| Trường | Kiểu logic | Khả năng Null | Quy tắc |
|---|---|---|---|
| `paper_id` | string | NOT NULL | Định danh canonical duy nhất; giữ nguyên nguyên văn |
| `title` | string | NULL | Giữ nguyên giá trị từ upstream |
| `authors` | array<string> | NULL | Có thể null do upstream ghi nhận các bản ghi thiếu tác giả |
| `venue` | string | NULL | Giữ nguyên chuỗi rỗng tách biệt với `null` |
| `year` | integer | NULL | Giữ nguyên giá trị từ upstream |
| `n_citation_source` | integer | NULL | Chỉ là metadata nguồn; không phải bậc vào đồ thị |
| `abstract` | string | NULL | Giữ nguyên giá trị từ upstream |
| `metadata_quality_flags` | array<string> | NOT NULL | Mảng rỗng khi không có cờ; giữ nguyên các cờ từ upstream |
| `extra_fields_json` | string | NULL | Khóa bắt buộc hiện diện; giá trị có thể là `null` |

`authors` có thể là `null`; khi khác `null` phải là mảng chuỗi. Mọi bản ghi nút phải chứa đầy đủ tất cả các khóa schema, bao gồm `extra_fields_json`, ngay cả khi giá trị là `null`. Bảng này là tóm tắt tích hợp ở tầng đồ thị, không thay thế cho Data Contract chính thức.

### 4.2 Bản ghi cạnh có hướng

| Trường | Kiểu logic | Khả năng Null | Quy tắc |
|---|---|---|---|
| `citing_paper_id` | string | NOT NULL | Nút nguồn / bài báo trích dẫn |
| `cited_paper_id` | string | NOT NULL | Nút đích / bài báo được trích dẫn |

Ví dụ:

```json
{"citing_paper_id":"paper-A","cited_paper_id":"paper-B"}
```

Bản ghi này nghĩa là paper-A trích dẫn paper-B. Không bao giờ đảo ngược hai trường này ở bất kỳ tác vụ downstream nào.

## 5. Các bất biến của đồ thị (Graph Invariants)

Đồ thị được công bố phải thỏa mãn tất cả các điều kiện sau:

1. Mọi nút đều có `paper_id` khác `null` và không rỗng.
2. Các ID nút là duy nhất.
3. Mọi cạnh đều có ID nguồn và ID đích khác `null` và không rỗng.
4. Không tồn tại tự khuyên (`citing_paper_id != cited_paper_id`).
5. Không tồn tại cạnh có hướng trùng lặp.
6. Cả hai đầu mút của mọi cạnh đều tồn tại trong `(V)`.
7. Mỗi dòng kiểm toán (audit row) có `paper_id` nguồn thuộc tập nút canonical và `reference_id` không nằm trong `V`. Các dòng kiểm toán nằm hoàn toàn ngoài cả hai tập dữ liệu được công bố.
8. Các số đếm đối khớp hoàn toàn với manifest đầu vào và các báo cáo kiểm định.

Nếu bất kỳ bất biến nào thất bại — bao gồm cạnh có hướng trùng lặp, tự khuyên hoặc đầu mút treo (dangling endpoints) — lượt chạy sẽ nhận trạng thái `FAILED`/`BLOCKED`. Không âm thầm loại bỏ, khử trùng, sửa chữa hoặc đảo chiều các cạnh đầu vào không hợp lệ ở giai đoạn xây dựng đồ thị. Ghi nhận số lượng vi phạm và thông báo cho nhóm phụ trách upstream.

## 6. Tuần tự hóa và tính tương thích

- Định dạng trao đổi canonical: UTF-8 JSON Lines (JSONL), mỗi dòng vật lý là một đối tượng JSON hợp lệ.
- Không có UTF-8 BOM; các dòng chỉ dùng LF (`\n`), không dùng CRLF.
- Bảo toàn chính xác ID dạng chuỗi; không ép kiểu ID sang số.
- Sử dụng Spark schema tường minh; tuyệt đối không dùng suy diễn schema (`inferSchema`) trên toàn bộ tập dữ liệu.
- Không nén gzip một luồng đầu vào đơn khối; HDFS/Spark/Hadoop phải có thể chia khối dữ liệu.
- Lưu tách biệt metadata của nút khỏi bản ghi cạnh. Không bao giờ lặp lại title/authors/abstract trên từng cạnh.
- Spark kiểm tra ID và cạnh bằng các phép toán phân tán. Danh sách cạnh chính cùng tập nút tách biệt đủ đáp ứng các tác vụ downstream mà không cần danh sách kề, ma trận kề hay cơ sở dữ liệu đồ thị.
- Áp dụng [chính sách kích thước part](graph_storage_layout.md#4-file-format-and-partitioning) độc lập cho nút và cạnh.

Định dạng tuần tự hóa đầu ra cụ thể và thứ tự trường phải được thống nhất với Tuân Ngô (`vantuann205` — MapReduce) và Hoàng Phong (`punnohoang` — Ranking, Prediction & Evolution) trước khi đánh dấu hoàn thành phần triển khai.

## 7. Quản lý phiên bản

- `graph_contract_version` quản lý phiên bản giao diện đồ thị này độc lập với `data_contract_version` ở upstream.
- Các thay đổi phá vỡ tương thích đối với tên trường nút/cạnh, kiểu dữ liệu, chiều hoặc ngữ nghĩa yêu cầu phiên bản MAJOR mới và một thư mục phiên bản đầu ra mới.
- Mỗi lượt chạy đồ thị có một `run_id` duy nhất; tuyệt đối không ghi đè lên một lượt chạy đã công bố.
- Tệp `graph_manifest.json` trong thư mục `runs/` mô tả một đồ thị đã công bố thành công. Một lượt chạy `BLOCKED` hoặc `FAILED` có thể giữ lại tệp `graph_manifest.json` chẩn đoán trong `failed/`; tệp chẩn đoán đó không phải bằng chứng rằng một đồ thị hợp lệ đã được công bố.
- `graph_manifest.json` ghi nhận danh tính manifest nguồn và phiên bản hợp đồng. `input_validation.json` ghi nhận SHA-256, dung lượng byte và số dòng quan sát được cho từng đầu vào đồ thị.

## 8. Quyền sở hữu và bằng chứng bàn giao

| Hạng mục | Người phụ trách / rà soát | Trạng thái / bằng chứng |
|---|---|---|
| Các quyết định schema và chiều trích dẫn đã phê duyệt | Project Lead (`Dyu20705`) | `APPROVED` (`2026-11-28`) tại [data-contract-v1.md](../data/data-contract-v1.md) |
| Gói bàn giao canonical DE-07 | Ngọc Bảo (`VuNgNgocBao04`) / DE-07 | `COMPLETED` (`2026-11-28`) tại `data/processed/aminer_dblp_v10/v2/manifest.json` |
| Hợp đồng đồ thị và bố cục lưu trữ HDFS | Đức Hiếu (`DHieu2105`) | Tài liệu này và [graph_storage_layout.md](graph_storage_layout.md) |
| Đồng bộ MapReduce & Ranking/Prediction/Evolution | Project Lead (`Dyu20705`), Tuân Ngô (`vantuann205`), Hoàng Phong (`punnohoang`) | Project Lead xác nhận đã thống nhất offline (`2026-11-28`); sẵn sàng thực thi CG |

## 9. Cổng bàn giao và rà soát

1. [Data Contract v1.0.0](../data/data-contract-v1.md) đã được phê duyệt và có mặt trong repository.
2. `v1/` được phân loại là lượt chạy thăm dò/phi canonical và giữ nguyên không chỉnh sửa; `data/processed/aminer_dblp_v10/v2/` là gói bàn giao DE-07 canonical `v1.0.0` đã được phê duyệt.
3. `v2/papers_clean.jsonl` bao gồm `extra_fields_json`, `v2/manifest.json` khai báo `reference_targets_unresolved.jsonl`, `data_contract_version="1.0.0"`, `reference_direction_status="RESOLVED"`, và `invariants_check.all_passed=true`.
4. Graph Construction (Đức Hiếu — `DHieu2105`) đã hoàn thành CG-02 trên `v2/manifest.json` (3,079,007 nút và 25,166,994 cạnh nội bộ hợp lệ, 27 part nút / 23 part cạnh).
5. **Project Lead (`Dyu20705`) đã phê duyệt CG-02 (`2026-11-29`)** và cho phép chuyển sang giai đoạn tiếp theo: **MapReduce (`vantuann205`)** và **Ranking, Prediction & Evolution (`punnohoang`)** tiêu thụ manifest đồ thị đã chốt tại `runs/run_id=...`. Bước preflight của pipeline và [hồ sơ quyết định và rà soát](graph_storage_layout.md#7-decision-and-review-record) theo dõi việc nghiệm thu downstream tách biệt với kết quả kiểm định thành công.
