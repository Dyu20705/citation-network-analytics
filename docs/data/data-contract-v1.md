# Canonical Data Contract — AMiner DBLP-Citation V10 (v1.0.0)

**Trạng thái:** `APPROVED`  
**Phiên bản hợp đồng:** `1.0.0` (`data_contract_version = 1.0.0`)  
**Người phê duyệt:** Project Lead (`Dyu20705`)  
**Ngày phê duyệt:** `2026-11-28`  
**Múi giờ:** `Asia/Ho_Chi_Minh` (`+07:00`)  
**Phạm vi phê duyệt:** Schema dữ liệu canonical DE-04, chính sách chuẩn hóa, ngữ nghĩa trích dẫn, chính sách xử lý trùng lặp, xử lý tham chiếu chưa phân giải và quy tắc tuần tự hóa.  
**Hồ sơ quyết định:** [contract_decision_matrix.md](..\..\reports\data\contract_decision_matrix.md)

> [!NOTE]
> Tài liệu này là nguồn chân lý (source of truth) duy nhất có hiệu lực cho việc trao đổi dữ liệu canonical AMiner DBLP-Citation V10. Việc thống nhất tương thích đầu ra giữa các thành viên downstream gồm Ngọc Bảo (`VuNgNgocBao04` — DE), Đức Hiếu (`DHieu2105` — Graph Construction), Tuân Ngô (`vantuann205` — MapReduce) và Hoàng Phong (`punnohoang` — Ranking, Prediction & Evolution) được theo dõi tách biệt với phê duyệt của Project Lead (`Dyu20705`).

---

## 1. Phạm vi và Mục đích

Hợp đồng này quy định giao diện dữ liệu canonical (`v1.0.0`) giữa **Data Engineering (DE-05 / DE-06 / DE-07)** và các thành phần tiêu thụ phía sau (**Spark Graph Construction CG-EPIC**, **Hadoop MapReduce**, và **Ranking & Evaluation**).

- **Bộ dữ liệu nguồn:** AMiner DBLP-Citation-network V10 (`dblp-ref-0.json` .. `dblp-ref-3.json`).
- **Trong phạm vi:** Các nút bài báo canonical, các cạnh trích dẫn nội bộ có hướng, các cặp tham chiếu chưa phân giải chỉ phục vụ kiểm toán, schema cách ly (`quarantine`), báo cáo chất lượng, yêu cầu manifest và quy tắc tuần tự hóa JSONL.
- **Ngoài phạm vi:** Các chỉ số bậc đồ thị (`in_degree`, `out_degree`), PageRank, HITS, điểm xếp hạng, hoặc làm giàu metadata theo kinh nghiệm/heuristic (ví dụ: suy đoán abstract bị thiếu hoặc chuẩn hóa tên venue).

---

## 2. Chính sách định danh bài báo

| Thuộc tính | Quy tắc hợp đồng |
|---|---|
| Trường canonical | `paper_id` (ánh xạ từ trường `id` gốc) |
| Kiểu dữ liệu | `string` (không bao giờ ép kiểu sang số nguyên/đối tượng UUID; giữ nguyên nguyên văn không cắt khoảng trắng) |
| Điều kiện hợp lệ | Phải hiện diện, khác null, `isinstance(id, str)` và `id.strip() != ""` |
| Xử lý ID không hợp lệ | Bản ghi lỗi nghiêm trọng được cách ly vào `quarantine/records.jsonl` |
| Xung đột ID trùng lặp | Mọi bản ghi mang cùng `paper_id` nhưng khác nội dung JSON canonical đều bị cách ly (`DUPLICATE_ID_CONFLICT`) và bị loại khỏi `papers_clean.jsonl` |

---

## 3. Schema `PaperRecord` Canonical (`papers_clean.jsonl`)

Mỗi dòng trong `papers_clean.jsonl` biểu diễn một nút bài báo duy nhất và không xung đột:

```json
{
  "paper_id": "string (required, non-null)",
  "title": "string | null",
  "authors": ["string"] | null,
  "venue": "string | null",
  "year": "integer | null",
  "n_citation_source": "integer | null",
  "abstract": "string | null",
  "metadata_quality_flags": ["string (required, non-null)"],
  "extra_fields_json": "string | null"
}
```

### Quy tắc kiểm định theo từng trường

| Trường | Nguồn gốc | Có thể Null | Chính sách kiểm định và chuẩn hóa |
|---|---|---|---|
| `paper_id` | `id` | **Không** | Thiếu, `null`, không phải chuỗi hoặc chỉ gồm khoảng trắng -> cách ly bản ghi vào `quarantine/records.jsonl`. Giữ nguyên nguyên văn. |
| `title` | `title` | Có | Thiếu -> `null` (`MISSING_TITLE`); `null` -> `null` (`NULL_TITLE`); `""` -> `""` (`EMPTY_TITLE`); không phải chuỗi -> `null` (`INVALID_TITLE_TYPE`, giữ giá trị gốc trong `extra_fields_json`). Không bao giờ chỉnh sửa nội dung. |
| `authors` | `authors` | **Có** | `array<string> \| null`. Thiếu -> `null` (`MISSING_AUTHORS`); `null` -> `null` (`NULL_AUTHORS`); `[]` -> `[]` (`EMPTY_AUTHORS`); không phải danh sách hoặc có phần tử không phải chuỗi -> `null` (`INVALID_AUTHORS_TYPE`, giữ giá trị gốc trong `extra_fields_json`). Khi thiếu `authors`, bắt buộc giữ `null`, tuyệt đối không tự chuyển thành `[]`. |
| `venue` | `venue` | Có | Thiếu -> `null` (`MISSING_VENUE`); `null` -> `null` (`NULL_VENUE`); `""` -> `""` (`EMPTY_VENUE`); không phải chuỗi -> `null` (`INVALID_VENUE_TYPE`, giữ giá trị gốc trong `extra_fields_json`). |
| `year` | `year` | Có | Số nguyên hoặc `null`. Giá trị boolean (`true`/`false`) bị loại khỏi kiểu số nguyên hợp lệ (`INVALID_YEAR_TYPE`). Thiếu -> `null` (`MISSING_YEAR`); `null` -> `null` (`NULL_YEAR`); không phải số nguyên -> `null` (`INVALID_YEAR_TYPE`, giữ giá trị gốc trong `extra_fields_json`). Số nguyên ngoài đoạn `[1800, 2030]` vẫn được giữ nguyên là số nguyên kèm cờ `OUT_OF_RANGE_YEAR`; các tác vụ xếp hạng điều chỉnh theo năm ở phía sau phải loại trừ các bản ghi mang cờ `OUT_OF_RANGE_YEAR`. |
| `n_citation_source` | `n_citation` | Có | Số nguyên hoặc `null`. Giá trị boolean (`true`/`false`) bị loại khỏi kiểu số nguyên hợp lệ (`INVALID_N_CITATION_TYPE`). Thiếu -> `null` (`MISSING_N_CITATION`); `null` -> `null` (`NULL_N_CITATION`); không phải số nguyên -> `null` (`INVALID_N_CITATION_TYPE`, giữ giá trị gốc trong `extra_fields_json`); `< 0` -> `null` (`NEGATIVE_N_CITATION`); `0` -> giữ nguyên là `0` và không gắn cờ lỗi. Biểu thị metadata nguồn từ AMiner, không phải bậc vào (`in_degree`) tính từ đồ thị. |
| `abstract` | `abstract` / `abtract` | Có | `string \| null`. Phân giải theo Mục 5 (Phân giải bí danh `abstract` vs `abtract`). |
| `metadata_quality_flags` | Dẫn xuất | **Không** | `array<string>` đã sắp xếp và khử trùng; giá trị là `[]` khi không có vấn đề chất lượng. |
| `extra_fields_json` | Các khóa không xác định + giá trị gốc không hợp lệ | Có | `string \| null`. Mọi `PaperRecord` canonical bắt buộc có trường này. Giá trị là `null` khi không có trường bổ sung; ngược lại là chuỗi JSON tuần tự hóa xác định với khóa đã sắp xếp (`json.dumps(..., sort_keys=True)`). Giúp bảo toàn các trường nguồn không xác định và giá trị gốc sai kiểu mà không làm lộ cấu trúc lồng ghép tùy ý buộc Spark phải suy diễn schema động. |

### Chính sách truy xuất nguồn gốc (D8)

- **Không** thêm `source_file` và `line_number` vào từng `PaperRecord` canonical trong `papers_clean.jsonl` (tránh phình dung lượng lưu trữ không cần thiết trên hơn ba triệu bản ghi canonical).
- `paper_id` định danh duy nhất cho mỗi bản ghi được chấp nhận.
- Thông tin truy xuất nguồn gốc đầy đủ (`source_file`, `line_number`, `raw_record`) là bắt buộc trong các bản ghi cách ly (`quarantine/records.jsonl` và `quarantine/reference_entries.jsonl`).

---

## 4. Chính sách Missing / Null / Empty / Invalid

Schema canonical bảo toàn nghiêm ngặt sự phân biệt ngữ nghĩa giữa các trạng thái thiếu và rỗng:

- **Thiếu khóa (Missing key)** -> `null` + cờ `MISSING_<FIELD>`.
- **Giá trị JSON `null`** -> `null` + cờ `NULL_<FIELD>`.
- **Chuỗi rỗng `""` / mảng rỗng `[]`** -> giữ nguyên `""` / `[]` + cờ `EMPTY_<FIELD>`.
- **Giá trị số `0`** -> giữ nguyên là `0` và **không** gắn cờ lỗi.
- **Sai kiểu dữ liệu (Invalid type)** -> `null` + cờ `INVALID_<FIELD>_TYPE` + bảo toàn giá trị gốc trong `extra_fields_json`.

---

## 5. Phân giải bí danh Abstract (`abstract` vs `abtract`)

Trường canonical: `abstract: string | null`. Không được âm thầm loại bỏ bất kỳ giá trị nguồn nào.

1. Chỉ có `abstract` -> giữ nguyên làm `abstract` (áp dụng quy tắc kiểm định chuẩn cho string/null/empty).
2. Chỉ có `abtract` -> ánh xạ sang `abstract` và thêm cờ `ABSTRACT_FROM_ABTRACT_TYPO`.
3. Cả hai cùng tồn tại và giống nhau -> ưu tiên `abstract` và thêm cờ `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`.
4. Cả hai cùng tồn tại nhưng khác nhau -> ưu tiên `abstract` hợp lệ khác rỗng; ngược lại dùng `abtract`. Lưu giá trị còn lại vào `extra_fields_json` và thêm cờ `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`.
5. Thêm cờ `ABSTRACT_ABTRACT_CONFLICT` khi cả hai đều khác rỗng và khác nhau.
6. Không có trường nào -> `abstract: null` kèm cờ `MISSING_ABSTRACT`.

---

## 6. Xử lý trùng lặp

1. **Bài báo trùng lặp chính xác (Exact Duplicate Paper):**
   - Xác định tính trùng khớp bằng tuần tự hóa JSON canonical và mã băm.
   - Giữ lại một bản ghi canonical duy nhất trong `papers_clean.jsonl`.
   - Tăng bộ đếm `exact_duplicate_records`.
2. **ID trùng lặp có xung đột (Conflicting Duplicate ID):**
   - Cách ly **mọi** lần xuất hiện của ID xung đột vào `quarantine/records.jsonl` với lý do `DUPLICATE_ID_CONFLICT`.
   - Loại bỏ toàn bộ ID xung đột khỏi tập nút canonical (`papers_clean.jsonl`).
   - **Tuyệt đối không** áp dụng quy tắc first-wins hoặc last-wins.
3. **Tham chiếu trùng lặp trong cùng một bài báo:**
   - Giữ một lần xuất hiện trong biểu diễn cạnh được chấp nhận.
   - Cách ly các lần xuất hiện lặp lại tiếp theo vào `quarantine/reference_entries.jsonl` với lý do `DUPLICATE_REFERENCE`.
   - Bảo toàn số lượng ghi nhận trong báo cáo chất lượng (`reports/data_quality/quality_summary.json`).
4. **Tự tham chiếu và Tham chiếu không hợp lệ:**
   - Tự tham chiếu (`paper_id == reference_id`) và tham chiếu không hợp lệ (`INVALID_REFERENCE_ID`, `INVALID_REFERENCES_TYPE`) phải bị loại khỏi đầu ra cạnh và cách ly vào `quarantine/reference_entries.jsonl` kèm mã lý do rõ ràng và số đếm đối khớp.

---

## 7. Chiều trích dẫn và Bằng chứng thực nghiệm

### Quy ước đã phê duyệt (D1)

```text
paper_id -> reference_id
           |
           v
citing_paper_id -> cited_paper_id
```

- **Ý nghĩa:** Bài báo A tham chiếu Bài báo B nghĩa là **Bài báo A trích dẫn Bài báo B**.
- **Các trường Manifest:**
  ```json
  {
    "reference_direction_status": "RESOLVED",
    "reference_direction_convention": "citing_paper_id -> cited_paper_id"
  }
  ```

### Bằng chứng thực nghiệm được bảo lưu trong hợp đồng

Trên tổng số **25,166,994** cặp tham chiếu nội bộ trong AMiner DBLP-Citation V10:
- `paper_year > ref_year`: **95.91%** (`24,138,044`)
- `paper_year == ref_year`: **3.39%** (`852,869`)
- `paper_year < ref_year`: **0.70%** (`176,081`)
- Tổng nhất quán theo trình tự thời gian (`paper_year >= ref_year`): **99.30%**
- **463,764** bài báo có `n_citation = 0` trong khi `references` không rỗng.

> [!IMPORTANT]
> Các phép đo này là bằng chứng thực nghiệm mạnh, không phải chứng minh toán học cho chiều trích dẫn. Phê duyệt của Project Lead (`2026-11-28`) xác lập `citing_paper_id -> cited_paper_id` là quy ước có hiệu lực chính thức cho dự án này.

---

## 8. Chính sách Tham chiếu nội bộ và Tham chiếu chưa phân giải

- **Cạnh trích dẫn nội bộ có hướng (`citation_edges_internal.jsonl`):**
  - Cả `citing_paper_id` và `cited_paper_id` đều tồn tại trong tập nút canonical được chấp nhận (`papers_clean.jsonl`).
  - Được khử trùng theo ngữ nghĩa đồ thị đơn (không có cạnh có hướng trùng lặp, không có tự khuyên).
  - Schema:
    ```json
    {
      "citing_paper_id": "string",
      "cited_paper_id": "string"
    }
    ```
- **Tham chiếu chưa phân giải (`reference_targets_unresolved.jsonl`):**
  - Tên tệp canonical: `reference_targets_unresolved.jsonl` (**không** sử dụng `citation_edges_external.jsonl` làm tên chính thức).
  - Lý do: Một đích tham chiếu không tồn tại trong tập nút không chứng minh đó là bài báo bên ngoài; nó có thể chỉ đơn giản bị thiếu trong bộ dữ liệu hoặc đã bị cách ly (`DUPLICATE_ID_CONFLICT`).
  - Schema:
    ```json
    {
      "paper_id": "string",
      "reference_id": "string"
    }
    ```
  - **Quy tắc chỉ kiểm toán (Audit-Only):** Bộ dữ liệu này chỉ phục vụ kiểm toán và **tuyệt đối không** được dùng để tạo nút đồ thị hay cạnh đồ thị nội bộ.

---

## 9. Schema Cách ly (`Quarantine`)

- **Cách ly bài báo (`quarantine/records.jsonl`):**
  ```json
  {
    "reason": "string",
    "source_file": "string",
    "line_number": 1,
    "paper_id": "string",
    "raw_record": "string"
  }
  ```
  *(Lưu ý: `paper_id` có thể là `null` khi bị thiếu hoặc không thể phân tích trong các bản ghi lỗi định dạng; `line_number` là số nguyên bắt đầu từ 1.)*
- **Cách ly tham chiếu (`quarantine/reference_entries.jsonl`):**
  ```json
  {
    "reason": "string",
    "paper_id": "string",
    "source_file": "string",
    "line_number": 1,
    "reference_index": 0,
    "raw_reference": "any"
  }
  ```
  *(Lưu ý: `reference_index` là số nguyên hoặc `null` khi bản thân trường `references` có kiểu dữ liệu không hợp lệ.)*

---

## 10. Yêu cầu Báo cáo chất lượng và Manifest

### Báo cáo chất lượng (`reports/data_quality/quality_summary.json`)

Phải bao gồm:
- Đối khớp dòng (`total_physical_lines = blank_lines + malformed_json_records + invalid_json_type_records + missing_or_invalid_paper_id_records + accepted_unique_papers + exact_duplicate_records + conflicting_duplicate_records`).
- Đối khớp tham chiếu (`total_reference_entries = internal_reference_pairs + unresolved_reference_pairs + invalid_reference_entries + duplicate_reference_occurrences + self_reference_occurrences`).
- Số đếm chất lượng theo từng trường (`valid`, `missing`, `null`, `empty`, `invalid_type`, cùng các số đếm ngoài miền/âm khi áp dụng).
- Số đếm tổng hợp cho `metadata_quality_flags` (gồm `ABSTRACT_FROM_ABTRACT_TYPO`, `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`, `ABSTRACT_ABTRACT_CONFLICT`, `OUT_OF_RANGE_YEAR`, `NEGATIVE_N_CITATION`, v.v.).
- Thống kê min/max của `year` và min/max/số lượng bằng 0 của `n_citation`.
- `invariants_check` với trạng thái boolean pass/fail tường minh.

### Manifest (`manifest.json`)

Phải bao gồm:
- `dataset_name`, `dataset_version`, `parser_version`
- `data_contract_version`: `"1.0.0"`
- `reference_direction_status`: `"RESOLVED"`
- `reference_direction_convention`: `"citing_paper_id -> cited_paper_id"`
- `input_files` (tên tệp, kích thước theo byte, SHA-256, số dòng)
- `output_files` (tên tệp, số bản ghi, kích thước theo byte, SHA-256)
- `processing_timestamp`, `processing_status` và `known_warnings`

---

## 11. Yêu cầu tuần tự hóa JSONL (D9)

- **Định dạng:** Văn bản thuần UTF-8 JSONL.
- **Mã hóa và kết thúc dòng:** Không BOM; chỉ dùng ký tự xuống dòng LF (`\n`); chính xác một đối tượng JSON trên mỗi dòng vật lý.
- **Khả năng chia tách (Splittability):** Văn bản thuần, có thể chia khối cho Hadoop MapReduce và Apache Spark. **Không** dùng một luồng gzip đơn khối làm đầu vào mặc định cho Hadoop/Spark.
- **Toàn vẹn định danh:** Giữ nguyên văn các định danh dạng chuỗi (`paper_id`, `citing_paper_id`, `cited_paper_id`, `reference_id`).
- **Tính xác định (Determinism):** Đầu ra xác định khi đầu vào, phiên bản parser và phiên bản hợp đồng giống nhau (các tệp đầu vào sắp xếp theo tên tệp, xử lý tuần tự từng dòng, `metadata_quality_flags` đã sắp xếp, các khóa trong `extra_fields_json` đã sắp xếp).

---

## 12. Chính sách quản lý phiên bản (D10)

- Phiên bản chính thức hiện tại: `data_contract_version = 1.0.0` (Semantic Versioning `MAJOR.MINOR.PATCH`).
- Các thay đổi phá vỡ tương thích đối với schema, kiểu trường, trường bắt buộc hoặc chiều trích dẫn đòi hỏi phiên bản `MAJOR` mới và một thư mục đầu ra phiên bản mới.
- **Không** âm thầm sửa đổi một hợp đồng canonical đã công bố.

---

## 13. Phân định trách nhiệm Upstream & Downstream

| Nhóm / Vai trò | Trách nhiệm |
|---|---|
| **Data Engineering (Upstream: DE-05 / DE-06 / DE-07)** | Triển khai parser streaming, quy tắc làm sạch và cách ly; xuất đầu ra JSONL canonical `1.0.0`, `quality_summary.json` và `manifest.json` vào thư mục đầu ra có đánh phiên bản. |
| **Graph Construction (Downstream: CG-EPIC)** | Kiểm định `manifest.json` (`1.0.0`, `RESOLVED`) trong CG-01; đọc `papers_clean.jsonl` và `citation_edges_internal.jsonl` bằng Spark schema tường minh khớp với Mục 3 và Mục 8; coi `reference_targets_unresolved.jsonl` chỉ phục vụ kiểm toán. |
| **Hadoop MapReduce & Ranking (Downstream)** | Tiêu thụ các nút/cạnh canonical theo quy ước `citing_paper_id -> cited_paper_id`; loại trừ bản ghi mang cờ `OUT_OF_RANGE_YEAR` trong xếp hạng điều chỉnh theo năm; coi `n_citation_source` là metadata từ AMiner thay vì bậc vào của đồ thị. |
