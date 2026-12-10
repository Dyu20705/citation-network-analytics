# Đề xuất Hợp đồng Dữ liệu — AMiner DBLP-Citation V10 (v1.0.0)

**TRẠNG THÁI: ĐÃ BỊ THAY THẾ (`SUPERSEDED`)** — Đã được phê duyệt chính thức thành [docs/data/data-contract-v1.md](data-contract-v1.md) (`v1.0.0`, được Project Lead `Dyu20705` phê duyệt ngày `2026-11-28`, `Asia/Ho_Chi_Minh`).

> [!IMPORTANT]
> Bản đề xuất này chỉ được lưu giữ nhằm mục đích tham khảo lịch sử. **Không** sử dụng bản nháp này làm đặc tả canonical; hãy tham chiếu [docs/data/data-contract-v1.md](data-contract-v1.md) như nguồn chân lý (source of truth) duy nhất.

---

## 1. Phạm vi và Mục đích

Tài liệu này đề xuất Hợp đồng Dữ liệu canonical (`v1.0.0`) giữa **Data Engineering (DE-05 / DE-06 / DE-07)** và các thành phần tiêu thụ phía sau (**Spark Graph Construction CG-EPIC**, **Hadoop MapReduce**, và **Ranking & Evaluation**).

- **Bộ dữ liệu nguồn:** AMiner DBLP-Citation-network V10 (`dblp-ref-0.json` .. `dblp-ref-3.json`).
- **Ngoài phạm vi:** Các chỉ số bậc đồ thị, PageRank, HITS, điểm xếp hạng, hoặc làm giàu metadata theo heuristic (ví dụ: suy đoán abstract bị thiếu hoặc chuẩn hóa tên venue).

---

## 2. Chính sách định danh bài báo

| Thuộc tính | Quy tắc hợp đồng |
|---|---|
| Trường canonical | `paper_id` (ánh xạ từ trường `id` gốc) |
| Kiểu dữ liệu | `string` (không bao giờ ép kiểu sang số nguyên/đối tượng UUID; giữ nguyên nguyên văn không cắt khoảng trắng) |
| Điều kiện hợp lệ | Phải hiện diện, khác null, `isinstance(id, str)` và `id.strip() != ""` |
| Xử lý ID không hợp lệ | Bản ghi lỗi nghiêm trọng -> cách ly vào `quarantine/records.jsonl` |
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

### Định nghĩa trường và Quy tắc kiểm định

| Trường | Nguồn gốc | Có thể Null | Chính sách Missing / Null / Empty / Invalid |
|---|---|---|---|
| `paper_id` | `id` | **Không** | Thiếu, `null`, không phải chuỗi hoặc chỉ gồm khoảng trắng -> cách ly bản ghi. |
| `title` | `title` | Có | Thiếu -> `null` (`MISSING_TITLE`); `null` -> `null` (`NULL_TITLE`); `""` -> `""` (`EMPTY_TITLE`); không phải chuỗi -> `null` (`INVALID_TITLE_TYPE`). Không bao giờ chỉnh sửa. |
| `authors` | `authors` | **Có** | Thiếu -> `null` (`MISSING_AUTHORS`, quan sát 4x trong V10); `null` -> `null` (`NULL_AUTHORS`); `[]` -> `[]` (`EMPTY_AUTHORS`); không phải danh sách hoặc phần tử không phải chuỗi -> `null` (`INVALID_AUTHORS_TYPE`). |
| `venue` | `venue` | Có | Thiếu -> `null` (`MISSING_VENUE`); `null` -> `null` (`NULL_VENUE`); `""` -> `""` (`EMPTY_VENUE`, quan sát 506,699x trong V10); không phải chuỗi -> `null` (`INVALID_VENUE_TYPE`). |
| `year` | `year` | Có | Thiếu -> `null` (`MISSING_YEAR`); `null` -> `null` (`NULL_YEAR`); bool/không phải int -> `null` (`INVALID_YEAR_TYPE`); int ngoài `[1800, 2030]` -> giữ số nguyên + cờ `OUT_OF_RANGE_YEAR` (tác vụ xếp hạng điều chỉnh theo năm phía sau phải lọc theo cờ này). |
| `n_citation_source` | `n_citation` | Có | Thiếu -> `null` (`MISSING_N_CITATION`); `null` -> `null` (`NULL_N_CITATION`); bool/không phải int -> `null` (`INVALID_N_CITATION_TYPE`); `< 0` -> `null` (`NEGATIVE_N_CITATION`); `0` -> giữ nguyên là `0`. Đặt tên là `n_citation_source` để phân biệt số trích dẫn do AMiner công bố với bậc vào tính từ đồ thị. |
| `abstract` | `abstract` / `abtract` | Có | Xem Mục 4 (Phân giải bí danh Abstract). |
| `metadata_quality_flags` | Dẫn xuất | **Không** | `["string"]` đã sắp xếp và khử trùng; `[]` khi không có vấn đề chất lượng. |
| `extra_fields_json` | Các khóa không xác định + `_raw_*` | Có | `null` khi không có trường không xác định/lỗi gốc; ngược lại là chuỗi JSON tuần tự hóa canonical (`json.dumps(..., sort_keys=True)`) để schema Spark/Hadoop duy trì kiểu tĩnh. |

*Đánh đổi về truy xuất nguồn gốc (provenance):* `source_file` và `line_number` là bắt buộc trong đầu ra `quarantine/` và được bỏ qua khỏi `papers_clean.jsonl` nhằm tránh tăng thêm ~150+ MB trên hơn 3 triệu nút; `paper_id` định danh duy nhất cho mỗi bản ghi.

---

## 4. Phân giải bí danh Abstract (`abstract` vs `abtract`)

1. Chỉ có `abstract` -> chuẩn hóa thành `abstract`.
2. Chỉ có `abtract` -> ánh xạ sang `abstract` và thêm cờ `ABSTRACT_FROM_ABTRACT_TYPO`.
3. Cả `abstract` và `abtract` cùng hiện diện:
   - Thêm cờ `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`.
   - Nếu giống nhau -> dùng `abstract`.
   - Nếu khác nhau -> ưu tiên chuỗi `abstract` hợp lệ khác rỗng (ngược lại dùng `abtract`), lưu giá trị còn lại vào `extra_fields_json`, và thêm `ABSTRACT_ABTRACT_CONFLICT` nếu cả hai đều khác rỗng và khác nhau.
4. Không có trường nào -> `abstract: null` kèm cờ `MISSING_ABSTRACT`.

---

## 5. Tóm tắt chính sách giá trị thiếu

- **Thiếu khóa (Missing key)** -> `null` + cờ `MISSING_<FIELD>`.
- **Giá trị JSON `null`** -> `null` + cờ `NULL_<FIELD>`.
- **Chuỗi rỗng `""` / mảng rỗng `[]`** -> giữ nguyên `""` / `[]` + cờ `EMPTY_<FIELD>`.
- **Giá trị số `0`** -> giữ nguyên là `0` và **không** gắn cờ lỗi.
- **Sai kiểu dữ liệu (Invalid type)** -> `null` + cờ `INVALID_<FIELD>_TYPE` + bảo toàn giá trị gốc trong `extra_fields_json`.

---

## 6. Chính sách xử lý trùng lặp

1. **Bài báo trùng lặp chính xác (Exact Duplicate Paper)** (cùng `paper_id`, trùng mã băm JSON canonical `json.dumps(obj, sort_keys=True, separators=(",", ":"))`): gộp thành 1 bản ghi canonical trong `papers_clean.jsonl`; tăng `exact_duplicate_records`.
2. **Bài báo trùng lặp xung đột (Conflicting Duplicate Paper)** (cùng `paper_id`, khác mã băm JSON canonical): **không dùng first-wins/last-wins**. Cách ly **mọi** lần xuất hiện vào `quarantine/records.jsonl` với lý do `DUPLICATE_ID_CONFLICT`; loại bỏ `paper_id` khỏi `papers_clean.jsonl`.
3. **Tham chiếu trùng lặp trong cùng một bài báo**: khử trùng theo ngữ nghĩa đồ thị đơn; giữ lần xuất hiện đầu tiên, cách ly các lần lặp lại tiếp theo vào `quarantine/reference_entries.jsonl` với lý do `DUPLICATE_REFERENCE`.
4. **Cạnh trích dẫn có hướng trùng lặp**: được ngăn chặn thông qua khử trùng bài báo chấp nhận (quy tắc 1) và khử trùng tham chiếu trong từng bài báo (quy tắc 3).

---

## 7. Ngữ nghĩa tham chiếu trích dẫn và Chiều cạnh

### Tóm tắt bằng chứng (AMiner DBLP V10)
- **Mơ hồ trong tài liệu gốc:** Một số bảng mô tả của AMiner V10 ghi nhãn `references` là `"citing papers' ID"`, trong khi các ví dụ JSON V10 và tài liệu DBLP-Citation lịch sử mô tả `references` là ID của các bài báo *được tham chiếu bởi* bài báo hiện tại.
- **Tính nhất quán thống kê ở lượt chạy đầu tiên (25,166,994 cặp nội bộ):**
  - `paper_year > ref_year`: **95.91%** (`24,138,044`)
  - `paper_year == ref_year`: **3.39%** (`852,869`)
  - `paper_year < ref_year`: **0.70%** (`176,081`)
  - Tổng hợp `paper_year >= ref_year`: **99.30%** (so với chỉ **4.09%** cho cách diễn giải ngược lại).
  - `n_citation == 0` kèm `references` không rỗng: **463,764** bài báo (nhất quán với việc bài báo chưa được ai trích dẫn vẫn có danh mục tài liệu tham khảo đi ra).

### Quy tắc hợp đồng (Đang chờ Project Lead phê duyệt tại thời điểm đề xuất)
- **Quy ước khuyến nghị:** `paper_id -> reference_id` ánh xạ thành `citing_paper_id -> cited_paper_id`.
- **Quy tắc cổng kiểm soát (Gating Rule):** Cho đến khi Project Lead chính thức phê duyệt quy ước này trong DE-04, `reference_direction_status` BẮT BUỘC giữ nguyên `"UNRESOLVED"`, chỉ được xuất `reference_pairs_internal_unoriented.jsonl` (`{"paper_id", "reference_id"}`), và việc tạo tệp cạnh có hướng `citation_edges_internal.jsonl` bị **BLOCKED**.

---

## 8. Chính sách Tham chiếu nội bộ vs Chưa phân giải

- **Tham chiếu nội bộ:** Cả `paper_id` và `reference_id` đều tồn tại trong tập nút canonical được chấp nhận (`papers_clean.jsonl`). Được xuất ra `citation_edges_internal.jsonl` (khi đã phê duyệt) hoặc `reference_pairs_internal_unoriented.jsonl`.
- **Đích tham chiếu chưa phân giải:** `reference_id` là chuỗi ID hợp lệ không phải tự tham chiếu và không có mặt trong `papers_clean.jsonl` (do thiếu trong bộ dữ liệu thô hoặc bị cách ly vì `DUPLICATE_ID_CONFLICT`). **Tuyệt đối không** tạo giả nút bài báo. Được xuất ra `reference_targets_unresolved.jsonl` (ưu tiên hơn `citation_edges_external.jsonl` vì tên cũ khẳng định quá mức nguồn gốc bên ngoài).
- **Mục tham chiếu bị cách ly:** `INVALID_REFERENCE_ID`, `SELF_REFERENCE`, `DUPLICATE_REFERENCE`, `INVALID_REFERENCES_TYPE` -> `quarantine/reference_entries.jsonl`.

### Schema cạnh và cách ly Canonical
- **Cạnh nội bộ có hướng (`citation_edges_internal.jsonl`):** `{"citing_paper_id": "string", "cited_paper_id": "string"}`
- **Tham chiếu chưa phân giải (`reference_targets_unresolved.jsonl`):** `{"paper_id": "string", "reference_id": "string"}` (hoặc `{"citing_paper_id": "string", "cited_paper_id": "string"}` khi chiều được phê duyệt)
- **Cách ly bài báo (`quarantine/records.jsonl`):** `{"reason": "string", "source_file": "string", "line_number": "integer", "paper_id": "string|null", "raw_record": "string"}`
- **Cách ly tham chiếu (`quarantine/reference_entries.jsonl`):** `{"reason": "string", "paper_id": "string", "source_file": "string", "line_number": "integer", "reference_index": "integer|null", "raw_reference": "any"}`

---

## 9. Tuần tự hóa, Chất lượng, Manifest và Phiên bản

- **Định dạng:** Văn bản thuần UTF-8 JSONL (không BOM), kết thúc dòng `\n`, 1 đối tượng JSON mỗi dòng vật lý, chia khối được trên Spark/Hadoop.
- **Tính xác định:** Các tệp đầu vào sắp xếp theo tên tệp; xử lý tuần tự từng dòng; `metadata_quality_flags` được sắp xếp; đầu vào + parser + phiên bản hợp đồng giống hệt nhau tạo ra đầu ra dữ liệu giống hệt từng byte.
- **Tóm tắt chất lượng (`reports/data_quality/quality_summary.json`):** Phải gồm đối khớp dòng, đối khớp tham chiếu, số đếm chất lượng theo trường, số đếm tổng hợp `metadata_quality_flags`, min/max của `year`, min/max/số lượng bằng 0 của `n_citation`, và `invariants_check`.
- **Manifest (`manifest.json`):** Phải gồm `dataset_name`, `dataset_version`, `parser_version`, `data_contract_version`, `reference_direction_status`, `reference_direction_convention`, `input_files` (kích thước, SHA-256, số dòng), `output_files` (số bản ghi, kích thước byte, SHA-256), `processing_timestamp`, `processing_status`, và `known_warnings`.
- **Quản lý phiên bản:** Semantic versioning (`MAJOR.MINOR.PATCH`). Thay đổi phá vỡ tương thích về schema/chiều cạnh phải tăng `MAJOR` và ghi vào thư mục phiên bản đầu ra mới (ví dụ: `v2/`).
