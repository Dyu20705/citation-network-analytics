# Báo cáo Kiểm toán Lượt Xử lý Đầy đủ Đầu tiên — AMiner DBLP-Citation V10

**Ngày kiểm toán:** 2026-11-27  
**Đầu ra lượt chạy được kiểm toán:** `data/processed/aminer_dblp_v10/v1/` (lượt chạy thăm dò trước hợp đồng; **không phải** canonical `v1.0.0`)  
**Mốc thời gian Manifest:** `2026-11-27T15:07:20.021680+00:00`  
**Phiên bản Parser:** `1.0.0` (`scripts/prepare_graph_data.py`, `scripts/aminer_v10/*`)  
**Hợp đồng được phê duyệt sau đó:** [data-contract-v1.md](..\..\docs\data\data-contract-v1.md) (`v1.0.0`, phê duyệt `2026-11-28`)

---

## 1. Tóm tắt điều hành

Lượt chạy xử lý đầy đủ đầu tiên trên AMiner DBLP-Citation-network V10 đã hoàn tất với `processing_status: "SUCCESS"` trên toàn bộ 4 tệp JSONL thô (~4.38 GB tổng cộng) và vượt qua cả 4 bất biến đối khớp tự động (`invariants_check.all_passed = true`).

**Các phát hiện chính đã xác nhận:**
- **3,079,007** dòng vật lý đã được xử lý với **0** dòng trống, **0** dòng JSON lỗi định dạng, **0** ID không hợp lệ và **0** ID bài báo trùng lặp/xung đột.
- **25,166,994** mục tham chiếu đã được xử lý; **100%** (`25,166,994`) phân giải thành các bài báo nội bộ được chấp nhận trong tập 3,079,007 nút, với **0** đích chưa phân giải/bên ngoài, **0** tự tham chiếu và **0** tham chiếu lặp trong cùng một bài báo.
- **Khoảng trống độ đầy đủ metadata** được ghi nhận ở `authors` (4 thiếu), `venue` (506,699 chuỗi rỗng `""`, 16.46%), `abstract` (530,475 thiếu, 17.23%) và `references` (362,865 thiếu + 212,019 mảng rỗng `[]`, 18.67%).
- **Chiều trích dẫn** tại thời điểm kiểm toán vẫn là `UNRESOLVED` chờ Project Lead phê duyệt DE-04, mặc dù bằng chứng thống kê nghiêng rất mạnh về `paper_id -> reference_id` (`citing_paper_id -> cited_paper_id`) với độ nhất quán trật tự năm đạt **99.30%** (`paper_year >= ref_year`) trên toàn bộ 25,166,994 cặp.

**Đánh giá tổng thể:** Lượt chạy đầu tiên **vững chắc về mặt chẩn đoán** để hiểu cấu trúc bộ dữ liệu V10, được tạo ra theo quy tắc nháp trước hợp đồng, và **tuyệt đối KHÔNG được coi hay gắn nhãn hồi tố là gói bàn giao canonical `v1.0.0`**. Sau khi Project Lead phê duyệt [data-contract-v1.md](..\..\docs\data\data-contract-v1.md) ngày `2026-11-28`, các khoảng trống triển khai nêu tại Mục 5 phải được xử lý trước khi thực thi lượt chạy đầy đủ thứ hai vào một thư mục đầu ra phiên bản mới.

---

## 2. Rà soát mã nguồn triển khai (`scripts/aminer_v10/`)

Các tệp đã rà soát:
- [scripts/prepare_graph_data.py](..\..\scripts\prepare_graph_data.py)
- [scripts/aminer_v10/pipeline.py](..\..\scripts\aminer_v10\pipeline.py)
- [scripts/aminer_v10/normalizer.py](..\..\scripts\aminer_v10\normalizer.py)
- [scripts/aminer_v10/sqlite_index.py](..\..\scripts\aminer_v10\sqlite_index.py)

### Điểm mạnh đã xác minh
- **Streaming giới hạn RAM:** Đọc các tệp thô từng dòng ở chế độ nhị phân (`rb`), giải mã UTF-8 theo từng dòng (bỏ BOM tùy chọn ở dòng 1) và sử dụng chỉ mục SQLite lưu trên đĩa (`PRAGMA cache_size=-65536`, trần ~64 MiB) qua 2 lượt quét tuần tự.
- **Không ép kiểu âm thầm / Không loại bỏ âm thầm:** Bảo toàn `0`, `""` và `[]`; phân biệt missing vs `null` vs `empty` thông qua `metadata_quality_flags`; cách ly bản ghi lỗi định dạng và ID xung đột mà không dùng first-wins/last-wins.
- **Staging nguyên tử:** Ghi vào thư mục `.staging_<id>` và chỉ đổi tên sang thư mục đích sau khi tất cả bất biến đều đạt.

### Hạn chế và Rủi ro đã nhận diện
1. **Chưa có bộ đếm tổng hợp cho `metadata_quality_flags` trong `quality_summary.json`:** Các cờ như `ABSTRACT_FROM_ABTRACT_TYPO`, `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`, `ABSTRACT_ABTRACT_CONFLICT`, và `HAS_EXTRA_FIELDS` có được xuất trên từng bản ghi trong `papers_clean.jsonl`, nhưng `quality_summary.json` không tổng hợp chúng. Do đó, tóm tắt lượt chạy đầu không cho biết có bao nhiêu bản ghi (nếu có) dùng `abtract` hoặc có trường không xác định.
2. **Dictionary `extra_fields` chưa định kiểu tĩnh:** `normalizer.py` bỏ qua `extra_fields` khi rỗng và ghi một đối tượng JSON khóa tùy ý khi khác rỗng. Phía Spark `spark.read.json(schema=...)` không thể định kiểu tĩnh gọn gàng cho struct khóa tùy ý nếu không dùng `MAP<STRING, STRING>` hoặc chuỗi mã hóa JSON (`extra_fields_json`).
3. **Thiếu thống kê min/max/phân bố cho `year` và `n_citation`:** `quality_summary.json` theo dõi số lượng hợp lệ (`3,079,007` hợp lệ cho cả hai) nhưng chưa ghi `min`, `max` hoặc phân bố phân vị/nhóm.
4. **Chưa lưu tệp nhật ký xử lý (log file):** Log chỉ in ra stderr/console, chưa lưu vào `logs/processing.log` trong đầu ra lượt chạy.
5. **Tên tệp `citation_edges_external.jsonl`:** Trong `pipeline.py`, khi bật `--contract-direction`, các đích chưa phân giải được ghi vào `citation_edges_external.jsonl`. Gọi các đích bị thiếu/bị cách ly là "external" khẳng định quá mức điều dữ liệu chứng minh được; `unresolved` chính xác hơn.
6. **Phần tử chuỗi rỗng bên trong `authors`:** `normalizer.py` kiểm tra `isinstance(a, str)` cho từng phần tử tác giả, nhưng chưa gắn cờ các chuỗi tác giả rỗng/chỉ gồm khoảng trắng `""`.
7. **Vị trí của `reference_direction_evidence.json`:** Hiện được ghi tại `reports/reference_direction_evidence.json`, trong khi bố cục bàn giao Google Drive đề xuất đặt nó ở thư mục gốc của `processed-v1/` (hoặc tham chiếu nhất quán trong `manifest.json`).

---

## 3. Kiểm tra đầu ra lượt chạy đầu tiên

Các tạo tác đã kiểm tra trong `data/processed/aminer_dblp_v10/v1/`:
- `manifest.json` (2,981 bytes)
- `papers_clean.jsonl` (3,493,211,273 bytes; 3,079,007 bản ghi)
- `reference_pairs_internal_unoriented.jsonl` (2,743,202,346 bytes; 25,166,994 bản ghi)
- `reference_pairs_external_unresolved.jsonl` (0 bytes; 0 bản ghi)
- `quarantine/records.jsonl` (0 bytes; 0 bản ghi)
- `quarantine/reference_entries.jsonl` (0 bytes; 0 bản ghi)
- `reports/data_quality/quality_summary.json` (1,916 bytes)
- `reports/reference_direction_evidence.json` (1,883 bytes)

### Độ tuân thủ trên mẫu bản ghi
Đã lấy mẫu 5 bản ghi đầu tiên của `papers_clean.jsonl` và `reference_pairs_internal_unoriented.jsonl`:
- Các bản ghi `papers_clean.jsonl` tuân thủ cấu trúc JSONL kỳ vọng (`paper_id`, `title`, `authors`, `venue`, `year`, `n_citation_source`, `abstract`, `metadata_quality_flags`).
- Giá trị số 0 được bảo toàn (`n_citation_source: 0`), `venue` rỗng được bảo toàn (`venue: ""` kèm `"EMPTY_VENUE"`), và các trường tùy chọn bị thiếu mang giá trị `null` kèm cờ tường minh (`"MISSING_ABSTRACT"`, `"MISSING_REFERENCES"`).
- Các bản ghi `reference_pairs_internal_unoriented.jsonl` dùng các khóa trung tính `{"paper_id": "...", "reference_id": "..."}` và không khẳng định sớm cạnh có hướng.

---

## 4. Đối khớp thống kê

### 4.1 Tệp đầu vào và Đối khớp dòng vật lý
| Tệp đầu vào | Dung lượng (bytes) | Số dòng vật lý |
|---|---:|---:|
| `dblp-ref-0.json` | 1,293,823,315 | 1,000,000 |
| `dblp-ref-1.json` | 1,524,492,609 | 1,000,000 |
| `dblp-ref-2.json` | 1,467,129,164 | 1,000,000 |
| `dblp-ref-3.json` | 95,898,307 | 79,007 |
| **Tổng cộng** | **4,381,343,395** | **3,079,007** |

Đối khớp:
```text
total_physical_lines (3,079,007)
  = blank_lines (0)
  + malformed_json_records (0)
  + invalid_json_type_records (0)
  + missing_or_invalid_paper_id_records (0)
  + accepted_unique_papers (3,079,007)
  + exact_duplicate_records (0)
  + conflicting_duplicate_records (0)
  = 3,079,007  [EXACT MATCH]
```

### 4.2 Độ đầy đủ theo từng trường (trên 3,079,007 bài báo)
| Trường | Hợp lệ | Thiếu (`Missing`) | `Null` | Rỗng (`""` / `[]`) | Sai kiểu / Ngoài miền |
|---|---:|---:|---:|---:|---:|
| `title` | 3,079,007 | 0 | 0 | 0 | 0 |
| `authors` | 3,079,003 | **4** | 0 | 0 | 0 |
| `venue` | 2,572,308 | 0 | 0 | **506,699** | 0 |
| `year` | 3,079,007 | 0 | 0 | — | 0 |
| `n_citation` | 3,079,007 | 0 | 0 | — | 0 |
| `abstract` | 2,548,532 | **530,475** | 0 | 0 | 0 |
| `references` | 2,504,123 | **362,865** | 0 | **212,019** | 0 |

*Chưa kiểm chứng trong tóm tắt lượt chạy đầu:* phân bố min/max của `year`, min/max/phân vị của `n_citation`, số lượng `abtract` vs `abstract`, và số lượng `extra_fields` (chưa tổng hợp trong `quality_summary.json`).

### 4.3 Đối khớp mục tham chiếu
```text
total_reference_entries (25,166,994)
  = internal_reference_pairs (25,166,994)
  + external_unresolved_reference_pairs (0)
  + invalid_reference_entries (0)
  + duplicate_reference_occurrences (0)
  + self_reference_occurrences (0)
  = 25,166,994  [EXACT MATCH]
```

### 4.4 Bằng chứng chiều tham chiếu
- **Bản ghi có thể so sánh** (`n_citation >= 0` và `references` là danh sách): `2,716,142`
  - `len(references) == n_citation`: `127,899` (**4.71%**)
  - `len(references) > n_citation`: `1,000,904` (**36.85%**)
  - `len(references) < n_citation`: `1,587,339` (**58.44%**)
  - `n_citation == 0` với `references` không rỗng: **463,764** bài báo
  - `n_citation > 0` với `references` rỗng/thiếu: **320,398** bài báo
- **Trật tự năm trên toàn bộ 25,166,994 cặp nội bộ** (100% có đủ năm của cả hai phía):
  - `paper_year > ref_year`: `24,138,044` (**95.91%**)
  - `paper_year == ref_year`: `852,869` (**3.39%**)
  - `paper_year < ref_year`: `176,081` (**0.70%**)
  - Tổng hợp `paper_year >= ref_year`: **99.30%**

---

## 5. Các rủi ro cần khắc phục trước lượt chạy đầy đủ thứ hai

1. **Phê duyệt chiều trích dẫn DE-04 (Đã giải quyết sau kiểm toán ngày 2026-11-28):** Tại thời điểm lượt chạy đầu tiên, phê duyệt của Project Lead cho ánh xạ `paper_id -> reference_id` thành `citing_paper_id -> cited_paper_id` vẫn đang chờ xử lý. Quyết định này sau đó đã được phê duyệt trong [data-contract-v1.md](..\..\docs\data\data-contract-v1.md), gỡ chặn cho việc triển khai lượt chạy thứ hai.
2. **Thống nhất schema cho khả năng null của `authors` & `extra_fields_json`:** Đề xuất ban đầu ở Issue #6 liệt kê `"authors": ["string"]` không có `null`, trong khi 4 bài báo thực tế có `MISSING_AUTHORS` (`authors: null`). Hợp đồng đã phê duyệt `1.0.0` quy định `authors: array<string> | null` và `extra_fields_json: string | null`.
3. **Độ đầy đủ của báo cáo tóm tắt:** `quality_summary.json` cần tổng hợp số đếm `metadata_quality_flags` (bao gồm số lượng lỗi chính tả `abtract` và `extra_fields`) cùng thống kê cơ bản min/max/bằng 0 cho `year`/`n_citation` để các lượt chạy về sau có thể kiểm toán mà không phải quét lại 3 triệu bản ghi.
4. **Thống nhất thuật ngữ:** Đổi tên `citation_edges_external.jsonl` thành `reference_targets_unresolved.jsonl` (đã phê duyệt trong Hợp đồng `1.0.0`) để các đích chưa phân giải không bị gắn nhãn sai thành bài báo bên ngoài.
