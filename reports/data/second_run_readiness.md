# Mức độ Sẵn sàng Lượt Xử lý Thứ hai và Bàn giao Đồ thị

**Trạng thái:** `APPROVED & COMPLETED — CANONICAL v1.0.0 HANDOFF READY FOR GRAPH CONSTRUCTION (CG / DHieu2105)`
**Hợp đồng chính thức:** [data-contract-v1.md](../../docs/data/data-contract-v1.md) (`v1.0.0`)
**Hồ sơ phê duyệt:** Project Lead (`Dyu20705`) — `2026-11-28` (`Asia/Ho_Chi_Minh`)
**Đầu ra Canonical DE-07:** `data/processed/aminer_dblp_v10/v2/` ([manifest.json](../../data/processed/aminer_dblp_v10/v2/manifest.json), [README_HANDOFF.md](../../data/processed/aminer_dblp_v10/v2/README_HANDOFF.md))

> [!NOTE]
> Lượt chạy xử lý đầy đủ thứ hai đã **HOÀN THÀNH (`COMPLETED`)** và vượt qua mọi bất biến (`invariants_check.all_passed = true`). Project Lead (`Dyu20705`) đã phê duyệt toàn bộ các cổng DE-04/DE-07 và điều phối thống nhất downstream giữa Ngọc Bảo (`VuNgNgocBao04` — DE), Đức Hiếu (`DHieu2105` — CG), Tuân Ngô (`vantuann205` — MapReduce) và Hoàng Phong (`punnohoang` — Ranking, Prediction & Evolution), nhờ đó **Graph Construction (CG — Đức Hiếu / `DHieu2105`)** được gỡ chặn để triển khai bằng `data/processed/aminer_dblp_v10/v2/`. Dữ liệu lượt chạy đầu `v1/` vẫn được bảo lưu nguyên trạng như lượt chạy thăm dò/phi canonical.

## 1. Các quyết định hợp đồng đã xác nhận

- Phiên bản hợp đồng dữ liệu: `1.0.0`.
- Chiều trích dẫn: `paper_id -> reference_id`, ánh xạ thành `citing_paper_id -> cited_paper_id`; trạng thái trong manifest phải là `RESOLVED`.
- `authors` có thể là `null`; nếu không phải `null` thì là mảng chuỗi.
- Mọi nút đều phải có khóa `extra_fields_json`; giá trị của khóa này có thể là `null`.
- Tên tệp đích chưa phân giải canonical: `reference_targets_unresolved.jsonl`; tệp này chỉ dùng cho kiểm toán và không bao giờ tạo nút đồ thị hoặc cạnh nội bộ.
- JSONL dùng mã hóa UTF-8, không BOM và chỉ dùng ký tự xuống dòng LF.
- Cạnh có hướng trùng lặp, tự khuyên, đầu mút treo, bản ghi lỗi định dạng và sai lệch số lượng/checksum sẽ làm kiểm định đồ thị thất bại hoặc bị chặn; không được âm thầm loại bỏ.
- Thống kê đồ thị loại trừ bậc nút, PageRank và HITS. Với đồ thị kiểm định thành công nhưng có ít hơn hai nút, mật độ là `0.0`; khi kiểm định thất bại, mật độ là `null`.
- Staging, các lượt chạy thành công và chẩn đoán lượt chạy lỗi luôn tách biệt. Các lượt chạy thành công dùng mã ID duy nhất và có tính bất biến.

## 2. Trạng thái đối chiếu `v1/` vs. Canonical `v2/`

- `data/processed/aminer_dblp_v10/v1/` được **đối chiếu và phân loại là lượt chạy thăm dò/phi canonical** (lượt chạy của producer trước hợp đồng). Thư mục này được giữ nguyên không chỉnh sửa, tuyệt đối không ghi đè và không dùng cho việc xây dựng đồ thị chính thức.
- `data/processed/aminer_dblp_v10/v2/` là **gói bàn giao DE-07 canonical `v1.0.0` đã được phê duyệt** (`processing_status: SUCCESS`, `data_contract_version: 1.0.0`, `reference_direction_status: RESOLVED`, `reference_direction_convention: citing_paper_id -> cited_paper_id`, `invariants_check.all_passed: true`).

## 3. Các cổng phê duyệt đã hoàn thành (DE-04)

- [x] Phê duyệt chiều trích dẫn là `citing_paper_id -> cited_paper_id` (`reference_direction_status: RESOLVED`), được củng cố bởi bằng chứng chiều tham chiếu (99.30% có `paper_year >= ref_year`; 463,764 bài báo có `n_citation = 0` kèm `references` không rỗng). Được Project Lead phê duyệt ngày `2026-11-28`.
- [x] Phê duyệt schema `PaperRecord`, bao gồm `authors` cho phép null, `extra_fields_json` bắt buộc hiện diện, `reference_targets_unresolved.jsonl` chỉ kiểm toán, xử lý bí danh abstract, chính sách kiểm định/cách ly và tuần tự hóa UTF-8 LF JSONL.
- [x] Đóng băng Data Contract v1.0.0 trong [data-contract-v1.md](../../docs/data/data-contract-v1.md) và cập nhật [contract_decision_matrix.md](contract_decision_matrix.md).

## 4. Các cổng triển khai đã hoàn thành

- [x] Cập nhật `scripts/aminer_v10/normalizer.py` để xuất nhất quán `extra_fields_json: string | null` trên mọi bản ghi `papers_clean.jsonl` và gắn cờ các phần tử chuỗi rỗng bên trong `authors` (nếu có).
- [x] Cập nhật `scripts/aminer_v10/pipeline.py` để tổng hợp `metadata_quality_flags_counts` và thống kê min, max, số lượng bằng 0 của `year` / `n_citation` trong `reports/data_quality/quality_summary.json`.
- [x] Cập nhật producer để xuất `reference_targets_unresolved.jsonl`, khóa `--contract-direction` về `paper_to_ref`, và tạo `README_HANDOFF.md` song song với `reports/reference_direction_evidence.json`.
- [x] Bổ sung ghi log ra tệp (`logs/processing.log`) song song với console logging.
- [x] Cập nhật và chạy đạt `tests/test_prepare_graph_data.py` (`3 passed`) cho schema v1.0.0 đã phê duyệt, tên tệp chưa phân giải canonical và các số liệu tổng hợp báo cáo.

## 5. Các điều kiện bàn giao đã xác minh cho Graph Construction (CG / `DHieu2105`)

- [x] DE-07 cung cấp `data/processed/aminer_dblp_v10/v2/manifest.json` phân giải `papers_clean.jsonl` (`3,079,007` bản ghi), `citation_edges_internal.jsonl` (`25,166,994` bản ghi) và `reference_targets_unresolved.jsonl` (`0` bản ghi).
- [x] `papers_clean.jsonl` chứa đầy đủ tất cả các khóa nút bắt buộc, gồm `extra_fields_json` (`string | null`) và `authors` cho phép null.
- [x] Các bản ghi `citation_edges_internal.jsonl` dùng `citing_paper_id` và `cited_paper_id` tuân theo `citing_paper_id -> cited_paper_id`.
- [x] Toàn bộ các tệp JSONL khai báo đều là UTF-8, không BOM, chỉ LF, có dung lượng byte, mã băm SHA-256 và số bản ghi được ghi nhận trong `v2/manifest.json`.
- [x] `v2/reports/data_quality/quality_summary.json` vượt qua mọi bất biến đối khớp (`invariants_check.all_passed = true`).
- [x] `v2/` được tạo mới như một thư mục phiên bản sạch; `v1/` được giữ nguyên không đụng tới.
- [x] Project Lead (`Dyu20705`) đã phê duyệt bàn giao ngày `2026-11-28`; bước preflight CG (`scripts/graph/`) có thể tiến hành ngay trên `v2/manifest.json`.

## 6. Các cổng thực thi lượt chạy thứ hai đã hoàn thành

- [x] Toàn bộ unit test đều đạt (`pytest -v tests/test_prepare_graph_data.py` — 3 passed).
- [x] Đầu ra đích là một thư mục phiên bản sạch, mới hoàn toàn (`data/processed/aminer_dblp_v10/v2/`).
- [x] Gọi CLI với `--contract-direction paper_to_ref --data-contract-version 1.0.0`.
- [x] Lượt chạy xử lý đầy đủ thứ hai đã được thực thi và xác minh (`SUCCESS`).
- [x] Đã xác minh `v2/manifest.json` cuối cùng khai báo `data_contract_version: 1.0.0`, `reference_direction_status: RESOLVED` và `reference_direction_convention: citing_paper_id -> cited_paper_id`.

Bố cục `v2/` canonical đã công bố:

```text
data/processed/aminer_dblp_v10/v2/
├── papers_clean.jsonl
├── citation_edges_internal.jsonl
├── reference_targets_unresolved.jsonl
├── logs/
│   └── processing.log
├── quarantine/
│   ├── records.jsonl
│   └── reference_entries.jsonl
├── reports/
│   ├── data_quality/quality_summary.json
│   └── reference_direction_evidence.json
├── manifest.json
└── README_HANDOFF.md
```

## 7. Đã loại bỏ tên tệp cũ của producer

Bản producer cập nhật không còn xuất `reference_pairs_external_unresolved.jsonl` hay `citation_edges_external.jsonl`; nó xuất trực tiếp `reference_targets_unresolved.jsonl` tuân thủ hoàn toàn Data Contract v1.0.0.

Giai đoạn xây dựng đồ thị chỉ tiêu thụ các nút canonical và các cạnh nội bộ có hướng. Tập dữ liệu đích chưa phân giải được xác minh và ghi nhận phục vụ kiểm toán, nhưng hoàn toàn tách khỏi đồ thị. Luồng công việc này không tính bậc nút, phân bố bậc, PageRank hay HITS.

## 8. Manifest lượt chạy và dữ liệu chẩn đoán

Một tệp `graph_manifest.json` trong thư mục `runs/` thành công mô tả một đồ thị đã vượt qua kiểm định và được công bố. Đối với các lượt chạy `BLOCKED` hoặc `FAILED`, pipeline có thể giữ lại một tệp `graph_manifest.json` chẩn đoán cùng lượt chạy đó trong `failed/`; tệp chẩn đoán này không chứng minh rằng một đồ thị hợp lệ đã được công bố. Staging, các lượt chạy thành công và chẩn đoán lượt chạy lỗi luôn tách biệt, và các lượt chạy thành công không bao giờ bị ghi đè.
