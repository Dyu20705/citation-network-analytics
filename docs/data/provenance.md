# Nguồn gốc dữ liệu (Dataset Provenance) — AMiner DBLP-Citation V10

Tài liệu này ghi nhận nguồn gốc, thông số tải về, checksum và các giới hạn bằng chứng của bộ dữ liệu thô **AMiner DBLP-Citation-network V10** dựa trên các artifact đã được xác minh trong repository.

## 1. Định danh bộ dữ liệu

- **Tên bộ dữ liệu:** `DBLP-Citation-network`
- **Phiên bản:** `V10`
- **Nhà phát hành / Nguồn:** AMiner (Tsinghua University)
- **Ngày phát hành (theo manifest):** `2017-10-27`

## 2. Liên kết nguồn chính thức

- **Trang giới thiệu nguồn:** <https://www.aminer.cn/aboutus/en-US/articles/655db2202ab17a072284bc0c>
- **URL tải trực tiếp:** <https://lfs.aminer.cn/lab-datasets/citation/dblp.v10.zip>

## 3. Thông tin tải về & tệp nén (Archive)

Theo [`data/manifests/aminer_dblp_v10_manifest.json`](../../data/manifests/aminer_dblp_v10_manifest.json) và [`data/manifests/aminer_dblp_v10.sha256`](../../data/manifests/aminer_dblp_v10.sha256):

| Thuộc tính | Giá trị đã ghi nhận |
|---|---|
| Thời điểm tải (`downloaded_at`) | `2026-11-26T15:53:28+07:00` |
| Công cụ tải (`downloaded_by`) | `curl` |
| Tên tệp gốc (`filename`) | `dblp.v10.zip` |
| Định dạng nén (`archive_format`) | `ZIP` |
| Kích thước archive (bytes) | `1848832450` bytes |
| Kích thước archive (GB, hệ 10) | `1.849` GB |
| Kích thước archive (GiB, hệ 2) | `1.722` GiB |
| SHA-256 (`dblp.v10.zip`) | `dde23905afdb1c5432a10d73601bfc0645e4a8950fe231b2b70bff280fad7efd` |

## 4. Trạng thái giải nén & kích thước sau giải nén

- **Trạng thái giải nén (`extraction_status`):** `Not recorded` (chưa được ghi nhận trong manifest gốc).
- **Kích thước sau giải nén (`extracted_size_bytes`, `extracted_size_GB`):** `null` (chưa được ghi nhận trong manifest gốc; giữ tách biệt hoàn toàn với kích thước tệp nén `1.849` GB).
- **Danh sách tệp giải nén tham chiếu trong pipeline:** Các tài liệu xử lý ([`data-contract-v1.md`](data-contract-v1.md), [`processing_usage.md`](processing_usage.md)) làm việc với các tệp `dblp-ref-0.json` .. `dblp-ref-3.json` trong thư mục `data/raw/dblp.v10/dblp-ref/` (hoặc đường dẫn chỉ định qua `--input-dir`). Số byte chi tiết của từng tệp sau giải nén chưa được lưu trong `aminer_dblp_v10_manifest.json`.

## 5. Vị trí lưu trữ & chính sách Git

- **Lưu trữ cục bộ:** Nằm trong `data/raw/` (cụ thể các tệp JSONL thô đặt tại `data/raw/dblp.v10/dblp-ref/`).
- **Chính sách Git:** `data/raw/`, `data/interim/` và `data/processed/` đều bị loại trừ trong [`.gitignore`](../../.gitignore). Tuyệt đối không commit dữ liệu gốc hoặc dữ liệu đã giải nén lên Git.
- **Dữ liệu đã xử lý canonical:** Đầu ra `v1.0.0` được lưu ngoài Git tại `data/processed/aminer_dblp_v10/v2/` (xem [`second_run_readiness.md`](../../reports/data/second_run_readiness.md)).

## 6. Điều khoản sử dụng & phân phối lại

- Theo ghi chú trong manifest (`usage_note`): **"Research purpose only. Check AMiner terms before redistribution."**
- Không tạo mirror công khai hoặc phân phối lại bộ dữ liệu thô khi chưa kiểm tra và được phép theo điều khoản của AMiner.

## 7. Giới hạn & bằng chứng còn thiếu

- `aminer_dblp_v10_manifest.json` chưa ghi nhận phiên bản cụ thể của `curl`, `extracted_size_bytes`, hay checksum riêng lẻ của từng tệp `dblp-ref-*.json` sau giải nén.
- Khi có nhu cầu kiểm kê đầy đủ thư mục sau giải nén, cập nhật có kiểm chứng theo mẫu [`data/manifest.example.yaml`](../../data/manifest.example.yaml) thay vì suy đoán số liệu.
