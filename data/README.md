# data/

## Chức năng

Quản lý siêu dữ liệu (metadata), nguồn gốc (provenance), manifest, checksum SHA-256 và quy ước lưu trữ cho bộ dữ liệu **AMiner DBLP-Citation-network V10**. Dữ liệu lớn được lưu ngoài Git trên máy xử lý cục bộ hoặc HDFS.

## Cấu trúc

- `manifests/`: manifest bộ dữ liệu thô, danh sách tệp sau giải nén và checksum SHA-256 (theo dõi trong Git).
- `data/raw/`: tệp lưu trữ gốc (`dblp.v10.zip`) và JSONL sau giải nén; bị `.gitignore` loại trừ khỏi Git.
- `data/interim/`: tệp trung gian (bao gồm chỉ mục SQLite); bị loại trừ khỏi Git.
- `data/processed/`: dữ liệu bàn giao chuẩn (canonical handoff) sau chuẩn hóa; bị loại trừ khỏi Git.

## Trạng thái hiện tại

- Tệp lưu trữ gốc `dblp.v10.zip` được manifest ghi nhận kích thước `1,848,832,450` bytes (`1.849 GB` thập phân).
- Mã băm SHA-256 lưu tại [manifests/aminer_dblp_v10.sha256](manifests/aminer_dblp_v10.sha256) và danh sách tệp giải nén tại [manifests/extracted_files.csv](manifests/extracted_files.csv).
- Stage A (Data Engineering) đã xác minh bàn giao chuẩn `v1.0.0` với `3,079,007` bài báo và `25,166,994` cạnh trích dẫn nội bộ (`0` bản ghi cách ly) trên môi trường cloud; xem [results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md](../results/cloud_snapshot_20261210/CLOUD_RESULTS_SUMMARY.md).

## Tài liệu chuẩn

- [Nguồn gốc bộ dữ liệu (Provenance)](../docs/data/provenance.md)
- [Nhật ký giải nén (Extraction Log)](../docs/data/extraction_log.md)
- [Canonical Data Contract v1.0.0](../docs/data/data-contract-v1.md)
- [Hướng dẫn sử dụng bộ xử lý](../docs/data/processing_usage.md)

Tuyệt đối không commit raw archive, dữ liệu đã giải nén, processed JSONL/Parquet hoặc credentials lên Git. Chỉ cập nhật manifest/checksum khi có bằng chứng đo đạc từ tệp thực tế.
