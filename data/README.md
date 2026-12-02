# data/

## Chức năng

Quản lý metadata, provenance, manifest, checksum và quy ước lưu trữ cho **AMiner DBLP-Citation-network V10**. Dữ liệu lớn được lưu ngoài Git trên máy xử lý hoặc HDFS.

## Cấu trúc được theo dõi

- manifest.example.yaml: mẫu metadata cho dataset.
- manifests/: manifest và checksum của raw archive.
- data/raw/: archive và JSONL gốc sau giải nén; không theo dõi bởi Git.
- data/interim/: dữ liệu trung gian; không theo dõi bởi Git.
- data/processed/: dữ liệu canonical sau chuẩn hóa; không theo dõi bởi Git.

## Trạng thái hiện tại

- Raw archive dblp.v10.zip được manifest ghi nhận có kích thước 1,848,832,450 bytes (1.849 GB decimal).
- SHA-256 nằm trong manifests/aminer_dblp_v10.sha256.
- Manifest hiện ghi extraction_status là Not recorded và chưa có kích thước sau giải nén.
- Báo cáo Data Engineering ghi nhận canonical processed handoff v1.0.0 tại runtime path data/processed/aminer_dblp_v10/v2/; dữ liệu output này không được commit vào Git.

## Tài liệu chuẩn

- [Dataset provenance](../docs/data/provenance.md)
- [Canonical Data Contract v1.0.0](../docs/data/data-contract-v1.md)
- [Processing usage](../docs/data/processing_usage.md)

Không commit raw archive, dữ liệu đã giải nén, processed JSONL hoặc credential. Chỉ cập nhật manifest/checksum khi có bằng chứng từ file thực tế.
