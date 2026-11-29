# Thư mục `data/`

Thư mục này quản lý metadata, checksum và quy ước lưu trữ dữ liệu cho dự án **AMiner DBLP-Citation-network V10**.

## 1. Cấu trúc được theo dõi trong Git

```text
data/
├── README.md
├── manifest.example.yaml
└── manifests/
    ├── aminer_dblp_v10_manifest.json
    └── aminer_dblp_v10.sha256
```

Các thư mục dữ liệu dung lượng lớn nằm cùng cấp (`data/raw/`, `data/interim/`, `data/processed/`, `data/external/`) được cấu hình trong [`.gitignore`](../.gitignore) để **không bao giờ commit lên Git**.

## 2. Phân biệt Raw, Interim và Processed

| Khu vực | Mục đích | Trạng thái Git |
|---|---|---|
| `data/raw/` | Bản nén gốc tải từ nguồn (`dblp.v10.zip`) và dữ liệu giải nén bất biến (`dblp-ref-*.json`). Không chỉnh sửa trực tiếp. | Bị ignore bởi Git |
| `data/interim/` | Dữ liệu trung gian/tạm thời trong quá trình profiling hoặc thử nghiệm (nếu có). | Bị ignore bởi Git |
| `data/processed/` | Dữ liệu chuẩn hóa đầu ra theo phiên bản (ví dụ `aminer_dblp_v10/v2/` gồm `papers_clean.jsonl`, `citation_edges_internal.jsonl`, `reference_targets_unresolved.jsonl`, `quarantine/`, `reports/`, `manifest.json`). | Bị ignore bởi Git |

## 3. Vị trí lưu trữ thực tế & chính sách loại trừ khỏi Git

- Dữ liệu thô và dữ liệu đã xử lý (nhiều GB) được lưu cục bộ trên máy thành viên hoặc trên HDFS/lưu trữ chia sẻ của nhóm.
- Không đưa raw archive, file JSONL lớn hoặc dữ liệu đã giải nén vào Git history hay Git LFS ngoài chủ đích đã phê duyệt.
- Chỉ commit **manifest nhỏ, checksum và tài liệu mô tả** để mọi thành viên có thể tải và xác minh đúng cùng một phiên bản dữ liệu.

## 4. Manifest, Checksum & Provenance

- **Manifest thực tế của raw archive:** [`data/manifests/aminer_dblp_v10_manifest.json`](manifests/aminer_dblp_v10_manifest.json)
- **Checksum SHA-256 gốc:** [`data/manifests/aminer_dblp_v10.sha256`](manifests/aminer_dblp_v10.sha256)
- **Tài liệu nguồn gốc (Provenance):** [`docs/data/provenance.md`](../docs/data/provenance.md)
- **Mẫu manifest tham khảo:** [`data/manifest.example.yaml`](manifest.example.yaml) — sao chép mẫu này khi cần ghi nhận một nguồn dữ liệu mới hoặc phiên bản archive mới, thay thế các giá trị placeholder và chỉ điền những trường đã thực sự xác minh.

## 5. Liên kết tới Data Contract chuẩn

Dữ liệu sau khi tiền xử lý từ `data/raw/` sang `data/processed/` phải tuân thủ [Canonical Data Contract v1.0.0](../docs/data/data-contract-v1.md) (`APPROVED`) và hướng dẫn vận hành tại [processing_usage.md](../docs/data/processing_usage.md).
