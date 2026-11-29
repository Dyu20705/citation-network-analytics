# Hướng dẫn đóng góp (Contributing Guide)

Tài liệu này quy định quy trình làm việc chuẩn cho nhóm trên repository `citation-network-analytics`. Các quy tắc kỹ thuật chi tiết và chuẩn hợp đồng dữ liệu nằm ở tài liệu chuyên môn (không lặp lại tại đây).

## 1. Nhận Issue & tạo branch

1. Chọn Issue đã được giao cho bạn (hoặc xác nhận với Project Lead trên GitHub Issues). Đọc kỹ mục tiêu, phạm vi, dependencies và Acceptance Criteria trước khi viết code.
2. Luôn tạo branch mới từ `main` mới nhất; **không commit trực tiếp lên `main`**:

```bash
git switch main
git pull --ff-only origin main
git switch -c feat/issue-15-graph-validation
```

Prefix branch khuyến nghị: `feat/`, `fix/`, `data/`, `docs/`, `test/`, `chore/`.

## 2. Quy ước commit (Conventional Commits)

Viết commit message ngắn gọn theo định dạng `<type>(<scope>): <tóm tắt>`:

```text
feat(graph): validate dangling citation endpoints
fix(data): preserve null authors in normalizer
test(graph): add synthetic manifest mismatch case
docs(data): document v10 dataset provenance
chore(ci): add python and spark test workflows
```

Các `type` thường dùng: `feat`, `fix`, `docs`, `test`, `refactor`, `chore`, `ci`.

## 3. Cài đặt môi trường & chạy kiểm thử

Dùng script setup chuẩn để tạo `.venv` và kiểm tra môi trường:

```bash
python scripts/setup_env.py          # Cài dependency nhẹ & chạy pure-Python tests
python scripts/setup_env.py --with-spark  # Cài thêm PySpark (cần Java 11/17)
python scripts/setup_env.py --check  # Kiểm tra nhanh Python/Java/PySpark
```

Chạy test thủ công với `pytest`:

```bash
# Nhóm pure-Python (không cần Spark/Java)
python -m pytest -v tests/test_prepare_graph_data.py tests/graph/test_run_manager.py tests/graph/test_preview.py

# Nhóm PySpark (cần Java + PySpark)
python -m pytest -v tests/graph/test_validation.py tests/graph/test_stats.py tests/graph/test_pipeline_integration.py
```

## 4. Mở Pull Request & tiêu chuẩn review

- Mở PR nhắm vào `main` và điền đầy đủ [PR template](.github/pull_request_template.md).
- Liên kết Issue bằng `Refs #<số>` hoặc `Closes #<số>` (chỉ dùng `Closes` khi PR hoàn tất toàn bộ Acceptance Criteria).
- Ghi **đúng lệnh đã chạy và kết quả thực tế** (passed / failed / skipped / phần chưa kiểm chứng).
- Reviewer kỳ vọng: phạm vi PR gọn, có bằng chứng test từ synthetic fixtures, không phá vỡ contract, và CI trên GitHub Actions pass. Không tự approve PR của chính mình.

## 5. Quy tắc bắt buộc của dự án

- **Không commit dữ liệu nặng hoặc bí mật:** Tuyệt đối không đưa `data/raw/`, `data/interim/`, `data/processed/`, credentials, SSH keys, hay `test-reports/` vào Git.
- **Tôn trọng Data Contract & chiều cạnh:** [Data Contract v1.0.0](docs/data/data-contract-v1.md) và [Graph Data Contract](docs/graph/graph_data_contract.md) là nguồn chuẩn. Chiều trích dẫn đã khóa là `citing_paper_id -> cited_paper_id`; không tự ý đảo chiều hay âm thầm loại bỏ record lỗi.
- **Tái lập (Reproducibility):** Chỉ dùng synthetic fixtures trong unit/integration tests; không đọc full dataset 4 GB trong test thường quy.

## 6. Tài liệu tham khảo

- Quy ước nội bộ: [AGENTS.md](AGENTS.md) · [Data Contract v1.0.0](docs/data/data-contract-v1.md) · [Hướng dẫn chạy pipeline](docs/data/processing_usage.md) · [Graph Storage Layout](docs/graph/graph_storage_layout.md)
- Tài liệu chính thức:
  - [GitHub Pull Requests Documentation](https://docs.github.com/en/pull-requests)
  - [GitHub Contributing to a Project](https://docs.github.com/en/get-started/exploring-projects-on-github/contributing-to-a-project)
  - [Conventional Commits v1.0.0](https://www.conventionalcommits.org/en/v1.0.0/)
  - [Git Official Documentation](https://git-scm.com/doc)
