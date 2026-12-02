# .github/ Configuration

**Chức năng:** cấu hình cộng tác và tự động hóa dành riêng cho GitHub.

**Nội dung:** [pull_request_template.md](pull_request_template.md) quy định thông tin cần có trong PR; [workflows/](workflows/README.md) chứa tài liệu và GitHub Actions workflows.

**Trạng thái:** đã có PR template và CI workflow gồm Python tests và PySpark tests trên synthetic fixtures. Chưa có workflow deploy hoặc workflow điều phối Airflow trong repository. CI không chứng nhận khả năng vận hành cụm Hadoop/HDFS production.

Khi thêm workflow, ghi rõ trigger, permissions tối thiểu, secrets cần thiết và cách kiểm chứng. Không lưu credentials trong repository.
