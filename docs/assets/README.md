# docs/assets/

[← README gốc](../../README.md) · [Hướng dẫn Chốt dự án & Chụp ảnh](../release/project-closure-and-evidence-guide.md)

**Chức năng:** lưu các ảnh chụp màn hình minh chứng hoàn thiện dự án (Dashboard, Airflow DAG, Spark/YARN History, kiểm tra CLI) dùng để nhúng vào `README.md` và trang lưu trữ tĩnh khi chốt dự án.

## Quy ước đặt tên ảnh

| Đường dẫn tệp | Nội dung minh chứng | Vị trí hiển thị |
|---|---|---|
| `dashboard-overview.png` | **Bắt buộc cho README gốc** — ảnh toàn cảnh Dashboard dự án (KPI toàn kho, biểu đồ tiến hóa/bậc, bảng xếp hạng & khung nguồn gốc) | Nhúng trực tiếp tại mục **Xem trước Dashboard** ở [README.md](../../README.md) và trang GitHub Pages chốt dự án |
| `airflow-dag-success.png` | *(Khuyến nghị)* Ảnh Airflow UI Grid/Graph view của `cna_citation_pipeline` đạt `success` toàn tuyến (`0 failed`) | Minh chứng hoàn tất điều phối Airflow |
| `yarn-spark-history.png` | *(Khuyến nghị)* Ảnh YARN ResourceManager / Spark History Server hiển thị các ứng dụng Stage B/C/D `FINISHED / SUCCEEDED` | Minh chứng chạy phân tán thực tế trên cụm |
| `hdfs-lineage-cli.png` | *(Tùy chọn)* Ảnh terminal chạy `cna-healthcheck`, `verify-airflow.sh` và `check_closure_readiness` trả về `PASS` | Minh chứng đối soát CLI & HDFS |

## Lưu ý bảo mật

Trước khi commit ảnh vào thư mục này, hãy đảm bảo **không hiển thị** EC2 instance ID, địa chỉ IP riêng, AWS Account ID, mật khẩu hay token phiên làm việc. Xem hướng dẫn chi tiết tại [project-closure-and-evidence-guide.md](../release/project-closure-and-evidence-guide.md).
