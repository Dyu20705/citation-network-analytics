# Chính sách Bảo mật (Security Policy)

## 1. Phạm vi và phiên bản được hỗ trợ

| Phiên bản / Nhánh | Trạng thái hỗ trợ |
|---|---|
| `main` / bản chốt dự án `v1.0.0` | Được kiểm tra và rà soát bảo mật cho tới khi repository chuyển sang trạng thái lưu trữ chỉ đọc (Archived) |
| Các nhánh phát triển cũ / lịch sử | Không hỗ trợ |

## 2. Báo cáo lỗ hổng bảo mật

Nếu bạn phát hiện lỗ hổng bảo mật, cấu hình sai hoặc thông tin nhạy cảm bị lộ trong repository (ví dụ: khóa truy cập, mật khẩu, định danh hạ tầng AWS/EC2 chưa được ẩn):

1. **Không** đăng chi tiết khai thác hoặc chuỗi bí mật công khai trên GitHub Issues hay Pull Request.
2. Sử dụng tính năng **GitHub Security Advisories** (*Security → Advisories → Report a vulnerability*) của repository hoặc liên hệ trực tiếp Repository Owner (`@Dyu20705`) để xử lý kín và xoay vòng (rotate) khóa ngay lập tức nếu cần.

## 3. Quy chuẩn bảo mật bắt buộc của dự án

- **Tuyệt đối không commit bí mật & dữ liệu nhạy cảm lên Git:** không đưa AWS Access Keys (`AKIA...`), mật khẩu PostgreSQL/Airflow, Fernet/JWT secrets, khóa SSH (`.pem`/`.key`), biến môi trường thật (`.env`) hay dữ liệu thô/đầu ra runtime vào repository.
- **Quét bí mật và redaction fail-closed:** release gate quét tài liệu, cấu hình, source vận hành, báo cáo, DOCX, ảnh rời và ảnh nhúng trong DOCX. Scanner kiểm tra AWS access/secret keys, GitHub/Slack/Bearer tokens, private-key blocks, credential URLs, AWS Account ARN, EC2 IDs, private hostnames và RFC1918/link-local IPv4. Ảnh được OCR bằng Tesseract; file không đọc được hoặc OCR không chạy sẽ chặn release. Đây là phát hiện theo mẫu, không thay thế human review hoặc secret scanning lịch sử.
- **Phơi bày dịch vụ nội bộ (Loopback-only):** HDFS UI (`9870`), YARN UI (`8088`), Spark History (`18080`), Airflow API/UI (`8080`), PostgreSQL (`5432`) và Dashboard (`8090`/`8080`) chỉ lắng nghe trên `127.0.0.1` và truy cập thông qua **AWS SSM Session Manager Port Forwarding** hoặc SSH tunnel tin cậy; không mở công khai ra Internet.
- **Quản trị phát hành:** các GitHub Actions workflows sử dụng nguyên tắc quyền tối thiểu (`permissions`), không lưu credentials tĩnh trong repo và yêu cầu vượt qua cổng fail-closed trước khi phát hành. Tag push phải trỏ đúng `GITHUB_SHA` và commit phải reachable từ `main`; manual release chỉ chạy tại HEAD mới nhất của `main` và không tái sử dụng tag. Xem [Release Security Gates](docs/security/release-security-gates.md).
