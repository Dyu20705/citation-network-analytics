# data/manifests/

**Chức năng:** lưu metadata nhỏ để định danh dataset nguồn và kiểm tra tính toàn vẹn của raw archive mà không commit chính archive vào Git.

**Nội dung hiện tại:**
- aminer_dblp_v10_manifest.json: tên dataset, phiên bản, nguồn tải, thời điểm tải, kích thước, checksum và usage note.
- aminer_dblp_v10.sha256: SHA-256 của dblp.v10.zip.

**Trạng thái:** đã có manifest và checksum cho AMiner DBLP-Citation-network V10. Manifest chưa ghi nhận extraction status và kích thước sau giải nén; không suy diễn các trường này từ kích thước archive.

Khi thay archive hoặc dataset version, cập nhật manifest và checksum với bằng chứng thực tế, đồng thời giữ khả năng truy vết phiên bản cũ.
