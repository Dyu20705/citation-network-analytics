# Nhật ký giải nén — AMiner DBLP-Citation-network V10

## 1. Thông tin lượt chạy và nguồn dữ liệu

- Thời điểm tạo báo cáo: `2026-11-28T21:46:06+07:00`
- Bộ dữ liệu: AMiner DBLP-Citation-network V10
- Tệp nén (tương đối theo repository): `data/raw/aminer_dblp_v10/archived/dblp.v10.zip`
- Thư mục giải nén (tương đối theo repository): `data/raw/aminer_dblp_v10/extracted/`
- Dung lượng tệp nén: **1,848,832,450 bytes** (1.848832450 GB; 1.721859 GiB)
- Mã băm SHA-256 của tệp nén: `dde23905afdb1c5432a10d73601bfc0645e4a8950fe231b2b70bff280fad7efd`
- Bằng chứng: [Bằng chứng thực thi DE-02 trên GitHub Issue #4](https://github.com/Dyu20705/citation-network-analytics/issues/4#issuecomment-7194990620)

Mốc thời gian tạo báo cáo không được khẳng định là thời điểm giải nén chính xác. Các đường dẫn đều ở dạng tương đối theo repository; không yêu cầu đường dẫn tuyệt đối gắn với máy của từng thành viên.

## 2. Xác minh tệp nén

Tệp nén được kiểm tra bằng hàm `zipfile.ZipFile.testzip()` thuộc thư viện chuẩn Python. Lệnh đã ghi nhận:

```powershell
python -c "import zipfile,sys; z=zipfile.ZipFile(r'data/raw/aminer_dblp_v10/archived/dblp.v10.zip'); bad=z.testzip(); print('PASS: ZIP integrity verified' if bad is None else 'FAIL: Corrupted file: '+bad); sys.exit(0 if bad is None else 1)"
```

Kết quả quan sát được: **PASS: ZIP integrity verified**.

Bảng liệt kê mục trong tệp nén đã ghi nhận:

| Chỉ số đo | Giá trị |
|---|---:|
| Tổng số mục ZIP | 5 |
| Tệp thông thường | 4 |
| Thư mục | 1 |
| Dung lượng chưa nén (bytes) | 4,381,343,395 |
| Dung lượng các mục đã nén (bytes) | 1,848,831,578 |

Dung lượng các mục đã nén không bằng tổng dung lượng tệp nén; phần chênh lệch thuộc về header ZIP và metadata thư mục.

Các đường dẫn thành phần được liệt kê chỉ nằm trong `dblp-ref/` và bốn tệp JSON con bên trong. Kết quả kiểm tra tự động riêng cho path-traversal trước khi giải nén không được lưu lại trong bằng chứng thực thi.

## 3. Kết quả giải nén và kiểm kê tệp

Thư mục giải nén được quan sát có chứa thư mục `dblp-ref/` và bốn tệp JSON liệt kê dưới đây. Tệp ZIP gốc vẫn được giữ nguyên trong thư mục riêng `archived/`.

| Đường dẫn tương đối (từ thư mục giải nén) | Dung lượng (bytes) |
|---|---:|
| `dblp-ref/dblp-ref-0.json` | 1,293,823,315 |
| `dblp-ref/dblp-ref-1.json` | 1,524,492,609 |
| `dblp-ref/dblp-ref-2.json` | 1,467,129,164 |
| `dblp-ref/dblp-ref-3.json` | 95,898,307 |
| **Tổng cộng** | **4,381,343,395** |

- Tệp thông thường: **4**
- Thư mục: **1** (thư mục `dblp-ref/`)
- Phần mở rộng tệp: **.json** (cả bốn tệp)
- Dung lượng sau giải nén: **4,381,343,395 bytes**
- Dung lượng hệ thập phân: **4.381343395 GB** (giá trị trong manifest làm tròn 6 chữ số thập phân: `4.381343`)
- Dung lượng hệ nhị phân: **4.080444 GiB**
- Tổng dung lượng các tệp khớp hoàn toàn với tổng dung lượng chưa nén trong danh sách mục của tệp nén.

Bảng kiểm kê chi tiết theo từng tệp được lưu tại `data/manifests/extracted_files.csv`. Các giá trị `relative_path` được tính tương đối từ thư mục giải nén. Trường `modified_time` ghi nhận metadata hệ thống tệp trên máy thực hiện giải nén; đây không phải mốc thời gian nội dung.

## 4. Phạm vi bằng chứng và giới hạn

- Kết quả thành công của `testzip()` xác minh CRC và khả năng đọc của các thành phần ZIP; đây không phải là kiểm định cú pháp JSON hay schema.
- Thư mục giải nén và bốn tệp đầu ra đều hiện diện trong bằng chứng thực thi đã ghi nhận, với dung lượng đối khớp hoàn toàn với danh sách mục trong tệp nén.
- Lệnh/công cụ giải nén chính xác và kết quả kiểm tra dung lượng đĩa trống trước khi chạy không được lưu lại; do đó không được khẳng định tại đây.
- Kết quả kiểm tra tự động riêng cho path-traversal không được lưu lại. Bản thân danh sách mục trong tệp nén chỉ cho thấy đúng thư mục `dblp-ref/` và bốn tệp con dự kiến.
- Mã băm SHA-256 và số dòng cho từng tệp sau giải nén không được thu thập trong đợt kiểm kê này. Mã băm SHA-256 của tệp nén gốc được lưu trong manifest và tệp checksum kèm theo.
- Việc phân tích cú pháp JSON, khảo sát schema và kiểm tra chất lượng dữ liệu thuộc phạm vi các bước DE-03/DE-04 ở giai đoạn tiếp theo.

Không có tệp dữ liệu thô nào được commit vào Git. Nhật ký này và bảng kiểm kê chỉ là các tạo tác metadata/truy xuất nguồn gốc (provenance).
