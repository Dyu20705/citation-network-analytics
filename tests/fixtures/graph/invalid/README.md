# tests/fixtures/graph/invalid/

**Chức năng:** chứa node / edge JSONL cố ý không hợp lệ để kiểm tra nhánh validation và cách pipeline từ chối dữ liệu lỗi.

**Nội dung:** nodes.jsonl và edges.jsonl.

**Trạng thái:** đã có fixture lỗi để phục vụ test validation. Không dùng các file này làm input cho graph run thật và không sửa chúng thành dữ liệu hợp lệ nếu test đang phụ thuộc vào lỗi được thiết kế.
