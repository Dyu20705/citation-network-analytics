# reports/

**Chức năng:** lưu báo cáo kỹ thuật và artifact kết quả được tạo trong quá trình triển khai / kiểm chứng. Reports là bằng chứng và lịch sử thực thi, không thay thế source code, tests hoặc contract.

**Cấu trúc:**
- [data/](data/README.md): quyết định data contract, kiểm toán xử lý và canonical handoff readiness.
- [graph/](graph/README.md): graph epic report, Spark execution, manifests, validation results và hình minh họa.

**Trạng thái:** có báo cáo về canonical data handoff và graph materialization. Một số kết quả được ghi nhận trên WSL/Spark/HDFS thử nghiệm; không suy rộng thành xác nhận cho AWS cluster hiện tại. Mọi số liệu cần gắn với báo cáo, manifest hoặc run ID cụ thể.
