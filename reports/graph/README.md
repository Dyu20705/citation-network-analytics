# reports/graph/

**Chức năng:** lưu bằng chứng thực thi, kết quả kiểm định và artifact của giai đoạn graph construction.

**Nội dung:** cg_epic_report.md tổng kết graph work; spark_execution_report.md ghi kết quả tests, full V2 runs, reproducibility và giới hạn môi trường; các file JSON chứa manifest, statistics, validation và run summaries; figures/ chứa hình minh họa.

**Trạng thái:** báo cáo ghi nhận graph có 3.079.007 nodes và 25.166.994 internal edges, hai full V2 materialization runs thành công và graph tests pass trong môi trường được mô tả. Đây là kết quả của các run đã ghi nhận, không phải trạng thái realtime hay chứng nhận production cho AWS. Run mới cần lưu run ID, source manifest, code revision, checksum và log.
