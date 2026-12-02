# .github/workflows/

**Chức năng:** chứa GitHub Actions workflows.

**Hiện có:** ci.yml chạy khi pull request nhắm vào main, push lên main hoặc workflow_dispatch. Workflow gồm job Python tests và job PySpark graph tests; có xuất JUnit reports và job summaries.

**Giới hạn:** test dùng synthetic fixtures, không chạy full dataset, không deploy EC2 và không kiểm thử cụm Hadoop/HDFS nhiều node. Trạng thái CI mới nhất cần xem trên GitHub Actions.
