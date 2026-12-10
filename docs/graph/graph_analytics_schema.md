# Schema Đầu ra & Hướng dẫn Vận hành Phân tích Đồ thị (GA-01)

**Người phụ trách:** Tuân Ngô (`@vantuann205`)  
**Hợp đồng Upstream:** Data Contract `1.0.0` (khóa chuỗi `paper_id`, chiều `citing_paper_id -> cited_paper_id`)

## 1. Bộ dữ liệu đầu ra: `gold/graph_metrics/paper_metrics`

| Cột | Kiểu dữ liệu | Có thể Null | Mô tả |
|---|---|---|---|
| `paper_id` | `string` | `false` | Định danh bài báo canonical (1 dòng cho mỗi nút đồ thị hợp lệ, bao gồm cả các nút cô lập). |
| `in_degree` | `long` | `false` | Số cạnh nội bộ có `cited_paper_id == paper_id`. |
| `out_degree` | `long` | `false` | Số cạnh nội bộ có `citing_paper_id == paper_id`. |
| `total_degree` | `long` | `false` | `in_degree + out_degree`. |
| `is_isolated` | `boolean` | `false` | `true` khi và chỉ khi `in_degree == 0` và `out_degree == 0`. |
| `pagerank` | `double` | `false` | PageRank có hướng tính lặp (`damping=0.85`, khởi tạo đều `1/N`, phân phối lại đều khối lượng nút treo / dangling-mass). |
| `n_citation_source` | `long` | `true` | Số trích dẫn gốc từ AMiner được bảo toàn từ metadata nút canonical (tách biệt với `in_degree`). |

### Đầu ra P1 tùy chọn: `gold/graph_metrics/communities`

Khi bật `--run-p1-lpa` và chạy thành công, lưu tách biệt `paper_id` (`string`) và `community_id` (`string`) để các thành phần tiêu thụ P0 không bao giờ phụ thuộc vào P1.

## 2. Cách chạy và chạy lại

Chạy trên bản bàn giao cục bộ:

```bash
python -m scripts.analytics.pipeline \
  --manifest "<handoff_dir>/manifest/graph_manifest.json" \
  --output-root gold/graph_metrics \
  --reports-dir reports/analytics \
  --output-format parquet
```

Chạy Spark trên YARN với HDFS (thực thi từ nút đã cấu hình client Spark/YARN):

```bash
python -m scripts.analytics.pipeline \
  --master yarn \
  --manifest "hdfs://<namenode>:9000/project/citation-network/v10/graph/v1/runs/<run_id>/manifest/graph_manifest.json" \
  --output-root "hdfs://<namenode>:9000/project/citation-network/v10/gold/graph_metrics" \
  --reports-dir reports/analytics \
  --output-format parquet
```

Lệnh YARN yêu cầu môi trường Spark client có cấu hình Hadoop chính xác (ví dụ: `HADOOP_CONF_DIR` / `YARN_CONF_DIR`) và kết nối được tới HDFS NameNode cùng ResourceManager. Giá trị mặc định `--master local[4]` chỉ phục vụ phát triển cục bộ. CI kiểm định Spark cục bộ bằng fixture tổng hợp; điều này không thay thế kiểm thử khói (smoke test) thực tế trên YARN/HDFS.

Các báo cáo được sinh ra:
- `reports/analytics/degree_distribution.json`
- `reports/analytics/ranking_comparison.md` (đồng thời sao chiếu sang `reports/analytics/influence_analysis.md`)
- `reports/analytics/analytics_execution_report.md` (đồng thời sao chiếu sang `reports/analytics/execution_report.md`)
