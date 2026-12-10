# Schema đầu ra tiến hóa 1.0.0

Phụ trách: Hoàng Phong. TE-01 / issue #32. Đây là schema hạ nguồn (downstream); schema này
không thay đổi Data Contract 1.0.0 hay các graph contract.

## Chế độ xem báo cáo repository mặc định

Khi không truyền tường minh `--manifest`/`--latest`, dashboard phục vụ trực tiếp các báo cáo
đã commit và không tạo bộ dữ liệu tiến hóa nào. `/api/meta` khai báo
`data_mode=repository_reports`, commit nguồn đã ghim, các giá trị SHA-256 của báo cáo,
các ID đồ thị/phân tích lịch sử và trạng thái hội tụ được bảo toàn.
`/api/overview?degree_metric=in_degree|out_degree|total_degree` trả về các số đếm toàn cục
không lọc, các phân vị đã báo cáo, hệ số tương quan và số đếm theo các khoảng bậc bao gồm
hai đầu mút.
`/api/papers?sort_by=pagerank|in_degree|n_citation_source&year_min=&year_max=&query=`
chỉ lọc trong danh sách top K đã báo cáo đang chọn và giữ nguyên `rank_in_report`. Các bộ lọc
năm toàn kho hoặc chủ đề không được hỗ trợ sẽ bị từ chối. Các schema bảng và bố cục công bố
bên dưới chỉ áp dụng cho chế độ manifest tiến hóa tường minh tùy chọn.

## Đầu vào

Môi trường production yêu cầu một manifest đồ thị có `data_contract_version=1.0.0`, trạng thái
kiểm định đủ điều kiện công bố, `run_id`, `counts.node_count` và `outputs.nodes_path`, cùng
với tệp bàn giao `latest.json` của GA-01. Tệp bàn giao GA-01 phải khai báo `run_id`,
`source_run_id` khớp với đồ thị, trạng thái đủ điều kiện công bố, `output_format`,
`paper_metrics_path` và `pagerank_convergence_status`. Đường dẫn và định dạng dữ liệu được
lấy từ các tài liệu này. Đường dẫn đồ thị tương đối được phân giải từ thư mục gốc lượt chạy /
bàn giao đồ thị; bố cục di động `manifest/graph_manifest.json` được hỗ trợ. Đường dẫn phân tích
được phân giải tương đối theo con trỏ phân tích. Cả hai tài liệu được đọc một lần và lưu lại
mã băm SHA-256, qua đó ghim con trỏ khả biến cho lượt thực thi này.

Các cột chỉ số sử dụng gồm `paper_id` (kiểu string), `in_degree`/`out_degree` (kiểu long),
`pagerank` (kiểu double). Các chỉ số đồ thị khác null phải không âm và hữu hạn; ID trùng lặp,
`paper_id` ngoài dự kiến và schema không hợp lệ sẽ chặn việc công bố. Các dòng thiếu chỉ số
được đếm và bảo toàn thông qua phép nối trái (left join) từ bảng metadata. Dữ liệu cộng đồng
tùy chọn sử dụng `paper_id`/`community_id` (kiểu string) và không bao giờ là bắt buộc.

## Bố cục lưu trữ và công bố

```text
<output-root>/
  _staging/<run_id>/
  runs/<run_id>/
    yearly_metrics/
    term_yearly_trends/
    topic_yearly_trends/
    term_summary/
    top_papers/
    data_coverage.json
    excluded_summary.json
    dashboard_bundle.json
    evolution_manifest.json
  failed/<run_id>/failure.json
  latest.json
```

Các bảng dùng định dạng Parquet hoặc Spark JSON được chọn tường minh. Manifest chứa đầy đủ
schema Spark của từng bảng, số dòng và đường dẫn cuối cùng. Các artifact JSON vô hướng dùng
mã hóa UTF-8. Lượt chạy bất biến được công bố bằng thao tác đổi tên (rename) trên cùng hệ
thống tệp; một `run_id` đã tồn tại trong `runs/`, `_staging/` hoặc `failed/` sẽ bị từ chối.
Tệp `latest.json` production được thay thế nguyên tử sau khi công bố thành công. Các lượt chạy
dữ liệu tổng hợp (synthetic) dùng một thư mục gốc cục bộ tách biệt, ghi báo cáo tại đó và
không bao giờ tạo con trỏ `latest.json`. Lỗi xảy ra trước khi công bố sẽ giữ lại thông tin
chẩn đoán dưới `failed/`. Lỗi xảy ra khi cập nhật `latest.json` vẫn giữ nguyên lượt chạy đã
hoàn tất trước đó.

## Các bảng dữ liệu

Khóa của `yearly_metrics`: `(year: int, scope_kind: string, scope_value: string)`.
Phạm vi (`scope`) là `all`/chuỗi rỗng, `topic`/tên trong lexicon, hoặc `term`/thuật ngữ được
giữ lại. Tư cách thành viên của mỗi bài báo là duy nhất trong từng phạm vi. Các cột số đếm
có kiểu long:

- `paper_count`, `text_paper_count`, `title_present_count`,
  `abstract_present_count`, `missing_metric_count`, `isolated_count`,
  `null_citation_count`.
- Với mỗi chỉ số trong `n_citation_source`, `in_degree`, `out_degree`, `pagerank`:
  `<metric>_valid_count`, `_sum`, `_mean`, `_median`, `_p90`, `_max`.
- `isolated_ratio` là số bài báo cô lập chia cho số bài báo có chỉ số đồ thị hợp lệ. Có giá trị
  null nếu mẫu số bằng 0.

Các giá trị tổng, trung bình, phân vị và cực đại cho phép null khi không có chỉ số khả dụng;
khi đó số đếm hợp lệ của chỉ số bằng 0. Trung vị (`_median`) và `_p90` dùng `percentile_approx`
với độ chính xác được khai báo trong manifest. Dòng `(scope, year)` vắng mặt nghĩa là không có
bài báo nào thuộc phạm vi đó; API trả về số bài báo bằng 0 và các giá trị chỉ số bị thiếu cho
những năm đó.

Khóa của `term_yearly_trends` / `topic_yearly_trends`:
`(year, scope_kind, scope_value)`. Các cột: `paper_freq` (long), `year_text_paper_count` (long),
`relative_freq` (double, cho phép null), và các chỉ số đồ thị cho phép null gồm
`mean_in_degree`, `total_in_degree`, `mean_pagerank`. Có đúng một dòng cho mỗi thuật ngữ được
giữ lại hoặc chủ đề quan sát được trên từng năm nguyên giữa năm xuất bản hợp lệ nhỏ nhất và
lớn nhất. Năm không xuất hiện có tần suất bằng 0. Năm có mẫu số văn bản bằng 0 sẽ có
`relative_freq` là null.

Khóa của `term_summary` là `term`: số lượng tài liệu toàn kho và giai đoạn đầu/cuối; mẫu số
văn bản giai đoạn đầu/cuối; tần suất tương đối gộp (cho phép null); `first_observed_year`;
`observed_text_years`; `slope` và `late_early_ratio` (cho phép null); `trend_group` thuộc tập
`emerging`, `rising`, `declining`, `stable_mixed`, `insufficient_data`.

Khóa của `top_papers` là `(year, scope_kind, scope_value, ranking_metric, rank_in_scope)`:
`paper_id` chuẩn hóa kiểu string, `title`/`venue` cho phép null, lượt trích dẫn nguồn và các
chỉ số đồ thị, `community_id` cho phép null, cùng `year_in_degree_pct`, `year_pagerank_pct`,
`year_n_citation_source_pct`. Giá trị xếp hạng được tính trên toàn bộ năm xuất bản hợp lệ,
không tính lại bên trong từng chủ đề. Các chỉ số xếp hạng được hỗ trợ: `pagerank`,
`in_degree`, `n_citation_source`, `year_in_degree_pct`. Điểm xếp hạng là null sẽ không được
đưa vào top K của chỉ số đó. Quy tắc phân xử hòa hạng là `paper_id ASC`.

Báo cáo độ phủ (`data_coverage.json`) chứa tổng số bài báo chuẩn hóa, số lượng năm hợp lệ /
null / ngoài khoảng, số dòng thiếu chỉ số đồ thị, số lượng trường văn bản null / rỗng / có
nội dung và số lượng giá trị hợp lệ của từng chỉ số. Độ phủ theo từng năm nằm trong
`yearly_metrics` ở phạm vi `all`; độ phủ chỉ số đồ thị độc lập với độ phủ lượt trích dẫn nguồn.
Các nhóm loại trừ theo năm là rời nhau; tình trạng thiếu chỉ số đồ thị có thể chồng lấp với
bất kỳ nhóm năm nào và không được cộng vào số loại trừ năm khi đối soát tổng số bài báo.

## Hợp đồng manifest và dashboard

Manifest ghi nhận phiên bản tiến hóa/dữ liệu, `run_id`, Git revision, trạng thái working tree
có thay đổi hay không (dirty-tree) và mã băm SHA-256 của các tệp mã nguồn tiến hóa; manifest /
mã băm đầu vào và đường dẫn bộ dữ liệu; các `run_id` của đồ thị và phân tích; trạng thái hội tụ
PageRank; việc sử dụng dữ liệu cộng đồng tùy chọn; các tham số, ngưỡng, phiên bản từ vựng /
lexicon; schema, số dòng, số loại trừ, cảnh báo và mã băm SHA-256 / kích thước theo byte của
bundle. `latest.json` chứa `schema_version`, `status`, `run_id`, `manifest_path`.

Bundle chứa lại năm bảng đã giới hạn kích thước cùng thông tin độ phủ. Độ dài byte JSON và số
dòng được đo phân tán trước khi thu gom về driver; vượt quá một trong hai giới hạn tường minh
sẽ khiến tác vụ thất bại. Payload mã hóa cuối cùng được kiểm tra lại một lần nữa. Dashboard
kiểm tra sự tồn tại của artifact, phiên bản schema, số dòng, đối soát tổng số bản ghi chuẩn hóa
và checksum của bundle. Bảng thuật ngữ/chủ đề rỗng vẫn hợp lệ khi ngưỡng hỗ trợ không giữ lại
thuật ngữ nào; trường hợp có 0 bài báo có năm hợp lệ sẽ chặn pipeline.

API: `/api/meta`, `/api/overview`, `/api/papers`. Các bộ lọc năm/chủ đề/thuật ngữ áp dụng cho
biểu đồ cohort và danh sách bài báo. Không thể kết hợp đồng thời chủ đề và thuật ngữ. Bộ lọc
`trend_group` chỉ ảnh hưởng đến khung nhìn thuật ngữ, không ảnh hưởng đến số đếm bài báo.
Không suy diễn trung vị của giai đoạn gộp từ các trung vị theo năm. Yêu cầu truy vấn bài báo
cho phép `limit <= top_k_papers`; chức năng tìm kiếm đại diện được nêu rõ là không phải tìm
kiếm trên toàn kho bài báo.

Airflow: `stdout` của pipeline chỉ in đường dẫn manifest cuối cùng; thông tin chẩn đoán ghi ra
`stderr`. `dashboard --check` kiểm tra tính sẵn sàng và trả về 0 hoặc mã lỗi khác 0. XCom chỉ
nên truyền đường dẫn manifest. Cấu hình các lệnh do chủ sở hữu cung cấp này trong DAG của Duy;
module này không triển khai hay chỉnh sửa các task Airflow.
