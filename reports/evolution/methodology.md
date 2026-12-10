# Phương pháp luận TE-01

## Dashboard báo cáo đã commit (mặc định)

Dashboard mặc định đọc bốn blob báo cáo từ một Git `HEAD` đã ghim như liệt kê trong hướng dẫn
dashboard. Chế độ này tái sử dụng các số đếm toàn cục đã báo cáo, biểu đồ phân phối bậc
(histogram), các phân vị tóm tắt, hệ số tương quan Pearson và ba danh sách top 20 độc lập.
Chế độ này không đọc tệp ZIP và không khởi chạy Spark. Các khoảng của biểu đồ histogram gộp số
đếm chính xác vào các khoảng bao gồm hai đầu mút `[0]`, `[1]`, `[2–3]`, `[4–7]`, ... mà không
làm thay đổi tổng số lượng. Các phân vị đã báo cáo được hiển thị trực tiếp. Tùy chọn thang đo
`log(1+n)` vẫn bảo toàn nhóm bậc 0.

Bộ lọc xếp hạng bị giới hạn trong danh sách báo cáo đang chọn; thứ hạng gốc, giá trị null,
giá trị 0 và tiêu đề đã cắt gọn được giữ nguyên. Các dòng top 20 lọc theo năm không phải là
phân tích cohort theo năm xuất bản. Không suy diễn chỉ số theo năm của toàn kho hay thuật ngữ
từ các báo cáo tổng hợp hoặc danh sách top 20. Tình trạng PageRank chưa hội tụ và việc thiếu
revision mã phân tích gốc đều được giữ nguyên hiển thị. Chỉ riêng việc số đếm đồ thị khớp nhau
không xác minh được mối liên kết lượt chạy giữa đồ thị và phân tích. Các mục còn lại dưới đây
mô tả chế độ sinh dữ liệu cohort tùy chọn riêng biệt, không phải phép tính do giao diện mặc định
thực hiện.

## Cohort và nguồn chỉ số

Metadata chuẩn hóa nắm quyền sở hữu số đếm bài báo và `n_citation_source`; GA-01 cung cấp bậc
đồ thị nội bộ và PageRank từ một lượt chạy đồ thị khớp `run_id` đã ghim. Phép nối trái (left
join) từ metadata giữ lại các bài báo chưa có chỉ số đồ thị. Phân tích theo năm loại trừ các
bài báo có năm null, `OUT_OF_RANGE_YEAR` và các số nguyên ngoài đoạn `[1800, 2030]`. Các dòng
thiếu chỉ số đồ thị chỉ ảnh hưởng đến mẫu số của chỉ số đồ thị. Lượt trích dẫn null không phải
là 0. Mỗi chỉ số xuất kèm số đếm hợp lệ riêng; giá trị trung bình bằng tổng chia cho số đếm
hợp lệ đó.

Tất cả chỉ số đều là ảnh chụp trạng thái hiện tại của bộ dữ liệu/đồ thị được gom theo năm xuất
bản. Cả lượt trích dẫn lẫn PageRank đều không phải chuỗi sự kiện trích dẫn có dấu thời gian.
Trung vị và p90 là phân vị xấp xỉ thực nghiệm của Spark với độ chính xác cấu hình được (mặc định
`10000`, sai số thứ hạng tương đối tối đa xấp xỉ `1/accuracy`), không phải phép nội suy hay
trung bình hai quan sát ở giữa. Cohort chỉ gồm giá trị null sẽ có các tóm tắt là null. Tuyệt đối
không lấy trung bình cộng của các trung vị theo năm làm trung vị cho giai đoạn gộp.

Phân vị thứ hạng (`percentile`) của chỉ số trong cùng một năm dùng công thức `(rank - 1)/(N - 1)`
trên các giá trị khác null. Trường hợp chỉ có một phần tử được gán tường minh bằng 1. Các giá trị
đồng hạng nhận thứ hạng nhỏ nhất của nhóm: một cohort nhiều bài báo có giá trị bằng nhau hết sẽ
có phân vị bằng 0, và các giá trị cực đại đồng hạng không nhất thiết đạt 1. Đây là thống kê thứ
tự, không phải bằng chứng về sức ảnh hưởng tương đương giữa các độ tuổi bài báo khác nhau.

Top K được chọn theo từng năm, phạm vi và chỉ số, sắp xếp theo điểm số giảm dần (`DESC`) /
`paper_id ASC`. Lấy top K theo đúng thứ tự đó từ hợp (union) của các năm sẽ cho ra top K chính
xác cho một khoảng năm, khi chưa áp dụng thêm bộ lọc tìm kiếm. Tìm kiếm chỉ diễn ra trên tập bài
báo đại diện đã chọn này và không đảm bảo độ phủ truy hồi (recall) trên toàn kho bài báo.

## Văn bản và bộ từ vựng

Bộ lexicon/tokenizer phiên bản `1.0.0` được định nghĩa trong `scripts/evolution/trends.py` và
được lưu cùng toàn bộ danh sách từ dừng (`stop list`) và bảng ánh xạ chủ đề trong mỗi manifest.
Quy trình ghép tiêu đề và tóm tắt thực tế, chuyển về chữ thường, thay các chuỗi ký tự không phải
chữ-số ASCII (bao gồm dấu gạch nối) bằng khoảng trắng, rồi tách theo khoảng trắng. Unigram phải
dài ít nhất hai ký tự, chứa ít nhất một chữ cái ASCII và không nằm trong danh sách từ dừng tiếng
Anh/học thuật cố định. Phép khớp ranh giới từ chính xác bổ sung các cụm từ tuyển chọn như
`neural network`, `machine learning` và `cloud computing`. Không sử dụng stemming, dịch máy,
tóm tắt tự sinh hay mô hình chủ đề học máy.

`array_distinct` đếm mỗi thuật ngữ/chủ đề đúng một lần cho mỗi bài báo, kể cả khi lặp lại giữa
tiêu đề và tóm tắt. Tư cách thuộc chủ đề là phép hợp (OR) có thể kiểm tra được từ các khớp
lexicon; các chủ đề có thể chồng lấp nên không được cộng dồn số đếm của chúng như một phép phân
hoạch kho bài báo. Nhãn chủ đề mang tính heuristic và chưa có đánh giá độ chính xác ngữ nghĩa.

Giữ lại các thuật ngữ thỏa mãn ngưỡng độ hỗ trợ tài liệu tối thiểu trên toàn kho và số năm hoạt
động tối thiểu, sắp xếp theo độ hỗ trợ giảm dần (`DESC`) / tên thuật ngữ tăng dần (`ASC`), rồi
giữ tối đa `max_terms` (mặc định `100`). Bộ từ vựng có giới hạn chủ đích này áp dụng đồng nhất
cho cả đầu ra xu hướng phân tán lẫn dashboard; số lượng ứng viên đạt ngưỡng / được giữ lại và
các ngưỡng chọn lọc đều được ghi nhận. Cách làm này có thể bỏ sót các công nghệ hiếm gặp. Các
khớp lexicon chủ đề độc lập với giới hạn số thuật ngữ này.

Với mỗi năm, `relative_freq = paper_freq / year_text_paper_count`, trong đó mẫu số là toàn bộ
bài báo có năm hợp lệ với tiêu đề/tóm tắt sau chuẩn hóa khác rỗng, kể cả các văn bản mà mọi
token đều bị loại bởi từ dừng. Mẫu số luôn là toàn bộ kho văn bản của năm đó, ngay cả khi đang
chọn một chủ đề hoặc thuật ngữ cụ thể. Quá trình chuẩn hóa ASCII có thể khiến một trường văn bản
gốc không rỗng trở nên không sử dụng được cho mẫu số này.

## Phân loại xu hướng

Tạo đầy đủ từng năm nguyên nằm giữa năm hợp lệ nhỏ nhất và lớn nhất. Thuật ngữ vắng mặt có số
lần xuất hiện bằng 0 ở các năm có văn bản; năm không có văn bản có `relative_freq` là null và bị
loại khỏi phép hồi quy. Mốc chia mặc định là điểm giữa nguyên của hai đầu mút năm; `year <= split`
thuộc giai đoạn đầu (early) và phần còn lại thuộc giai đoạn cuối (late). Mốc chia tùy chỉnh được
ghi nhận trong manifest.

Tần suất giai đoạn đầu/cuối là tổng độ hỗ trợ tài liệu gộp chia cho tổng số bài báo có văn bản
gộp theo năm, không phải trung bình cộng các tần suất hằng năm. Độ dốc (`slope`) là hiệp phương
sai tổng thể giữa năm và tần suất tương đối chia cho phương sai tổng thể của các năm sử dụng được.

Áp dụng các nhãn theo đúng thứ tự sau:

1. `insufficient_data`: một trong hai cửa sổ không có văn bản hoặc có ít hơn hai năm sử dụng được.
2. `emerging`: số lần xuất hiện ở giai đoạn đầu bằng 0 và độ hỗ trợ giai đoạn cuối ít nhất bằng
   `min_late_papers` (mặc định `20`). Năm quan sát đầu tiên (`first_observed_year`) được giữ lại
   từ chuỗi đầy đủ.
3. `rising`: độ dốc dương và tỉ số tần suất gộp giai đoạn cuối / đầu >= `1.5` theo mặc định.
4. `declining`: độ dốc âm và tỉ số <= `2/3` theo mặc định.
5. `stable_mixed`: các thuật ngữ được giữ lại còn lại.

Khi tần suất giai đoạn đầu bằng 0, tỉ số giữ nguyên là null; không chia cho 0 và không áp dụng
kỹ thuật làm mượt nào mà không công bố. Các ngưỡng này là lựa chọn mang tính khám phá, không phải
kiểm định ý nghĩa thống kê. Nhãn mô tả toàn bộ giai đoạn của lượt chạy và không thay đổi theo bộ
lọc năm. Nhãn “emerging” chỉ có nghĩa là mới xuất hiện trong bộ dữ liệu/từ vựng này, không phải
thời điểm phát minh thực tế. Các bài báo đại diện cho phép kiểm tra trực tiếp các trường hợp khớp.

Tư cách thành viên chủ đề hiện chỉ cung cấp tần suất tuyệt đối/tương đối theo năm và bộ lọc chủ
đề, nhưng không gán nhãn `rising`/`declining`/`emerging`. Việc phân loại chỉ áp dụng cho thuật
ngữ (`term`) trong schema 1.0.0; phân loại ở cấp độ chủ đề được trì hoãn cho đến khi có phương
pháp luận và đánh giá riêng đủ cơ sở cho bộ lexicon chủ đề chồng lấp. Không suy diễn nhóm xu
hướng của chủ đề từ nhãn của thuật ngữ.

## Dashboard và khả năng tái lập

Tính trước từng năm cho toàn bộ bài báo, từng chủ đề và từng thuật ngữ được giữ lại. Tại một thời
điểm chỉ chọn được chủ đề HOẶC thuật ngữ. Các biểu đồ số đếm và trích dẫn/ảnh hưởng dùng chung
phạm vi đang chọn với bảng bài báo. Nhóm xu hướng (`trend_group`) chỉ tác động lên các bảng thuật
ngữ. ID lượt chạy đồ thị/phân tích nguồn, độ phủ, bảng loại trừ và cảnh báo hội tụ luôn được hiển
thị rõ. Quá trình tạo dữ liệu chạy bằng Spark; máy chủ dashboard chỉ đọc một bundle giới hạn kích thước.

Manifest ghi nhận phiên bản, các ngưỡng, mã băm nguồn, revision, trạng thái dirty-tree và mã băm
mã nguồn tiến hóa. Fixture chạy trên cây thư mục chưa sạch (dirty-tree) là bằng chứng phát triển,
không phải bằng chứng cho lượt chạy production đã commit/phát hành. Cần xác minh đối soát số đếm,
fixture tính tay và hành vi bộ lọc trước khi diễn giải kết quả trên toàn bộ bộ dữ liệu.
