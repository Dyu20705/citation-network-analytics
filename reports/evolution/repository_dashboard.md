# Dashboard từ các báo cáo đã commit

Phạm vi người dùng hiện tại: chỉ sử dụng dữ liệu đã có sẵn trong Git. Bỏ qua `graph-handoff.zip`
và không chạy bước nạp dữ liệu (ingestion), dựng đồ thị, tính bậc hay PageRank. Lệnh mặc định
hiện là `python -m scripts.evolution.dashboard`.

## Các nguồn dữ liệu đã quan sát

Commit nguồn: `e17542aa563198b4817b24b3d56019c7d6138f80`. Máy chủ đọc bốn blob báo cáo cố định
từ commit đó bằng Git, không đọc các tệp chưa commit hay artifact fixture tự sinh. Khi khởi động
lại, máy chủ sẽ ghim `HEAD` hiện hành tại thời điểm khởi động.

| Nguồn | Mục đích sử dụng |
|---|---|
| reports/analytics/degree_distribution.json | Số đếm toàn cục, biểu đồ phân phối bậc chính xác và các phân vị tóm tắt đã báo cáo |
| reports/analytics/ranking_comparison.md | Ba danh sách top 20 độc lập và các hệ số tương quan Pearson |
| reports/analytics/analytics_execution_report.md | Lượt chạy phân tích lịch sử và trạng thái hội tụ của PageRank |
| reports/graph/graph_manifest.json | Lượt chạy dựng đồ thị và đối soát tính nhất quán số đếm |

Giá trị nguồn đã quan sát: **3,079,007 bài báo**, **25,166,994 cạnh nội bộ**,
**353,474 bài báo cô lập**. Mỗi danh sách xếp hạng có **20 dòng**. Báo cáo PageRank ghi nhận
trạng thái **NOT_CONVERGED**, sau **10 vòng lặp**. Đây là các quan sát được tái sử dụng từ nguồn,
không phải phép tính do dashboard tự thực hiện.

Bộ lọc năm/tiêu đề/ID chỉ hoạt động trong phạm vi danh sách top 20 đã báo cáo đang chọn, giữ
nguyên thứ hạng và thành phần gốc. Chúng không làm thay đổi số đếm toàn cục hay phân phối bậc.
Xu hướng theo năm xuất bản của toàn kho và xu hướng thuật ngữ/chủ đề không có sẵn từ các báo cáo
đã commit này và không được hiển thị ở chế độ mặc định. Các tiêu đề trong báo cáo đã bị cắt gọn.
Bản revision mã nguồn phân tích gốc và liên kết chính xác đến lượt chạy đồ thị nguồn chưa được
ghi nhận; chỉ riêng việc số đếm khớp nhau không đủ để xác minh phả hệ dữ liệu (lineage).

## Kiểm chứng đã thực hiện — 2026-12-03

```bash
.venv/bin/python -m scripts.evolution.dashboard --check

.venv/bin/python -m pytest -v tests/evolution/test_repository_reports.py tests/evolution/test_dashboard.py tests/test_prepare_graph_data.py tests/graph/test_run_manager.py tests/graph/test_preview.py --junitxml=test-reports/repository-dashboard.xml

.venv/bin/python -m compileall -q scripts/evolution tests/evolution
git diff --check
```

Kiểm tra sẵn sàng trả về mã thoát 0 cho lượt chạy phân tích lịch sử. Pytest ghi nhận
**64 passed, 12 subtests passed** trong **1.43 giây**, không có lỗi hay bài kiểm thử bị bỏ qua.
Các kiểm thử HTTP đã kiểm tra giao diện HTML chế độ báo cáo và kết quả API có lọc. Cú pháp
JavaScript được kiểm tra bằng Node cho cả hai mẫu dashboard. Kiểm tra biên dịch và `git diff`
đều đạt. Không có tệp lưu trữ nào được mở và không có job Spark nào được chạy cho chế độ này.
Các kiểm tra này không khẳng định việc kiểm chứng trực quan trên trình duyệt hay giao diện di động.

Pipeline cohort tùy chọn vẫn tách biệt. Dữ liệu mô phỏng (mock), các kiểm thử Spark đi kèm và
các báo cáo thực thi dữ liệu tổng hợp được giữ cục bộ và loại trừ khỏi Git. Báo cáo này không
tuyên bố đã hoàn thành các tiêu chí nghiệm thu TE-01 theo năm/chủ đề vốn chưa khả dụng.

## Kiểm chứng giao diện Hybrid Workbench & Graph Explorer — 2026-12-10

- **Kiểm thử tự động (`pytest`):** Đã chạy đầy đủ `tests/evolution/test_dashboard.py`, `tests/evolution/test_repository_reports.py`, `tests/graph/test_explorer_index.py`, `tests/graph/test_preview.py`, `tests/graph/test_run_manager.py` và `tests/test_prepare_graph_data.py` (tất cả đạt; không có bài kiểm thử nào bị bỏ qua hoặc làm yếu). Kiểm tra cú pháp JavaScript bằng Node cho `graph-explorer.js`, `reports.html`, `index.html`, biên dịch Python (`compileall`) và `git diff --check` đều đạt.
- **Kiểm chứng trực quan trên trình duyệt thực:** Đã kiểm tra thực tế trên `http://127.0.0.1:8765` tại các khung nhìn **Desktop (`1440×900`)**, **Laptop (`1280×800`)**, **Tablet (`768×1024`)** và **Mobile (`390×844`)** với 0 lỗi console, 0 lỗi HTTP, không tràn ngang ở mọi khung nhìn, kiểm chứng đầy đủ tương tác click nút SVG cập nhật Inspector, mở rộng vùng lân cận (`Focus & Expand Neighborhood` / 2 hop), nút quay lại lịch sử và biểu đồ luồng Sankey theo giai đoạn năm.
- **Giới hạn nghiệm thu dữ liệu thật cho Graph Explorer (ghi nhận trung thực):** Các thống kê Overview/Influence trong kiểm chứng sử dụng báo cáo thật đã commit trong Git (`3,079,007` bài báo, `25,166,994` cạnh, trạng thái PageRank `NOT_CONVERGED` sau 10 vòng lặp). Riêng việc kiểm chứng trình duyệt của Graph Explorer sử dụng chỉ mục SQLite dựng từ một lượt chạy fixture theo đúng định dạng công bố CG-02 (`40` nút, `93` cạnh) vì môi trường Windows cục bộ hiện không có cụm HDFS đang chạy, không có CLI `hdfs` hay `pyspark`, và không có thư mục `runs/run_id=...` đã công bố cục bộ trên đĩa. Nghiệm thu dữ liệu đầy đủ 3,08 triệu nút cho Graph Explorer vẫn cần dựng chỉ mục từ lượt chạy Spark CG-02 đã công bố trên HDFS/EC2.
