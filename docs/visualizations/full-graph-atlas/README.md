# Citation Network Atlas — Toàn bộ đồ thị AMiner DBLP V10 (6.55 GB)

[← Tài liệu dự án](../../README.md) · [Mở ứng dụng tương tác `index.html`](index.html)

Bộ trực quan hóa **100% toàn đồ thị đã build** từ bộ dữ liệu chuẩn hóa AMiner DBLP-Citation-network V10 (`3,079,007` bài báo · `25,166,994` cạnh trích dẫn nội bộ `citing_paper_id -> cited_paper_id` · `6.55 GB` JSONL), được kết xuất trực tiếp bằng pipeline streaming [scripts/graph/full_graph_viz.py](../../../scripts/graph/full_graph_viz.py) và lưu cố định trong repository (không dùng thư mục cache/tạm).

## Xem trước 2 bản đồ toàn đồ thị (`3072×3072` · 100% nút & cạnh)

### 1. Bản đồ Cấu trúc Mạng (Constellation — Spectral Ordering + Force/Laplacian)

![Bản đồ Cấu trúc Mạng toàn bộ 3.08M nút và 25.17M cạnh](constellation_full.png)

- 11 lĩnh vực khoa học máy tính được sắp xếp phổ (spectral ordering) theo cường độ trích dẫn liên lĩnh vực, sau đó thư giãn lực trên toàn bộ `25,166,994` cạnh.
- Vành ngoài cùng biểu diễn tách biệt `353,474` bài báo cô lập (`in_degree = 0, out_degree = 0`, chiếm `11.48%`).

### 2. Thiên hà Thời gian (Temporal Galaxy · `1936–2018`)

![Thiên hà Thời gian 1936-2018 toàn bộ 3.08M nút và 25.17M cạnh](temporal_galaxy_full.png)

- Tâm biểu diễn các công trình nền tảng thế kỷ 20; các vòng đồng tâm mở rộng dần tới năm `2018` với `25.17M` đường cong trích dẫn hướng từ bài mới về bài nền tảng.

## Chỉ số đã đối soát (khớp 100% Stage A / B / C)

| Chỉ số | Giá trị xác minh |
|---|---:|
| Số nút (bài báo hợp lệ) | `3,079,007` (`1936–2018`) |
| Số cạnh nội bộ (`citing -> cited`) | `25,166,994` |
| Nút liên kết / Nút cô lập | `2,725,533` (`88.52%`) / `353,474` (`11.48%`) |
| Nút dangling (`out_degree = 0`) | `574,884` |
| Bậc vào lớn nhất (`max in_degree`) | `16,229` |
| PageRank toàn cục (`d = 0.85`, `tol = 1e-6`) | **Hội tụ** sau `50` vòng (`L1 = 8.841e-07`, `sum = 1.00000000`) |
| Tỷ lệ phân cụm 11 lĩnh vực CS (lan truyền đồ thị) | `2,940,744 / 3,079,007` (`95.5%`) |

## Cách mở ứng dụng tương tác & tái tạo

- **Mở trực tiếp offline:** mở tệp [`index.html`](index.html) trong trình duyệt (không cần server, hỗ trợ zoom/pan 60 FPS, bật/tắt lớp cạnh & nút, tìm kiếm 699 bài báo lõi, ma trận `12×12` lĩnh vực, bản đồ nhiệt năm `1960–2018`, log-log CCDF và bảng Top 50).
- **Hoặc phục vụ qua HTTP cục bộ:**
  ```bash
  python -m scripts.graph.full_graph_viz --serve-only --output-dir docs/visualizations/full-graph-atlas --port 8095
  ```
- **Tái tạo từ dữ liệu 6.55 GB đã build:**
  ```bash
  python -m scripts.graph.full_graph_viz \
    --input-dir data/processed/aminer_dblp_v10/v2/v2 \
    --output-dir docs/visualizations/full-graph-atlas \
    --size 3072 \
    --pagerank-iters 55
  ```
