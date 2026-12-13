# Sổ tay Chốt Dự án (Tag → Release → Deployment) & Hướng dẫn Chụp ảnh Minh chứng

[← README gốc](../../README.md) · [Trung tâm tài liệu](../README.md) · [scripts/release/](../../scripts/release/README.md)

> **Nguyên tắc bất di bất dịch:** Chỉ kích hoạt quy trình tạo tag chốt dự án (`v1.0.0` và `project-final`) **sau khi đã xác minh đầy đủ** Stage D hoàn tất, Apache Airflow chạy ổn định không lỗi và toàn bộ bằng chứng đã được lưu trữ sạch sẽ trên nhánh `main`. Quy trình do **Repository Owner** tự thực thi.

---

## 1. Điều kiện tiên quyết để chốt dự án (Project Closure Gate)

Công cụ `scripts/release/check_closure_readiness.py` hoạt động theo nguyên tắc **fail-closed** (một hạng mục chưa đạt là chặn toàn bộ lệnh tạo tag/release):

| Cổng kiểm tra | Yêu cầu bắt buộc để `PASS` |
|---|---|
| **Stage A — Data Engineering** | `status` = `COMPLETED`/`SUCCESS`, `papers_count = 3,079,007`, `internal_edges_count = 25,166,994`, `quarantined_records_count = 0`, chiều trích dẫn `citing_paper_id -> cited_paper_id`. |
| **Stage B — Graph Construction** | `status` = `COMPLETED`/`SUCCESS`, `validation_status` đạt, `integrity_status = PASS`, số nút/cạnh khớp chính xác Stage A. |
| **Stage C — PySpark Analytics** | `status = SUCCESS`, `pagerank_convergence_status = CONVERGED`, `warnings = []`, `source_graph_run_id` khớp Stage B, số nút/cạnh khớp Stage B. |
| **Stage D — Evolution & Dashboard** | `status` trong `{COMPLETED, SUCCESS, SUCCESS_WITH_WARNINGS}`, có `run_id` và `hdfs_manifest_uri`, `source_graph_run_id` khớp Stage B, `source_analytics_run_id` khớp Stage C, và **`dashboard_check = PASS`**. |
| **Điều phối Apache Airflow** | `status` trong `{COMPLETED, SUCCESS, PASS}`, có `dag_id` và `dag_run_id`, **`dag_run_state = success`**, **`failed_tasks = 0`**, và `airflow_health_status = HEALTHY` (hoặc `verify_airflow = PASS`). |
| **Kiểm thử & CI** | Toàn bộ test Python thuần (`tests/test_prepare_graph_data.py`, `tests/graph/`, `tests/evolution/`, `tests/release/`) và PySpark cục bộ đều xanh trên GitHub Actions. |
| **Giấy phép & Ảnh Dashboard** | Có tệp `LICENSE` (MIT) tại root, `README.md` có khung nhúng `docs/assets/dashboard-overview.png` và tệp ảnh PNG/JPEG/WebP hợp lệ đã tồn tại. |
| **Bảo mật & Redaction** | Không để lộ AWS Access Key (`AKIA...`), EC2 Instance ID (`i-...`) hay private VPC hostname (`ip-172-31-...`) trong hồ sơ công khai. |
| **Trạng thái Git** | Đang đứng trên nhánh `main`, working tree sạch (`git status` rỗng), tag `v1.0.0` và `project-final` chưa tồn tại. |

### 1.1. Xác minh nhanh Stage D & Airflow trên EC2 trước khi chốt

Trên máy chủ EC2 dùng chung (qua AWS SSM):

~~~bash
# 1. Kiểm tra sức khỏe toàn bộ 9 dịch vụ hệ thống (HDFS, YARN, Spark, Postgres, Airflow)
/opt/cna/scripts/cna-healthcheck
bash ops/ec2/verify-airflow.sh

# 2. Xác nhận Stage D đã publish manifest & dashboard sẵn sàng
hdfs dfs -cat /cna/evolution/latest.json
python -m scripts.evolution.dashboard --check --latest hdfs://localhost:9000/cna/evolution/latest.json
~~~

> **Lưu ý tham số Stage D & Airflow (từ đợt UAT):**
> - Ở Stage D, để `dashboard_bundle.json` không vượt ngưỡng mặc định `16 MiB`, hãy chạy với `--max-terms 20 --top-k-papers 5` (hoặc nâng tường minh `--max-bundle-bytes 134217728 --max-bundle-rows 300000` nếu muốn giữ 100 thuật ngữ).
> - Ở Stage C trên toàn bộ dữ liệu V10, dùng `--max-iter 100 --tol 1e-6 --strict-convergence` (thực tế hội tụ ở vòng 50).

### 1.2. Cập nhật snapshot cloud cuối cùng (`cloud_run_lineage.json`)

Sau khi Stage D và Airflow hoàn tất không lỗi, tạo thư mục snapshot mới (ví dụ `results/cloud_snapshot_YYYYMMDD/cloud_run_lineage.json`) hoặc cập nhật snapshot mới nhất với hai khối bắt buộc sau (giữ nguyên redaction — không ghi EC2 instance ID hay IP riêng):

~~~json
{
  "stages": {
    "stage_d_evolution": {
      "status": "SUCCESS",
      "run_id": "<EVOLUTION_RUN_ID>",
      "source_graph_run_id": "<STAGE_B_RUN_ID>",
      "source_analytics_run_id": "<STAGE_C_RUN_ID>",
      "hdfs_manifest_uri": "hdfs://localhost:9000/cna/evolution/runs/<EVOLUTION_RUN_ID>/evolution_manifest.json",
      "dashboard_check": "PASS"
    },
    "airflow_orchestration": {
      "status": "SUCCESS",
      "dag_id": "cna_citation_pipeline",
      "dag_run_id": "<AIRFLOW_DAG_RUN_ID>",
      "dag_run_state": "success",
      "failed_tasks": 0,
      "airflow_health_status": "HEALTHY"
    }
  }
}
~~~

---

## 2. Hướng dẫn Chụp ảnh Minh chứng Hoàn thiện Dự án

Bộ ảnh minh chứng giúp người đọc, giảng viên hoặc nhà tuyển dụng thấy ngay năng lực thực tế của hệ thống trên `README.md` và trong gói lưu trữ cuối cùng ngay cả sau khi bạn đã tắt máy chủ AWS EC2.

### 2.1. Quy tắc chuẩn khi chụp ảnh (áp dụng cho mọi ảnh)

1. **Độ phân giải khuyến nghị:** `1440×900` hoặc `1920×1080`, phóng đại trình duyệt `100%` (không zoom lệch gây vỡ biểu đồ).
2. **Giao diện sạch:** Ẩn thanh dấu trang (bookmarks bar), ẩn các tab cá nhân khác, chỉ chụp khung ứng dụng chính.
3. **Bảo mật bắt buộc (Redaction):** Tuyệt đối **che/cắt bỏ** EC2 Instance ID (`i-...`), địa chỉ IP nội bộ/công khai, AWS Account ID (12 chữ số ở góc phải AWS Console), email cá nhân hoặc chuỗi token.
4. **Định dạng & dung lượng:** Xuất `.png` (sắc nét cho chữ và biểu đồ), dung lượng mỗi ảnh nên dưới `1.5 MB`.

### 2.2. Danh sách ảnh cần chụp & cách mở đúng giao diện

#### Ảnh 1 (BẮT BUỘC cho `README.md` gốc): Dashboard tổng quan — `docs/assets/dashboard-overview.png`

- **Cách mở Dashboard từ Stage D trên EC2 (khuyến nghị cho ảnh chốt cuối):**
  1. Trên EC2, khởi động máy chủ dashboard gắn với manifest Stage D chính thức:
     ~~~bash
     python -m scripts.evolution.dashboard \
       --manifest "hdfs://localhost:9000/cna/evolution/runs/<EVOLUTION_RUN_ID>/evolution_manifest.json" \
       --host 127.0.0.1 --port 8090
     ~~~
  2. Trên máy Windows cá nhân, mở đường hầm AWS SSM Port Forwarding:
     ~~~powershell
     aws ssm start-session `
       --region ap-southeast-1 `
       --target <EC2_INSTANCE_ID> `
       --document-name AWS-StartPortForwardingSession `
       --parameters "portNumber=8090,localPortNumber=8090"
     ~~~
  3. Mở trình duyệt tại `http://127.0.0.1:8090`.
- **Cách thay thế (nếu chụp nhanh chế độ báo cáo đã commit tại máy local):**
  ~~~bash
  python -m scripts.evolution.dashboard
  # Mở http://127.0.0.1:8080
  ~~~
- **Khung hình cần thấy rõ trong 1 ảnh toàn cảnh:**
  - Tiêu đề Dashboard + các thẻ KPI toàn kho (`3,079,007` bài báo, `25,166,994` cạnh trích dẫn nội bộ, trạng thái PageRank `CONVERGED`).
  - Biểu đồ chính (tiến hóa theo năm / thuật ngữ nổi bật hoặc phân phối bậc thang `log(1+n)`).
  - Một phần bảng xếp hạng Top bài báo ảnh hưởng (`in_degree` / `PageRank`) và thẻ nguồn gốc (Provenance / Run ID).
- **Nơi lưu tệp:** `docs/assets/dashboard-overview.png` → **tự động hiển thị ngay tại mục "Xem trước Dashboard" trên [README.md](../../README.md)!**

#### Ảnh 2 (Khuyến nghị mạnh): Airflow DAG chạy xanh toàn tuyến — `docs/assets/airflow-dag-success.png`

- **Cách mở:** Mở SSM Port Forwarding cổng `8080` → truy cập `http://127.0.0.1:8080` → mở DAG `cna_citation_pipeline`.
- **Khung hình cần thấy rõ:** Chế độ **Grid** hoặc **Graph** hiển thị đầy đủ chuỗi task (`preflight_check` → `prepare_canonical_data` → `verify_and_publish_handoff` → `build_and_validate_graph` → `compute_graph_metrics` → `build_evolution_outputs` → `dashboard_readiness_check` → `publish_run_lineage_summary`) đều màu xanh lá (**`success`**, `0 failed`), kèm thời lượng và `dag_run_id`.
- **Nơi lưu tệp:** `docs/assets/airflow-dag-success.png`.

#### Ảnh 3 (Khuyến nghị): YARN ResourceManager / Spark History — `docs/assets/yarn-spark-history.png`

- **Cách mở:** Mở SSM Port Forwarding cổng `18080` (Spark History Server) hoặc `8088` (YARN UI) → mở `http://127.0.0.1:18080` hoặc `http://127.0.0.1:8088`.
- **Khung hình cần thấy rõ:** Danh sách ứng dụng Spark cho Stage B, Stage C và Stage D ở trạng thái `FINISHED / SUCCEEDED` kèm `application_id` và thời gian chạy thực tế (cắt/ẩn hostname nội bộ nếu xuất hiện trên cột node).
- **Nơi lưu tệp:** `docs/assets/yarn-spark-history.png`.

#### Ảnh 4 (Tùy chọn): Bằng chứng đối soát CLI & HDFS — `docs/assets/hdfs-lineage-cli.png`

- Chụp 1 màn hình terminal sạch hiển thị:
  1. `/opt/cna/scripts/cna-healthcheck` (`OVERALL STATUS: HEALTHY`)
  2. `bash ops/ec2/verify-airflow.sh` (`VERIFY_AIRFLOW=PASS`)
  3. `python -m scripts.release.check_closure_readiness` (`Trạng thái tổng thể : PASS`)
- **Nơi lưu tệp:** `docs/assets/hdfs-lineage-cli.png`.

### 2.3. Đưa thêm ảnh phụ vào README (nếu muốn)

`README.md` gốc đã đặt sẵn 1 khung hiển thị nổi bật cho `docs/assets/dashboard-overview.png`. Nếu muốn trưng bày thêm ảnh Airflow và Spark trong `results/cloud_snapshot_YYYYMMDD/CLOUD_RESULTS_SUMMARY.md` hoặc trong phần phụ lục của `README.md`, dùng cú pháp chuẩn:

~~~markdown
![Airflow DAG End-to-End Success](docs/assets/airflow-dag-success.png)
![YARN / Spark History Completed Applications](docs/assets/yarn-spark-history.png)
~~~

---

## 2.5. Cổng bảo mật bổ sung trước khi phát hành

- Cài Tesseract OCR trên máy chạy kiểm định; GitHub Actions cài công cụ này tự động.
- Chạy `python -m scripts.release.scan_security_artifacts` để quét cấu hình, mã vận hành, tài liệu, DOCX và ảnh. Scanner fail-closed nếu file không đọc được hoặc OCR không chạy.
- Airflow DAG không nhận `app_dir` do người trigger cung cấp; deployment phải nằm tại `/opt/cna/releases/app/citation-network-analytics` và không được writable bởi user `airflow`.
- Release tag phải trỏ chính xác tới commit đã kiểm định. Tag push phải reachable từ `main`; manual release chỉ được dispatch từ HEAD mới nhất của `main` và không được tái sử dụng tag.
- Chi tiết threat model, dữ liệu được quét và giới hạn scanner: [Release Security Gates](../security/release-security-gates.md).

---

## 2.5. Các gate bảo mật bổ sung trước khi phát hành

- Cài Tesseract OCR trên máy chạy kiểm định; GitHub Actions cài công cụ này tự động.
- Chạy `python -m scripts.release.scan_security_artifacts` để quét cấu hình, mã vận hành, tài liệu, DOCX và ảnh. Scanner fail-closed nếu file không đọc được hoặc OCR không chạy.
- Airflow DAG không nhận `app_dir` do người trigger cung cấp; deployment phải nằm tại `/opt/cna/releases/app/citation-network-analytics` và không được writable bởi user `airflow`.
- Release tag phải trỏ chính xác tới commit đã kiểm định. Tag push phải reachable từ `main`; manual release chỉ được dispatch từ HEAD mới nhất của `main` và không được tái sử dụng tag.
- Revision trong Stage D `run_id` phải là ancestor của code phát hành và không được có thay đổi trong `scripts/evolution/`, `scripts/graph/run_manager.py` hoặc `scripts/graph/schemas.py` kể từ revision đó. Nếu có drift, cần chạy lại Stage D trên code hiện tại.
- Chi tiết threat model, dữ liệu được quét và giới hạn scanner: [Release Security Gates](../security/release-security-gates.md).

---

## 3. Quy trình Owner tự chạy: Tag → Release → Deployment → Chốt dừng dự án vĩnh viễn

### Bước 1 — Chuẩn bị & Merge nhánh về `main`

1. Commit ảnh chụp `docs/assets/dashboard-overview.png` (và các ảnh minh chứng bổ sung nếu có) cùng snapshot `results/cloud_snapshot_YYYYMMDD/` chứa bằng chứng Stage D & Airflow.
2. Mở Pull Request vào `main`, chờ GitHub Actions CI (`python-tests` và `spark-tests`) **xanh hoàn toàn**, rồi merge vào `main`.
3. Chuyển về `main` mới nhất trên máy cá nhân:
   ~~~bash
   git switch main
   git pull --ff-only origin main
   git status
   ~~~

### Bước 2 — Chạy Dry-Run kiểm tra toàn bộ cổng chốt (An toàn, không tạo tag)

~~~bash
python -m scripts.release.finalize_project --tag v1.0.0 --final-tag project-final
~~~

- Nếu thấy `[BLOCK]` ở bất kỳ cổng nào (ví dụ Stage D chưa xong, Airflow còn `failed_tasks > 0`, thiếu ảnh dashboard hoặc nhánh chưa sạch), script sẽ **dừng lại ngay lập tức** và ghi rõ nguyên nhân cần khắc phục.
- Chỉ tiếp tục Bước 3 khi màn hình báo **`[DRY-RUN HOÀN TẤT] Tất cả cổng đều ĐẠT`**.

### Bước 3 — Bật GitHub Pages (một lần duy nhất, nếu muốn triển khai trang lưu trữ tĩnh)

Trên GitHub repository: vào **Settings → Pages → Build and deployment → Source** chọn **`GitHub Actions`**.
*(Nếu không muốn bật GitHub Pages, bạn vẫn có thể chạy workflow qua tab **Actions → Release & Project Closure → Run workflow** với `dry_run=false` và `deploy_pages=false`.)*

### Bước 4 — Owner thực thi tạo Tag & đẩy lên GitHub (kích hoạt Release + Deployment)

~~~bash
python -m scripts.release.finalize_project \
  --tag v1.0.0 \
  --final-tag project-final \
  --execute \
  --confirm-project-closure \
  --push
~~~

Lệnh này thực hiện:
1. Kiểm định lại toàn bộ cổng Stage A–D, Airflow, `LICENSE`, ảnh dashboard, redaction và chạy bộ `pytest` Python thuần.
2. Tạo 2 annotated tag bất biến kèm đầy đủ `run_id` của cả 4 giai đoạn + Airflow:
   - `v1.0.0`: phiên bản phát hành chính thức hoàn thiện dự án.
   - `project-final`: **tag đánh dấu dừng phát triển dự án vĩnh viễn**.
3. Đẩy tag lên `origin`, tự động kích hoạt workflow [`.github/workflows/release-closure.yml`](../../.github/workflows/release-closure.yml):
   - Chạy lại toàn bộ cổng kiểm định + kiểm thử Python & PySpark trên runner sạch của GitHub.
   - Đóng gói `citation-network-analytics-<tag>-evidence-bundle.tar.gz`, `closure_readiness_report.json`, `RELEASE_NOTES.md` và `SHA256SUMS.txt`.
   - Tạo **GitHub Release** và bản ghi **GitHub Environment Deployment** (`project-closure`).
   - Triển khai **GitHub Pages** (`github-pages`) trang lưu trữ tĩnh hiển thị số liệu chốt, bảng truy vết toàn tuyến và ảnh Dashboard.

---

## 4. Các hình thức chốt hoàn thành & dừng dự án vĩnh viễn khác

Sau khi workflow **Release & Project Closure** báo xanh và bạn đã kiểm tra kỹ GitHub Release + trang GitHub Pages:

1. **Đóng toàn bộ GitHub Issues, Pull Requests và Milestones còn mở:**
   - Với các issue mở rộng ngoài phạm vi (nếu còn), để lại bình luận ngắn gọn dẫn tới Release `v1.0.0` / `project-final` rồi đóng (`Close as completed` hoặc `not planned`).
2. **Bảo vệ tag chốt dự án (Tag Protection / Rulesets):**
   - Vào **Settings → Rules → Rulesets** (hoặc **Tags**) tạo quy tắc chặn xóa/force-push với `v*` và `project-final`.
3. **Đóng băng repository vĩnh viễn (Public Archive — chỉ đọc):**
   - Khi chắc chắn **không còn chỉnh sửa bất kỳ tệp nào nữa**, vào **Settings → General → Danger Zone → Archive this repository**.
   - GitHub sẽ gắn nhãn *"This repository has been archived by the owner. It is now read-only."* — đây là chuẩn công nghiệp để chốt dừng dự án vĩnh viễn mà vẫn giữ nguyên GitHub Release, Tags, README, ảnh Dashboard và GitHub Pages cho người xem tra cứu.
4. **Dừng / Hủy hạ tầng AWS để tránh phát sinh chi phí:**
   - Xác nhận đã sao lưu đủ bằng chứng cần thiết về local/Git.
   - Stop hoặc Terminate EC2 instance, kiểm tra EBS volumes / Elastic IPs / Snapshots dư thừa và xác nhận **AWS Billing & Cost Management** không còn tài nguyên tính phí chạy ngầm.
