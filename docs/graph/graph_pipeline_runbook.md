# Hướng dẫn chạy và tái lập Spark Graph

## Chuẩn bị môi trường

Từ PowerShell, mở `wsl.exe -d Ubuntu-24.04`. Thiết lập Java, Spark, PySpark và HDFS theo [hướng dẫn WSL](graph_construction_guide.md#6-chạy-v2-trên-wsl-và-xuất-ảnh-đồ-thị). Lượt kiểm chứng dùng Spark 4.3.0 trên WSL với HDFS cục bộ. Người chạy Spark cần quyền đọc dữ liệu DE-07 và quyền ghi vào thư mục graph.

## Chạy fixture

Tại thư mục repo trong Ubuntu, chạy:

```bash
python3 -m unittest discover -s tests/graph -v
```

Bộ test kiểm tra schema, chiều cạnh, graph có node cô lập, các trường hợp dữ liệu lỗi và việc giữ nguyên run cũ. Ca tái lập dùng hai run ID trên cùng fixture và đối chiếu counts, phiên bản contract và dấu vân tay mã nguồn.

## Chạy full V2

```bash
set -o pipefail
V2="$PWD/data/processed/aminer_dblp_v10/v2"
HDFS_URI=$(hdfs getconf -confKey fs.defaultFS)
GRAPH="${HDFS_URI%/}/tmp/cg-epic-demo/graph/v1"
RUN_ID=$(python3 -c 'from scripts.graph.run_manager import new_run_id; print(new_run_id())')
mkdir -p results/generated

python3 -m scripts.graph.pipeline \
  --source-manifest "file://$V2/manifest.json" \
  --output-root "$GRAPH" --run-id "$RUN_ID" \
  --data-contract-version 1.0.0 --target-part-mib 128 \
  2>&1 | tee "results/generated/$RUN_ID.log"
```

Ví dụ này ghi vào thư mục HDFS demo. Khi triển khai pipeline trên cụm, đặt `GRAPH` theo layout `/project/citation-network/v10/graph/v1/` đã duyệt và chọn `--source-manifest` do DE-07 bàn giao. Pipeline kiểm tra đường dẫn, schema, SHA-256 và số bản ghi. `--target-part-mib` là kích thước mục tiêu của một part file, tính theo MiB.

## Đọc báo cáo và vẽ đồ thị

Sau khi có `SUCCESS` hoặc `PASS_WITH_WARNINGS` và `published_path`:

```bash
RUN="$GRAPH/runs/run_id=$RUN_ID"
hdfs dfs -ls "$RUN"
hdfs dfs -cat "$RUN/reports/spark_materialization_summary.json"
hdfs dfs -cat "$RUN/reports/graph_validation.json"
hdfs dfs -cat "$RUN/reports/graph_stats.json"

IMG="$PWD/results/generated/tong-quan-$RUN_ID.svg"
python3 -m scripts.graph.overview --run-dir "$RUN" --output "$IMG" \
  && explorer.exe "$(wslpath -w "$IMG")"
```

Chụp sau khi SVG mở. Mỗi dải đi từ nhóm năm của paper trích dẫn sang nhóm năm của paper được trích dẫn. Spark tổng hợp toàn bộ cạnh của run và đối chiếu counts với manifest trước khi vẽ. [Định nghĩa chỉ số](graph_statistics_definitions.md)

## So sánh hai lượt chạy

Ghi `FIRST_RUN` và `SECOND_RUN` từ `published_path` của hai lượt khác nhau. Dùng cùng handoff, mã nguồn và cấu hình:

```bash
python3 -m scripts.graph.compare_runs "$FIRST_RUN" "$SECOND_RUN"
```

`match: true` nghĩa là hai lượt dùng cùng source manifest SHA-256, cùng dấu vân tay mã nguồn, cùng contract và cho cùng counts. Run ID, application ID, thời gian và tên part file là metadata theo từng lượt. [Báo cáo thực thi](../../reports/graph/spark_execution_report.md)

## Bàn giao graph V2

Gói `graph-handoff/` lấy từ một run đã publish, giữ nguyên dữ liệu JSONL và run ID. Gói đặt lại tên part theo thứ tự, ghi đường dẫn tương đối trong manifest và thêm SHA-256 cho từng file. Khi nhận gói qua Drive, giải nén và kiểm tra toàn bộ checksum trước khi cấu hình input cho MapReduce. [Cấu trúc gói và lệnh kiểm tra](graph_handoff_to_mapreduce.md)

## Retry và gọi từ Airflow

Mỗi lượt ghi vào `_staging/run_id=…` và chuyển sang `runs/` khi publish. Nếu có `failed/run_id=…`, đọc `failure.json` và báo cáo chẩn đoán trước khi tạo ID mới. Nếu filesystem lỗi lúc chuyển thư mục, giữ staging cho tới khi kiểm tra xong nguyên nhân.

Airflow có thể gọi CLI với các tham số ở lệnh trên và cấu hình Spark do Project Lead cấp. Job ghi stdout và stderr. Mã thoát `0` là publish thành công, `1` là lỗi thực thi, `2` là kiểm định cấu trúc thất bại, `3` là blocker hoặc run ID xung đột. Phần điều phối Airflow do Project Lead quản lý.
