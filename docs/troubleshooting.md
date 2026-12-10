# Hướng dẫn xử lý sự cố

[← Trung tâm tài liệu](README.md) · [← Hướng dẫn bắt đầu](getting-started.md)

Hướng dẫn này bao quát các sự cố thường gặp khi phát triển cục bộ, với Python, Spark, Hadoop/HDFS, toàn vẹn dữ liệu và lượt chạy toàn bộ dữ liệu. Hãy chẩn đoán môi trường trước; tránh thay đổi phiên bản, manifest, phân quyền hoặc dữ liệu sẵn có như những cách xử lý tình thế thiếu kiểm chứng.

## 1. Bước chẩn đoán đầu tiên

Ghi nhận trạng thái môi trường trước khi chỉnh sửa bất kỳ thành phần nào:

~~~bash
git status --short
git --version
python --version
python scripts/setup_env.py --check
java -version
python -c "import pyspark; print(pyspark.__version__)"
~~~

Với lượt chạy trên HDFS, thu thập thêm thông tin sau:

~~~bash
which hdfs
echo "$JAVA_HOME"
echo "$HADOOP_HOME"
echo "$HADOOP_CONF_DIR"
hdfs version
hdfs getconf -confKey fs.defaultFS
hdfs dfs -ls /
~~~

Ghi lại chính xác câu lệnh, toàn bộ traceback, hệ điều hành, phiên bản runtime và graph run ID. Xóa mật khẩu, token, private key và thông tin hạ tầng nhạy cảm trước khi chia sẻ log.

## 2. Phiên bản Python quá cũ

**Triệu chứng**

- setup_env.py dừng lại và báo cần Python 3.11+.
- Môi trường ảo sử dụng trình thông dịch cũ hơn dự kiến.
- Cài đặt gói báo thành công nhưng dự án lỗi lúc chạy do lệch trình thông dịch.

**Kiểm tra**

~~~bash
python --version
python3 --version
~~~

Trên Windows:

~~~powershell
py -0p
py -3.11 --version
~~~

**Cách xử lý**

Sử dụng Python 3.11 trở lên và tạo môi trường ảo bằng đúng trình thông dịch đó một cách tường minh:

~~~bash
python3.11 -m venv .venv
~~~

Trên Windows:

~~~powershell
py -3.11 -m venv .venv
~~~

Kích hoạt môi trường và xác nhận lại python --version trước khi cài đặt các tệp requirements.

## 3. pip cài đặt vào nhầm môi trường

**Triệu chứng**

- Quá trình cài đặt báo thành công, nhưng Python không thể import pytest, yaml hoặc pyspark.
- which python và pip --version trỏ về hai môi trường khác nhau.
- Gói đã cài toàn cục hiển thị bên ngoài .venv nhưng không có bên trong .venv.

**Kiểm tra**

~~~bash
which python
python -m pip --version
python -m pip show pytest PyYAML pyspark
~~~

Trên Windows:

~~~powershell
Get-Command python
python -m pip --version
~~~

**Cách xử lý**

Kích hoạt đúng .venv mục tiêu và gọi pip thông qua trình thông dịch đang hoạt động:

~~~bash
python -m pip install -r requirements-test.txt
~~~

Đối với kiểm thử Spark:

~~~bash
python -m pip install -r requirements-spark.txt
~~~

Nếu môi trường bị sai lệch, chỉ xóa và tạo lại thư mục .venv cục bộ. Không xóa dữ liệu dự án hay các tệp runtime dùng chung.

## 4. PowerShell không thể kích hoạt .venv

**Triệu chứng**

PowerShell báo việc thực thi script đang bị vô hiệu hóa khi chạy script kích hoạt môi trường ảo.

**Cách xử lý**

Chỉ cho phép chạy script trong phạm vi tiến trình hiện tại:

~~~powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
~~~

Hoặc bỏ qua bước kích hoạt và gọi trực tiếp trình thông dịch bên trong môi trường ảo:

~~~powershell
.\.venv\Scripts\python.exe -m pytest -v
~~~

## 5. Không tìm thấy Java

**Triệu chứng**

- Thông báo java không được nhận diện hoặc command -v java không trả về kết quả.
- setup_env.py báo Java không khả dụng.
- PySpark lỗi khi khởi động Java gateway.

**Kiểm tra**

~~~bash
which java
echo "$JAVA_HOME"
java -version
~~~

Trên Windows:

~~~powershell
where.exe java
$env:JAVA_HOME
java -version
~~~

**Cách xử lý**

1. Cài đặt JDK tương thích với runtime Spark.
2. Thiết lập JAVA_HOME trỏ tới thư mục gốc của JDK, không trỏ vào thư mục bin.
3. Thêm thư mục bin của JDK vào PATH.
4. Mở cửa sổ terminal mới và chạy lại java -version.
5. Chạy lại python scripts/setup_env.py --check.

CI của repository sử dụng Java 17. Lượt chạy đồ thị đầy đủ lịch sử được ghi nhận trong tài liệu dùng một runtime Spark trên WSL khác; hãy bám theo runbook tương ứng thay vì giả định cấu hình CI cục bộ là giống hệt.

## 6. PySpark không thể import hoặc khởi chạy

**Triệu chứng**

- ModuleNotFoundError: No module named pyspark.
- Khởi tạo SparkSession thất bại.
- Tiến trình Java gateway thoát trước khi trả về cổng kết nối.
- Xuất hiện ngoại lệ không tương thích giữa Java / Spark lúc khởi động.

**Kiểm tra**

~~~bash
python -c "import sys; print(sys.executable)"
python -c "import pyspark; print(pyspark.__version__)"
java -version
python scripts/setup_env.py --check
~~~

**Cách xử lý**

1. Xác nhận Python đang hoạt động chính là trình thông dịch đã cài requirements-spark.txt.
2. Cài đặt nhóm dependency của repository thay vì một phiên bản PySpark tùy ý.
3. Xác nhận Java khả dụng trong cùng shell đó.
4. Kiểm tra xem có bản phân phối Spark riêng biệt hay biến SPARK_HOME nào đang ghi đè gói PySpark cục bộ kỳ vọng hay không.
5. Chạy một bài kiểm thử đồ thị trọng tâm trước khi thử trên bộ dữ liệu đầy đủ.

Không tự ý nâng cấp riêng lẻ Spark, PySpark và Java mà chưa kiểm chứng ma trận tương thích.

## 7. Không tìm thấy các lệnh Hadoop

**Triệu chứng**

- hdfs: command not found.
- Thiếu start-dfs.sh.
- Pipeline đồ thị không thể phân giải URI filesystem HDFS.

**Nguyên nhân**

Chưa cài đặt binary Hadoop hoặc chưa cấu hình biến môi trường Hadoop. Việc cài requirements-test.txt hoặc requirements-spark.txt không cài đặt Hadoop.

**Kiểm tra**

~~~bash
which hdfs
echo "$HADOOP_HOME"
echo "$HADOOP_CONF_DIR"
hdfs version
~~~

**Cách xử lý**

1. Cài đặt hoặc xác định vị trí bản phân phối Hadoop theo yêu cầu của môi trường đích.
2. Thiết lập HADOOP_HOME trỏ tới thư mục gốc cài đặt Hadoop.
3. Thêm các thư mục bin và sbin tương ứng của Hadoop vào PATH.
4. Thiết lập HADOOP_CONF_DIR trỏ tới thư mục chứa các tệp cấu hình XML Hadoop đang có hiệu lực.
5. Xác nhận URI filesystem đang hoạt động:

~~~bash
hdfs getconf -confKey fs.defaultFS
~~~

Tham khảo [Hướng dẫn dựng đồ thị](graph/graph_construction_guide.md) cho cấu hình WSL đã tài liệu hóa. Không xem môi trường pseudo-distributed cục bộ là bằng chứng cho thấy cụm AWS đã được cấu hình đúng.

## 8. HDFS đang ở Safe Mode hoặc không ghi được đầu ra

**Triệu chứng**

- HDFS báo đang ở trạng thái safe mode.
- Thao tác ghi thất bại với lỗi Permission denied.
- Đường dẫn đích không tồn tại hoặc không thể tạo mới.

**Kiểm tra**

~~~bash
hdfs dfsadmin -safemode get
hdfs dfs -ls /
hdfs dfs -ls <parent-output-directory>
hdfs dfs -test -w <parent-output-directory>
~~~

**Cách xử lý**

- Xác nhận các dịch vụ NameNode và DataNode đang hoạt động ổn định.
- Xác nhận filesystem đã thoát khỏi safe mode trước khi thực hiện ghi.
- Xác nhận người dùng thực thi có đủ quyền trên thư mục đích và các thư mục cha.
- Kiểm tra dung lượng HDFS và log của NameNode/DataNode.
- Liên hệ quản trị viên cụm để xử lý các vấn đề phân quyền hoặc lưu trữ cấp cụm.

Không tắt safe mode hay thay đổi quyền HDFS đệ quy như một cách xử lý mù quáng. Không xóa thư mục đầu ra đồ thị sẵn có để ép chạy lại.

## 9. Kiểm định Source Manifest hoặc Checksum thất bại

**Triệu chứng**

Bước preflight đồ thị báo một hoặc nhiều lỗi sau:

- Thiếu manifest hoặc tệp đầu vào được khai báo.
- Sai lệch kích thước byte.
- Sai lệch SHA-256.
- Sai lệch số lượng bản ghi.
- Phiên bản contract hoặc trạng thái xử lý không được hỗ trợ.

**Kiểm tra**

1. Xác nhận --source-manifest trỏ đúng tệp manifest mong muốn.
2. Kiểm tra các mục output_files trong manifest.
3. Kiểm tra mọi tệp được khai báo đều tồn tại tại đường dẫn đã phân giải.
4. Tính lại SHA-256 cho các tệp thực tế và đối chiếu với manifest.
5. Xác nhận data_contract_version là 1.0.0.
6. Xác nhận processing_status là SUCCESS và reference_direction_status là RESOLVED.

**Cách xử lý**

Khôi phục hoặc truyền lại chính xác gói bàn giao chuẩn, bảo toàn nguyên vẹn từng byte tệp, sau đó xác minh lại. Nếu tệp bị thay đổi trong quá trình truyền tải, hãy truyền lại từ nguồn chân lý.

Không chỉnh sửa manifest để che giấu sai lệch, không đổi tên tệp để vượt qua preflight, và không dùng đầu ra thử nghiệm làm dữ liệu chuẩn khi chưa được phê duyệt. Xem [Data Contract](data/data-contract-v1.md) và [Hướng dẫn dựng đồ thị](graph/graph_construction_guide.md).

## 10. Chiều trích dẫn ở trạng thái UNRESOLVED

**Triệu chứng**

- Manifest xử lý báo reference_direction_status là UNRESOLVED.
- Đầu ra chứa các cặp tham chiếu chưa định hướng thay vì citation_edges_internal.jsonl.
- Preflight đồ thị chặn lượt chạy do ngữ nghĩa trích dẫn chưa được giải quyết.

**Nguyên nhân**

Bộ xử lý đã được chạy mà không có tùy chọn chiều trích dẫn đã phê duyệt, hoặc thiếu phiên bản contract đã phê duyệt.

**Cách xử lý**

Sau khi xác minh contract đã phê duyệt, chạy lại bước xử lý dữ liệu vào một thư mục đầu ra mới với:

~~~bash
--contract-direction paper_to_ref --data-contract-version 1.0.0
~~~

Quy ước đã được phê duyệt là:

~~~text
citing_paper_id -> cited_paper_id
~~~

Không đổi tên các cặp chưa định hướng thành cạnh có hướng hoặc đoán chiều trích dẫn từ tên trường.

## 11. Lượt chạy đồ thị ở trạng thái BLOCKED hoặc FAILED

**Triệu chứng**

- Pipeline đồ thị thoát với mã lỗi khác 0.
- Lượt chạy được đặt vào failed/ thay vì runs/.
- Tệp failure.json hoặc báo cáo kiểm định ghi nhận một điều kiện chặn (blocking).

**Quy trình xử lý**

1. Ghi lại chính xác câu lệnh, run ID và mã thoát (exit code).
2. Kiểm tra failure.json cùng các báo cáo input_validation / graph_validation hiện có của lượt chạy đó.
3. Phân loại nguyên nhân lỗi: chặn do source-manifest, lỗi đầu vào/schema, vi phạm bất biến đồ thị, lỗi filesystem hoặc lỗi thực thi Spark.
4. Xác định tầng chịu trách nhiệm: bộ tạo dữ liệu, mã nguồn đồ thị, cấu hình hoặc hạ tầng.
5. Khắc phục nguyên nhân gốc rễ.
6. Tạo một run ID mới và chạy lại.

CLI đồ thị báo các ý nghĩa mã thoát sau:

| Mã thoát | Ý nghĩa |
|---:|---|
| 0 | Công bố thành công |
| 1 | Lỗi thực thi |
| 2 | Lỗi kiểm định cấu trúc |
| 3 | Lượt chạy bị chặn (blocked) hoặc trùng lặp run-ID |

Một manifest chẩn đoán nằm trong failed không có nghĩa là đồ thị hợp lệ đã được công bố. Hãy giữ lại các tệp chẩn đoán của lượt chạy thất bại để điều tra. Xem [Graph Storage Layout](graph/graph_storage_layout.md).

## 12. Thư mục đầu ra hoặc Run ID đã tồn tại

**Triệu chứng**

- Pipeline xử lý dữ liệu từ chối ghi vào thư mục đầu ra không rỗng.
- Bước khởi tạo lượt chạy đồ thị báo xung đột run-ID hoặc đường dẫn đích đã tồn tại.

**Cách xử lý**

- Dùng một đường dẫn đầu ra mới có đánh phiên bản cho lượt chạy xử lý dữ liệu tiếp theo.
- Tạo một graph run ID mới cho mỗi lượt thực thi hoặc chạy lại đồ thị.
- Bảo toàn các lượt chạy thành công và thất bại trước đó để truy vết nguồn gốc.

Không dùng --overwrite trên dữ liệu chuẩn như một cơ chế chạy lại thường xuyên. Không dùng lại hoặc ghi đè một graph run ID đã được công bố.

## 13. Lượt chạy toàn bộ dữ liệu bị chậm hoặc tràn bộ nhớ

**Triệu chứng**

- Hệ điều hành kết thúc tiến trình.
- Python hoặc Spark báo lỗi hết bộ nhớ.
- Các tệp tạm SQLite hoặc đầu ra đồ thị làm đầy ổ đĩa.
- Lượt chạy đầy đủ chậm hơn rất nhiều so với kiểm thử trên fixture.

**Kiểm tra**

- RAM khả dụng và dung lượng đĩa trống.
- Vị trí và kích thước cơ sở dữ liệu SQLite tạm thời.
- Thông lượng đọc/ghi của filesystem đầu vào/đầu ra.
- Log của Spark driver và executor.
- Cấu hình phân vùng (partition) và bộ nhớ của Spark.
- Kiểm tra xem mã nguồn có gom (collect) tập dữ liệu phân tán lớn về driver hay không.

**Cách xử lý**

- Giữ giai đoạn xử lý dữ liệu chạy theo luồng (streaming); không nạp toàn bộ dữ liệu thô vào list Python hay chỉ mục trong bộ nhớ.
- Giữ các thao tác Spark chạy phân tán; tránh gọi collect() trên toàn bộ tập nút hoặc tập cạnh.
- Đảm bảo đĩa cục bộ đủ chỗ cho chỉ mục SQLite, đầu ra staging và các tệp tạm.
- Đo thông lượng đầu vào và đầu ra trước khi điều chỉnh số lượng partition.
- Điều chỉnh mức độ song song (parallelism) và bộ nhớ Spark phù hợp với năng lực thực tế của máy/cụm.
- Chạy thử trên fixture tổng hợp hoặc mẫu kiểm soát trước khi chạy lại trên toàn bộ bộ dữ liệu.

Một lượt chạy fixture thành công không dự báo được yêu cầu tài nguyên cho toàn bộ bộ dữ liệu. Hãy ghi nhận cấu hình runtime và mức tiêu thụ tài nguyên đo được cho các lượt chạy đầy đủ.

## 14. Kiểm thử đạt ở máy cục bộ nhưng thất bại trên GitHub Actions

**Triệu chứng**

Chạy pytest cục bộ đạt, nhưng một job trên GitHub Actions thất bại hoặc trả về kết quả khác.

**Kiểm tra**

- Mở job thất bại trong tab Actions của repository.
- So sánh phiên bản Python và Java.
- So sánh nhóm dependency đã cài và phiên bản PySpark.
- Kiểm tra chính xác câu lệnh, traceback và báo cáo JUnit đã tải lên.
- Xác nhận module lỗi không phụ thuộc vào dữ liệu cục bộ chưa theo dõi hoặc biến môi trường cục bộ.

**Cách xử lý**

Tái lập đúng nhóm dependency của CI tại máy cục bộ, sau đó chạy lại module kiểm thử bị lỗi. Khắc phục khoảng cách tái lập thay vì nới lỏng kiểm thử hoặc thêm skip theo môi trường mà không có lý do chính đáng.

CI sử dụng fixture tổng hợp và runner được quản lý. CI không phản ánh cụm AWS và không chứng nhận xử lý toàn bộ bộ dữ liệu.

## 15. Sự cố đường dẫn Windows / WSL

**Triệu chứng**

- Tệp tồn tại trên Windows nhưng tiến trình chạy bên trong WSL không tìm thấy.
- Hadoop hoặc Spark nhận đường dẫn ổ đĩa Windows ở nơi yêu cầu đường dẫn Linux.
- Một đường dẫn cục bộ vô tình bị hiểu nhầm là URI HDFS.

**Cách xử lý**

- Chạy câu lệnh trong đúng môi trường nơi tiến trình mục tiêu thực thi.
- Trong WSL, dùng đường dẫn kiểu Linux như /home/... hoặc /mnt/c/... .
- Không truyền trực tiếp đường dẫn C:\... vào các tiến trình Linux.
- Phân biệt rõ đường dẫn tệp cục bộ / URI file:// với URI HDFS.
- Xác nhận URI filesystem đang có hiệu lực bằng hdfs getconf -confKey fs.defaultFS.
- Kiểm tra đường dẫn từ đúng shell và người dùng thực thi Spark.

## 16. Thông tin cần đính kèm khi báo lỗi

Khi mở một GitHub Issue, hãy cung cấp:

- Hệ điều hành và môi trường chạy thực tế là Linux gốc, WSL hay Windows.
- Các phiên bản Python, Java, PySpark, Spark và Hadoop có liên quan.
- Câu lệnh chính xác và thư mục làm việc hiện tại.
- Thông báo lỗi đầy đủ / traceback liên quan.
- Run ID và định danh source manifest đối với lỗi đồ thị.
- Báo cáo kiểm định liên quan, tệp failure.json hoặc liên kết tới CI job.
- Lỗi có tái lập được không và các bước tối thiểu để tái lập.

Xóa thông tin xác thực, access token, private key, dữ liệu cá nhân và địa chỉ hạ tầng nhạy cảm trước khi chia sẻ log.

## 17. Tài liệu liên quan

- [Hướng dẫn bắt đầu](getting-started.md): cài đặt và hướng dẫn thực thi từng bước.
- [Data Contract v1.0.0](data/data-contract-v1.md): ngữ nghĩa dữ liệu chuẩn.
- [Hướng dẫn xử lý dữ liệu](data/processing_usage.md): CLI bộ xử lý dữ liệu và các artifact.
- [Graph Data Contract](graph/graph_data_contract.md): schema đồ thị và các bất biến.
- [Graph Storage Layout](graph/graph_storage_layout.md): staging, lượt chạy đã công bố và lượt chạy thất bại.
- [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md): thực thi và khôi phục đồ thị.
- [Báo cáo thực thi Spark](../reports/graph/spark_execution_report.md): bằng chứng kiểm thử và lượt chạy đầy đủ đã ghi nhận.
