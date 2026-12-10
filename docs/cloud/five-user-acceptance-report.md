# Báo cáo Nghiệm thu 5 Người dùng & Kiểm thử Đồng thời trên CNA

Thực thi trên EC2 `<EC2_INSTANCE_ID>` (`ap-southeast-1`, AWS Account `<AWS_ACCOUNT_ID>`) vào ngày **2026-12-03 UTC**.

> **Chú giải trạng thái trung thực:**
> - **Đã xác minh (Verified):** Được thực thi trực tiếp và xác nhận qua đầu ra lệnh thực tế.
> - **Bị chặn (Blocked):** Điều kiện tiên quyết nằm ngoài phạm vi tự động hóa của quản trị viên (cụ thể: từng người dùng IAM phải tự đăng ký thiết bị MFA và đăng nhập tương tác).
> - **Khuyến nghị (Recommended):** Hành động tiếp theo dành cho chủ dự án hoặc các thành viên trong nhóm.

## 1. Ma trận nghiệm thu theo từng thành viên

| Hạng mục kiểm tra | `duy` | `bao` | `hieu` | `tuan` | `phong` | Bằng chứng / Ghi chú |
|---|---|---|---|---|---|---|
| 1. Người dùng IAM & chính sách chung (`CNA-Project-Team`) | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | `iam_audit.py` & `iam simulate-principal-policy`: `allowed` khi `MFA=true`, `explicitDeny` khi `MFA=false` |
| 2. Cấu hình thẻ IAM `SSMSessionRunAs` | **Đã xác minh** (`duy`) | **Đã xác minh** (`bao`) | **Đã xác minh** (`hieu`) | **Đã xác minh** (`tuan`) | **Đã xác minh** (`phong`) | `aws iam list-user-tags` xác nhận ánh xạ 1:1 chính xác; đã tạo `SSM-SessionManagerRunShell` với `runAsEnabled=true`, `runAsDefaultUser=""` |
| 3. Đăng ký MFA bởi từng người dùng | **Bị chặn** (`0` thiết bị) | **Bị chặn** (`0` thiết bị) | **Bị chặn** (`0` thiết bị) | **Bị chặn** (`0` thiết bị) | **Bị chặn** (`0` thiết bị) | `aws iam list-mfa-devices` trả về `[]` cho cả 5 người dùng; mỗi thành viên phải tự đăng ký thiết bị MFA ảo |
| 4. Đăng nhập tương tác AWS CLI & mở phiên SSM Run As trực tiếp bằng danh tính IAM | **Bị chặn** (chờ MFA) | **Bị chặn** (chờ MFA) | **Bị chặn** (chờ MFA) | **Bị chặn** (chờ MFA) | **Bị chặn** (chờ MFA) | Bị chặn bởi `CNA-Enforce-MFA-For-Users` cho tới khi hoàn tất bước 3; mô phỏng chính sách IAM với `MFA=true` đạt 5/5 |
| 5. Linux UID, shell `bash`, nhóm `cna-dev`, không có `sudo`/`docker` | **Đã xác minh** (`uid=1001`) | **Đã xác minh** (`uid=1003`) | **Đã xác minh** (`uid=1004`) | **Đã xác minh** (`uid=1005`) | **Đã xác minh** (`uid=1006`) | Đã gỡ `duy` khỏi `sudo`; cả 5 tài khoản đều được xác nhận không thuộc `sudo` hay `docker` |
| 6. Thư mục home cá nhân & `/opt/cna/workspaces/<user>` | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | Quyền sở hữu `<user>:<user>`, mode `0750`, chỉ chủ sở hữu có quyền ghi |
| 7. Thư mục dùng chung `/opt/cna/shared` (`setgid` + `umask 0002`) & chặn ghi thư mục bảo vệ | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | Tệp kiểm tra tạo ra có quyền `cna-dev 664`; mọi thao tác ghi vào `/opt/cna/releases/dags` và `/opt/cna/environments/project-py311` đều bị từ chối |
| 8. Quyền ghi HDFS `/cna/*` & `/user/<user>` + chặn non-superuser | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | **Đã xác minh** | Ghi/đọc/xóa thành công trong `/cna/staging` và `/user/<user>`; lệnh `hdfs dfs -mkdir /unauth_root_dir_*` bị từ chối |
| 9. Kiểm thử smoke Spark-on-YARN (`spark-smoke-test.py`) | **Đã xác minh** (`PASS`) | **Đã xác minh** (`PASS`) | **Đã xác minh** (`PASS`) | **Đã xác minh** (`PASS`) | **Đã xác minh** (`PASS`) | Cả 5 người dùng đều chạy thành công Spark 3.5.10 trên YARN (`SMOKE_TEST_COUNT=3`, đã ghi & kiểm chứng Parquet trên HDFS) |
| 10. Xác thực cá nhân trên Airflow 3.4.0 (`SimpleAuthManager`) | **Đã xác minh** (`admin`, HTTP 201/200) | **Đã xác minh** (`user`, HTTP 201/200) | **Đã xác minh** (`user`, HTTP 201/200) | **Đã xác minh** (`user`, HTTP 201/200) | **Đã xác minh** (`user`, HTTP 201/200) | Đăng nhập token tại `http://127.0.0.1:8080/auth/token` + `GET /api/v2/dags` được xác minh cả trước và sau reboot |

## 2. Truy cập Web UI nội bộ qua SSM Port Forwarding (Đã xác minh)

Được kiểm chứng trực tiếp từ máy trạm bằng `aws ssm start-session --document-name AWS-StartPortForwardingSession`:

- Airflow UI / Health (`8080 -> 18081`): **Đã xác minh** (`HTTP 200`, `metadatabase`/`scheduler`/`dag_processor` khỏe mạnh)
- HDFS NameNode UI (`9870 -> 19870`): **Đã xác minh** (`HTTP 302` -> `/index.html`)
- YARN ResourceManager UI (`8088 -> 18088`): **Đã xác minh** (`HTTP 302` -> `/cluster`)
- Spark History Server UI (`18080 -> 28080`): **Đã xác minh** (`HTTP 200`)

## 3. Kiểm thử tải Spark đồng thời (Đã xác minh)

Hai người dùng khác nhau trong nhóm (`bao` và `hieu`) gửi đồng thời hai job Spark-on-YARN cách nhau 3 giây (`bao` giữ 25 giây, `hieu` giữ 5 giây), đồng thời truy vấn `yarn application -list -appStates ACCEPTED,RUNNING` mỗi 3 giây:

```text
Concurrency poll 3:  RUNNING=0 ACCEPTED=2
Concurrency poll 4:  RUNNING=1 ACCEPTED=1
...
Concurrency poll 12: RUNNING=1 ACCEPTED=1
Concurrency poll 13: RUNNING=0 ACCEPTED=1
Concurrency poll 14: RUNNING=1 ACCEPTED=0
...
Concurrency poll 17: RUNNING=1 ACCEPTED=0
RC_BAO=0 RC_HIEU=0 MAX_CONCURRENT_RUNNING=1 SAW_SECOND_JOB_QUEUED_ACCEPTED=1
CONCURRENCY_POLICY_VERIFIED=PASS
```

- **Kết quả:** **Đã xác minh.** YARN Capacity Scheduler (`DominantResourceCalculator` + `maximum-am-resource-percent=0.34` + `2 vcores`) đã giới hạn nghiêm ngặt tối đa **1** ứng dụng Spark hoạt động cùng lúc, xếp hàng ứng dụng thứ hai ở trạng thái `ACCEPTED` cho tới khi ứng dụng đầu tiên kết thúc, rồi chạy hoàn tất cả hai (`SMOKE_TEST_COUNT=3`, `SMOKE_TEST_STATUS=PASS`).
- **Phiên SSM đồng thời của người dùng thật:** **Bị chặn** cho tới khi ít nhất hai thành viên hoàn tất đăng ký IAM MFA và mở đồng thời phiên `aws ssm start-session` trực tiếp.

## 4. Kiểm thử khởi động lại có kiểm soát & Tự phục hồi (Đã xác minh)

- **`boot_id` trước reboot:** `2c1302a5-9b16-4884-b801-c3f05715f15d` (đã ghi tệp đánh dấu sentinel tại `/cna/staging/reboot_sentinel.txt`)
- **Thao tác:** `aws ec2 reboot-instances --instance-ids <EC2_INSTANCE_ID>`
- **`boot_id` sau reboot:** `64f2fa3c-ee73-4481-9f00-9032d1f3d0d6`
- **Kiểm chứng sau reboot (hoàn toàn tự động, không khởi động tay bất kỳ dịch vụ nào):**
  - EC2 SystemStatus `ok`, InstanceStatus `ok`, SSM `Online` trong vòng ~60 giây.
  - Toàn bộ 9 dịch vụ `systemd` ở trạng thái `active`; `/opt/cna/scripts/cna-healthcheck` trả về mã thoát `0` (`OVERALL STATUS: HEALTHY`).
  - Tệp sentinel HDFS `/cna/staging/reboot_sentinel.txt` cùng toàn bộ đầu ra staging trước đó còn nguyên vẹn.
  - YARN báo cáo `1 RUNNING` NodeManager.
  - Kiểm thử smoke Spark-on-YARN sau reboot dưới tài khoản `duy` thành công (`SMOKE_TEST_COUNT=3`, `PASS`).
  - Airflow `/api/v2/monitor/health` khỏe mạnh và cả 5 tài khoản cá nhân đăng nhập thành công (`PASS`).
  - Cả 5 tài khoản Linux còn nguyên vẹn.

## 5. Các bước xác nhận bắt buộc từ người dùng / Chủ dự án

Để chuyển mục 3, mục 4 và kiểm thử phiên SSM đồng thời của người dùng thật từ trạng thái **Bị chặn** sang **Đã xác minh**:
1. Từng người trong 5 thành viên (`duy`, `bao`, `hieu`, `tuan`, `phong`) đăng ký thiết bị MFA ảo trong IAM.
2. Mỗi thành viên xác thực AWS CLI có MFA, chạy `aws ec2 describe-instance-status`, chạy `aws ssm start-session --target <EC2_INSTANCE_ID>` và xác nhận `whoami` khớp đúng tên tài khoản Linux của mình.
3. Ít nhất hai thành viên mở đồng thời các phiên SSM tại cùng một thời điểm.
4. Mỗi thành viên mở đường hầm SSM port-forwarding tới cổng `8080` và đăng nhập vào Airflow UI bằng mật khẩu được cấp riêng.
5. Mỗi thành viên clone repository `Dyu20705/citation-network-analytics` vào `/opt/cna/workspaces/<username>/` bằng thông tin xác thực GitHub cá nhân.
