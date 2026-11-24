# Contributing Guide

Cảm ơn bạn đã tham gia dự án **Citation Network Analysis trên Hadoop**. Tài liệu này quy định cách các thành viên làm việc trên repository, phối hợp qua GitHub và bàn giao kết quả có thể kiểm tra, tái lập.

Mục tiêu của quy trình là giữ cho mã nguồn, dữ liệu dẫn xuất, kết quả phân tích và báo cáo nhất quán; đồng thời hạn chế xung đột khi nhiều thành viên làm việc song song.

> **Nguyên tắc:** Mọi thay đổi phải gắn với một Issue, có phạm vi rõ ràng, có bằng chứng kiểm thử hoặc xác minh phù hợp và có thể được thành viên khác hiểu, chạy lại, review.

---

## 1. Phạm vi và nguyên tắc làm việc

Các nguyên tắc dưới đây áp dụng cho tất cả thành viên, bao gồm cả người phụ trách Data Engineering, Hadoop/MapReduce, kiểm thử, tích hợp và báo cáo.

1. **GitHub là nguồn sự thật của công việc.** Task, quyết định, blocker và kết quả bàn giao phải được ghi trong Issue hoặc Pull Request (PR), không chỉ nằm trong tin nhắn cá nhân.
2. **Một Issue – một phạm vi có thể nghiệm thu.** Không gộp nhiều thay đổi không liên quan vào cùng một PR.
3. **Không commit dữ liệu thô hoặc secret.** Dataset, credential, private key và file sinh ra trong quá trình chạy phải nằm ngoài Git, trừ các manifest/tài liệu nhỏ được cho phép.
4. **Không âm thầm bỏ qua dữ liệu lỗi.** Record lỗi phải được đếm, phân loại và xử lý theo quy tắc đã thống nhất.
5. **Không tự suy diễn semantics của dữ liệu.** Các quyết định ảnh hưởng đến chiều citation, định nghĩa chỉ số, loại bỏ record hoặc cách chuẩn hóa phải có tài liệu/bằng chứng và được ghi nhận.
6. **Ưu tiên thay đổi nhỏ, có thể review.** Tránh refactor diện rộng hoặc thêm dependency không cần thiết trong cùng PR với tính năng.
7. **Không tuyên bố đã kiểm thử nếu chưa chạy.** Ghi chính xác command, môi trường và kết quả; nêu rõ phần nào chưa thể xác minh.

## 2. Vai trò và trách nhiệm

Vai trò có thể kiêm nhiệm tùy phân công của nhóm. Mỗi Issue cần có **một Assignee chịu trách nhiệm cuối cùng**.

| Vai trò | Trách nhiệm chính | Bằng chứng bàn giao điển hình |
|---|---|---|
| Project Lead / Integrator | Quản lý scope, ưu tiên, quyết định kỹ thuật, review tích hợp và theo dõi tiến độ | Issue được phân công, quyết định được ghi lại, PR được review |
| Data Engineer | Tải và kiểm kê raw dataset, khảo sát schema, parser, data quality, canonical data và data documentation | Dataset manifest, profiling report, parser/tests, quality report, data contract |
| Hadoop / MapReduce Engineer | Thiết lập và kiểm thử Hadoop, triển khai job, HDFS/YARN workflow và xử lý lỗi job | Source code, job configuration, execution logs, output samples, runbook |
| Analysis / Evaluation | Xác định chỉ số, kiểm tra tính đúng đắn, phân tích kết quả và baseline | Metric definition, test fixtures, evaluation tables, interpretation |
| Documentation / Demo / QA | Tích hợp hướng dẫn, kiểm thử end-to-end, chuẩn bị báo cáo và kịch bản demo | Test evidence, report, demo script, known limitations |

Người thực hiện không tự phê duyệt PR của chính mình. Project Lead hoặc reviewer được phân công chịu trách nhiệm xác nhận các thay đổi có ảnh hưởng đến data contract, citation semantics, kiến trúc hoặc kết quả đánh giá.

## 3. GitHub Issue workflow

### 3.1 Trước khi bắt đầu

- Tìm Issue hiện có trước khi tạo Issue mới để tránh trùng lặp.
- Đọc mục tiêu, phạm vi, dependencies và Acceptance Criteria.
- Xác nhận Issue đã được giao cho bạn hoặc được Project Lead đồng ý.
- Nếu yêu cầu chưa rõ, hỏi và ghi câu trả lời/decision vào Issue trước khi triển khai.
- Chuyển Issue sang trạng thái `In Progress` theo quy ước Project Board của repository (nếu có).

### 3.2 Trong khi thực hiện

- Cập nhật tiến độ khi có thay đổi đáng kể, blocker hoặc phát hiện làm thay đổi kế hoạch.
- Ghi lại quyết định có ảnh hưởng đến đầu ra; không chỉ trao đổi miệng.
- Nếu phát hiện scope cần mở rộng, tạo Issue liên quan hoặc đề xuất thay đổi phạm vi trước khi thực hiện.
- Nếu không thể hoàn thành Acceptance Criteria, báo rõ phần đã làm, phần còn thiếu và lý do.

### 3.3 Khi hoàn thành

- Tạo PR, liên kết Issue bằng `Closes #<issue-number>` hoặc `Fixes #<issue-number>` khi PR thực sự hoàn tất Issue.
- Đính kèm bằng chứng: test output, log, ảnh chụp, thống kê, sample output hoặc đường dẫn tài liệu phù hợp.
- Chỉ đóng Issue sau khi thay đổi đã được review/merge và các đầu ra bắt buộc đã được bàn giao.

### 3.4 Mẫu nội dung Issue

Issue nên có tối thiểu:

```markdown
## Objective
Kết quả cụ thể cần đạt.

## Context
Bối cảnh, lý do và liên kết tới quyết định/tài liệu liên quan.

## Scope
- Việc nằm trong phạm vi.

## Out of Scope
- Việc không thực hiện trong Issue này.

## Tasks
- [ ] Công việc có thể kiểm tra được.

## Deliverables
- Tệp, mã nguồn, báo cáo hoặc bằng chứng cần bàn giao.

## Acceptance Criteria
- [ ] Điều kiện nghiệm thu có thể xác minh.

## Dependencies / Risks
Issue phụ thuộc, giả định và rủi ro.
```

## 4. Branching strategy

Sử dụng một branch cho một Issue hoặc một thay đổi độc lập. Không phát triển trực tiếp trên `main`.

### 4.1 Tên branch

Định dạng:

```text
<type>/issue-<number>-<short-description>
```

Các loại branch được khuyến nghị:

| Prefix | Dùng cho | Ví dụ |
|---|---|---|
| `feat/` | Tính năng mới | `feat/issue-123-jsonl-parser` |
| `fix/` | Sửa lỗi | `fix/issue-124-null-year` |
| `data/` | Kiểm kê, profiling, data quality | `data/issue-125-dataset-audit` |
| `docs/` | Tài liệu, báo cáo | `docs/issue-126-data-report` |
| `test/` | Bổ sung hoặc sửa kiểm thử | `test/issue-127-parser-fixtures` |
| `chore/` | Build, config, tooling | `chore/issue-128-python-tooling` |

Tên branch viết thường, dùng dấu gạch ngang, ngắn gọn và có số Issue.

### 4.2 Đồng bộ branch

Bắt đầu từ `main` mới nhất:

```bash
git switch main
git pull --ff-only origin main
git switch -c feat/issue-123-short-description
```

Trước khi tạo PR, đồng bộ thay đổi mới từ `main` theo hướng dẫn của Project Lead. Không force-push branch đang được người khác cùng sử dụng. Chỉ force-push branch cá nhân khi thực sự cần thiết và đã thông báo cho reviewer.

## 5. Commit convention

Sử dụng Conventional Commits để lịch sử thay đổi dễ đọc và truy vết.

Định dạng:

```text
<type>(<scope>): <imperative summary>
```

Ví dụ:

```text
feat(parser): add streaming JSONL reader
fix(data): classify invalid publication years
feat(mapreduce): calculate paper citation counts
test(parser): cover malformed JSON records
docs(data): document V10 schema findings
chore(config): add local Hadoop test profile
```

Các `type` thường dùng:

- `feat`: thêm khả năng mới.
- `fix`: sửa lỗi.
- `test`: thêm hoặc điều chỉnh kiểm thử.
- `docs`: thay đổi tài liệu.
- `refactor`: thay đổi cấu trúc nhưng không đổi hành vi dự kiến.
- `perf`: cải thiện hiệu năng có bằng chứng.
- `build`: thay đổi build/dependency.
- `ci`: thay đổi CI.
- `chore`: công việc bảo trì khác.

Quy tắc:

- Viết summary bằng tiếng Anh, bắt đầu bằng động từ, không kết thúc bằng dấu chấm.
- Một commit nên thể hiện một thay đổi logic hoàn chỉnh.
- Không dùng message mơ hồ như `update`, `fix bug`, `final` hoặc `change code`.
- Không commit file tạm, log, credentials, dataset hoặc output chưa được phép track.
- Có thể thêm Issue number trong footer hoặc PR description để truy vết.

## 6. Pull Request và code review

### 6.1 Quy tắc PR

- PR phải xuất phát từ branch công việc và hướng vào `main`.
- Một PR nên giải quyết một Issue; nếu cần tách, liên kết các Issue liên quan.
- PR phải có mô tả mục đích, cách triển khai, cách kiểm thử và rủi ro/giới hạn.
- PR không được chứa thay đổi không liên quan chỉ để tiện tay.
- Không tự merge PR của mình nếu chưa có review theo quy định của nhóm.
- Ưu tiên PR nhỏ. Nếu PR lớn do đặc thù dữ liệu hoặc tài liệu, chia thành các phần review được và giải thích trong mô tả.

### 6.2 PR template

```markdown
## Summary
Mô tả ngắn thay đổi và lý do.

## Related Issue
Closes #<issue-number>

## Changes
- Thay đổi chính 1
- Thay đổi chính 2

## Validation
- [ ] Unit tests
- [ ] Integration / Hadoop test (nếu áp dụng)
- [ ] Data validation / profiling (nếu áp dụng)
- [ ] Documentation updated

Commands executed:
```text
<command>
```

Results:
```text
<summary of actual output>
```

## Data / Schema Impact
Mô tả thay đổi schema, data contract, record counts hoặc ghi `None`.

## Risks and Limitations
Nêu rủi ro, giả định và phần chưa kiểm chứng.

## Checklist
- [ ] PR có phạm vi tập trung và liên kết Issue.
- [ ] Không chứa raw dataset, secret hoặc file sinh không cần thiết.
- [ ] Đã tự review diff và xóa debug code.
- [ ] Đã thêm/cập nhật tests phù hợp.
- [ ] Đã cập nhật tài liệu cần thiết.
- [ ] Đã ghi trung thực các command và kết quả xác minh.
```

### 6.3 Reviewer cần kiểm tra

Reviewer không chỉ kiểm tra code chạy được. Tùy loại PR, cần xem xét:

- Có đáp ứng đúng Acceptance Criteria và không mở rộng scope ngoài ý muốn không?
- Có xử lý lỗi, boundary cases và dữ liệu bất thường không?
- Có nguy cơ mất dữ liệu, đảo chiều citation, sai mẫu số hoặc đếm trùng không?
- Có kiểm thử đủ để phát hiện regression không?
- Có ghi rõ chi phí tài nguyên, giới hạn và khả năng tái lập không?
- Tài liệu, command và ví dụ có khớp với implementation không?

## 7. Quy định quản lý dataset và file lớn

Dataset AMiner DBLP-Citation Network V10 mà nhóm sử dụng có dung lượng dự kiến khoảng **4 GB**. Dữ liệu thô và dữ liệu sinh ra trong quá trình xử lý không được commit trực tiếp lên GitHub.

### 7.1 Những gì không được commit

- Archive/raw dataset (ví dụ `.zip`, `.gz`, `.json`, `.jsonl` chứa corpus đầy đủ).
- Dữ liệu đã giải nén, intermediate datasets, partition files và output Hadoop quy mô lớn.
- Log chạy dài, cache, temporary files, local database và checkpoint.
- AWS access key, secret key, private key, SSH key, token, password hoặc file cấu hình chứa secret.

Nếu cần chia sẻ dữ liệu cho nhóm, dùng vị trí lưu trữ đã được Project Lead phê duyệt. Không tự ý mở public bucket hoặc chia sẻ link có quyền truy cập rộng.

### 7.2 Những gì có thể commit

Chỉ commit các artefact nhỏ, cần thiết và không vi phạm điều khoản dữ liệu, ví dụ:

- Dataset manifest: tên tệp, nguồn tải, phiên bản, kích thước, SHA-256, ngày tải và ghi chú giấy phép/điều khoản sử dụng.
- Schema/data dictionary và data contract.
- Profiling summary, quality report và thống kê tổng hợp.
- Small synthetic fixtures hoặc sample được phép dùng để kiểm thử.
- Scripts tải/kiểm tra dữ liệu, nhưng không nhúng credential hoặc URL có token.

Không commit một sample trích từ dataset nếu chưa kiểm tra điều khoản sử dụng và chưa được nhóm chấp thuận.

### 7.3 Cấu trúc dữ liệu khuyến nghị

Tên thư mục thực tế có thể điều chỉnh theo kiến trúc repository, nhưng nên phân biệt rõ dữ liệu bất biến, dữ liệu trung gian và dữ liệu đầu ra:

```text
data/
├── raw/             # Raw dataset; local only, ignored by Git
├── staging/         # Intermediate files; local/HDFS, ignored by Git
├── processed/       # Canonical output; generated, ignored by Git
├── samples/         # Small approved synthetic/test fixtures only
└── manifests/       # Small, reviewable metadata and checksums
```

### 7.4 Data integrity và provenance

Khi nhận hoặc tải dataset, cần lưu tối thiểu:

- Tên dataset, phiên bản, URL/nguồn và ngày tải.
- Tên archive, kích thước byte và SHA-256.
- Trạng thái giải nén và kiểm tra archive.
- Tên file sau giải nén, kích thước byte, encoding nếu xác định được.
- Số dòng/record đọc được, số record lỗi và phương pháp đếm.
- Phiên bản parser/script và command dùng để tạo thống kê.

Raw dataset được xem là bất biến. Mọi cleaning phải tạo output mới, không ghi đè raw data.

## 8. Data engineering standards

Các yêu cầu này áp dụng cho download, inventory, profiling, parser, cleaning và export.

### 8.1 Download và archive inspection

- Dùng nguồn tải được xác định và ghi lại provenance.
- Kiểm tra kích thước, checksum và archive integrity trước khi giải nén.
- Ghi rõ dung lượng archive và dung lượng sau giải nén; không dùng hai số này thay thế nhau.
- Không coi kích thước khoảng 4 GB là bằng chứng dataset đầy đủ.
- Nếu checksum chính thức không được cung cấp, tự tính SHA-256 và ghi rõ đây là checksum do nhóm tạo.

### 8.2 JSONL/JSON parsing

- Ưu tiên streaming hoặc xử lý theo record; không đọc toàn bộ corpus vào RAM.
- Phân biệt malformed JSON, missing field, `null`, empty string/list và sai kiểu dữ liệu.
- Parser không được âm thầm bỏ record lỗi.
- Có chế độ thống kê và cơ chế ghi lỗi/quarantine để kiểm tra lại.
- Giữ raw value hoặc thông tin đủ để truy vết khi chuẩn hóa làm thay đổi dữ liệu.
- Không tự sửa schema nguồn mà không ghi lại mapping và lý do.

### 8.3 Schema và semantics

- Lưu schema quan sát được từ dữ liệu thực tế, không chỉ sao chép schema mô tả trên website.
- Ghi nhận trường thiếu, trường lạ, kiểu dữ liệu không đồng nhất và các giá trị ngoại lệ.
- Xác minh ý nghĩa của `references`, `n_citation` và chiều cạnh trước khi sinh citation edges.
- Không giả định `n_citation` bằng số phần tử trong `references` nếu chưa chứng minh được quan hệ đó.
- Phân biệt reference tới paper có trong corpus và reference tới paper ngoài corpus.
- Mọi thay đổi data contract cần được review và ghi version.

### 8.4 Cleaning và quarantine

- Định nghĩa quy tắc cleaning trước khi áp dụng trên toàn bộ corpus.
- Ghi số record trước/sau mỗi bước và số record bị loại/cách ly.
- Phân biệt lỗi có thể sửa an toàn với lỗi không thể khôi phục.
- Không xóa duplicate, self-loop hoặc invalid reference nếu chưa có quy tắc được chấp thuận.
- Đảm bảo các phép biến đổi có thể tái lập và không phụ thuộc thứ tự xử lý không được kiểm soát.

### 8.5 Canonical output

Canonical output phải có schema ổn định, encoding xác định và mô tả rõ:

- Khóa định danh paper và quy tắc uniqueness.
- Các trường paper được giữ lại và kiểu dữ liệu.
- Cách biểu diễn citation edge và chiều của cạnh.
- Chính sách với self-loop, duplicate edge và external reference.
- Quy ước partition/file naming nếu đưa lên HDFS.
- Manifest ghi số lượng record, checksum và phiên bản pipeline.

Chỉ sử dụng quy ước `citing_paper_id -> cited_paper_id` sau khi semantics nguồn đã được xác minh và Data Contract được phê duyệt. Trước thời điểm đó, bảo toàn trường nguồn và tránh đặt tên output gây hiểu nhầm chiều cạnh.

## 9. Code quality và testing

### 9.1 Nguyên tắc chung

- Viết code dễ đọc, hàm/module có trách nhiệm rõ ràng.
- Tránh hard-code đường dẫn máy cá nhân, hostname, IP, credential và thông số môi trường.
- Cấu hình có thể thay đổi nên được truyền qua config/CLI/environment variable phù hợp.
- Kiểm tra input và xử lý exception có chủ đích; không dùng `except` rộng để che lỗi.
- Không thêm dependency nếu thư viện chuẩn hoặc dependency hiện có đã đáp ứng yêu cầu.
- Ghi version/runtime cần thiết để tái lập; không tự nâng phiên bản lớn khi chưa đánh giá tương thích.

### 9.2 Testing tối thiểu

Tùy thay đổi, cần bổ sung một hoặc nhiều loại kiểm thử:

| Loại test | Ví dụ |
|---|---|
| Unit test | Parser đọc record hợp lệ, xử lý field thiếu, null và sai kiểu |
| Negative test | JSON hỏng, record rỗng, ID không hợp lệ, file bị truncate |
| Data validation | Đếm record, kiểm tra uniqueness, reference membership và invariant |
| Integration test | Parser output được Hadoop job đọc đúng; job ghi output đúng schema |
| Regression test | Bộ sample cố định cho phép so sánh kết quả giữa các phiên bản |
| Reproducibility test | Chạy lại command trên cùng input/config cho kết quả nhất quán |

Không cần chạy toàn bộ corpus cho mọi thay đổi nhỏ. Có thể dùng synthetic fixtures hoặc approved samples cho unit tests, nhưng trước khi bàn giao phải có lần xác minh trên toàn bộ dataset phù hợp với phạm vi Issue.

### 9.3 Hiệu năng và tài nguyên

- Với corpus 4 GB, tránh thuật toán cần giữ toàn bộ raw records trong memory nếu không cần thiết.
- Ghi lại thời gian chạy, peak memory nếu đo được, số record/second và cấu hình máy cho benchmark quan trọng.
- Không tuyên bố Hadoop nhanh hơn giải pháp đơn máy nếu chưa có benchmark công bằng trên cùng input, phép biến đổi và điều kiện tài nguyên.
- Không chạy job tốn kém trên cloud chỉ để kiểm tra logic nhỏ; ưu tiên local/small fixture trước.

## 10. Hadoop, AWS và bảo mật

- Không commit AWS credentials, private SSH key, `.pem`, token hoặc secret vào repository.
- Không đưa secret vào command history, log, screenshot, Issue hoặc PR.
- Dùng IAM role hoặc cơ chế cấp quyền ít đặc quyền nhất khi môi trường hỗ trợ; không chia sẻ một credential cá nhân cho cả nhóm.
- Không mở cổng Hadoop/HDFS/YARN quản trị ra Internet công cộng. Chỉ mở các cổng cần thiết trong phạm vi mạng được kiểm soát.
- Không tự ý thay đổi Security Group, xóa VM, xóa bucket hoặc xóa dữ liệu dùng chung khi chưa được người quản lý môi trường chấp thuận.
- Dừng VM và dịch vụ cloud không cần thiết sau khi hoàn tất phiên làm việc; ghi lại thay đổi có thể phát sinh chi phí.
- Cấu hình phụ thuộc môi trường nên có file mẫu không chứa secret, ví dụ `.env.example` hoặc config template.
- Khi phát hiện secret đã bị commit, báo ngay Project Lead, thu hồi/rotate secret trước; xóa khỏi Git history không thay thế việc thu hồi credential.

## 11. Documentation và báo cáo

Mọi thay đổi ảnh hưởng đến cách cài đặt, chạy, schema, output hoặc diễn giải kết quả cần cập nhật tài liệu tương ứng.

Tài liệu kỹ thuật nên nêu:

- Mục đích và phạm vi.
- Preconditions và dependency/version.
- Cấu hình cần thiết (không chứa secret).
- Command chạy chính xác và thư mục làm việc.
- Output mong đợi và cách kiểm tra.
- Lỗi thường gặp và cách khắc phục.
- Giới hạn, giả định và phần chưa được kiểm chứng.

Báo cáo phân tích phải phân biệt **số liệu thực nghiệm**, **số liệu AMiner công bố**, **ước lượng** và **giả định**. Mỗi bảng/biểu đồ phải ghi đơn vị, population, khoảng thời gian, công thức hoặc cách đếm khi cần thiết. Không trình bày output một lần chạy như kết luận tổng quát nếu chưa kiểm tra chất lượng và tính đại diện.

## 12. Definition of Done

Một Issue chỉ được xem là hoàn thành khi tất cả điều kiện liên quan đều đạt:

- [ ] Hoàn thành Acceptance Criteria của Issue.
- [ ] Code/tài liệu đã được commit trên branch phù hợp.
- [ ] Có tests hoặc bằng chứng xác minh tương ứng.
- [ ] Đã kiểm tra diff, không còn debug code hoặc file thừa.
- [ ] Không chứa raw dataset, secret hoặc generated artifacts không được phép.
- [ ] Schema/data contract/documentation được cập nhật nếu có ảnh hưởng.
- [ ] Kết quả, giới hạn và command tái lập được ghi trong Issue/PR.
- [ ] PR được review và merge vào `main`.
- [ ] Issue được đóng và đầu ra được bàn giao cho người phụ trách tiếp theo.

## 13. Cách báo blocker và phối hợp

Khi gặp blocker, thành viên cần đăng cập nhật trong Issue theo cấu trúc:

```markdown
### Blocker
- **Observed:** Hiện tượng thực tế, kèm log/error rút gọn.
- **Expected:** Kết quả mong đợi.
- **Environment:** OS/runtime/Hadoop version hoặc cấu hình liên quan.
- **Attempts:** Những cách đã thử và kết quả.
- **Impact:** Công việc/Issue bị ảnh hưởng.
- **Need:** Quyết định hoặc hỗ trợ cụ thể cần từ nhóm.
```

Khi bàn giao giữa hai thành viên, ghi rõ:

- Artefact và vị trí lưu.
- Version/commit/config đã dùng.
- Input và output contract.
- Command để xác minh.
- Known issues và phần chưa hoàn thành.

Không chuyển giao chỉ bằng một câu “đã xong” hoặc một file output không có manifest.

## 14. Tài liệu tham khảo và thay đổi quy ước

- GitHub Docs – About pull requests: <https://docs.github.com/en/pull-requests/collaborating-with-pull-requests/proposing-changes-to-your-work-with-pull-requests/about-pull-requests>
- Conventional Commits: <https://www.conventionalcommits.org/en/v1.0.0/>
- GitHub Docs – Ignoring files: <https://docs.github.com/en/get-started/git-basics/ignoring-files>

Nếu quy ước trong tài liệu này cần thay đổi, hãy tạo Issue/PR cập nhật `CONTRIBUTING.md` và nêu lý do. Không tự tạo quy trình riêng trái với hướng dẫn chung mà không thông báo cho Project Lead.

---

**Questions:** Trao đổi trong Issue liên quan hoặc liên hệ Project Lead qua kênh làm việc chính thức của nhóm.
