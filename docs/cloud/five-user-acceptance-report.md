# CNA Five-User Acceptance & Concurrency Test Report

Executed on EC2 `i-0af4810ea7adb57f8` (`ap-southeast-1`, AWS Account `530574826185`) on **2026-12-03 UTC**.

> **Honest Status Legend:**
> - **Verified:** Directly executed and confirmed by live command output.
> - **Blocked:** Prerequisite outside administrator automation (specifically: human IAM users must enroll their own MFA device and perform interactive login).
> - **Recommended:** Follow-up action for project owner or team members.

## 1. Per-Member Acceptance Matrix

| Check | `duy` | `bao` | `hieu` | `tuan` | `phong` | Evidence / Notes |
|---|---|---|---|---|---|---|
| 1. IAM user & common policy (`CNA-Project-Team`) | **Verified** | **Verified** | **Verified** | **Verified** | **Verified** | `iam_audit.py` & `iam simulate-principal-policy`: `allowed` with `MFA=true`, `explicitDeny` with `MFA=false` |
| 2. IAM `SSMSessionRunAs` tag configured | **Verified** (`duy`) | **Verified** (`bao`) | **Verified** (`hieu`) | **Verified** (`tuan`) | **Verified** (`phong`) | `aws iam list-user-tags` confirmed exact 1:1 mapping; `SSM-SessionManagerRunShell` created with `runAsEnabled=true`, `runAsDefaultUser=""` |
| 3. MFA enrollment by human user | **Blocked** (`0` devices) | **Blocked** (`0` devices) | **Blocked** (`0` devices) | **Blocked** (`0` devices) | **Blocked** (`0` devices) | `aws iam list-mfa-devices` returned `[]` for all 5 users; each developer must enroll their own virtual MFA device |
| 4. Interactive AWS CLI login & live SSM Run As session as human IAM identity | **Blocked** (awaiting MFA) | **Blocked** (awaiting MFA) | **Blocked** (awaiting MFA) | **Blocked** (awaiting MFA) | **Blocked** (awaiting MFA) | Blocked by `CNA-Enforce-MFA-For-Users` until step 3 is completed; IAM policy simulation with `MFA=true` passed 5/5 |
| 5. Linux UID, bash shell, `cna-dev`, no `sudo`/`docker` | **Verified** (`uid=1001`) | **Verified** (`uid=1003`) | **Verified** (`uid=1004`) | **Verified** (`uid=1005`) | **Verified** (`uid=1006`) | `duy` removed from `sudo`; all 5 verified not in `sudo` or `docker` |
| 6. Individual home & `/opt/cna/workspaces/<user>` | **Verified** | **Verified** | **Verified** | **Verified** | **Verified** | Owned `<user>:<user>`, mode `0750`, writable by owner |
| 7. Shared `/opt/cna/shared` (`setgid` + `umask 0002`) & protected dir denial | **Verified** | **Verified** | **Verified** | **Verified** | **Verified** | Probe file created with `cna-dev 664`; writes to `/opt/cna/releases/dags` and `/opt/cna/environments/project-py311` denied |
| 8. HDFS `/cna/*` & `/user/<user>` write + non-superuser enforcement | **Verified** | **Verified** | **Verified** | **Verified** | **Verified** | Write/read/delete succeeded under `/cna/staging` and `/user/<user>`; `hdfs dfs -mkdir /unauth_root_dir_*` denied |
| 9. Spark-on-YARN smoke test (`spark-smoke-test.py`) | **Verified** (`PASS`) | **Verified** (`PASS`) | **Verified** (`PASS`) | **Verified** (`PASS`) | **Verified** (`PASS`) | All 5 ran Spark 3.5.10 on YARN (`SMOKE_TEST_COUNT=3`, Parquet written & verified in HDFS) |
| 10. Airflow 3.4.0 individual authentication (`SimpleAuthManager`) | **Verified** (`admin`, HTTP 201/200) | **Verified** (`user`, HTTP 201/200) | **Verified** (`user`, HTTP 201/200) | **Verified** (`user`, HTTP 201/200) | **Verified** (`user`, HTTP 201/200) | Token login to `http://127.0.0.1:8080/auth/token` + `GET /api/v2/dags` verified pre- and post-reboot |

## 2. Private UI Access via SSM Port Forwarding (Verified)

Verified live from workstation using `aws ssm start-session --document-name AWS-StartPortForwardingSession`:

- Airflow UI / Health (`8080 -> 18081`): **Verified** (`HTTP 200`, `metadatabase`/`scheduler`/`dag_processor` healthy)
- HDFS NameNode UI (`9870 -> 19870`): **Verified** (`HTTP 302` -> `/index.html`)
- YARN ResourceManager UI (`8088 -> 18088`): **Verified** (`HTTP 302` -> `/cluster`)
- Spark History Server UI (`18080 -> 28080`): **Verified** (`HTTP 200`)

## 3. Concurrent Spark Workload Test (Verified)

Two different team users (`bao` and `hieu`) submitted Spark-on-YARN jobs 3 seconds apart (`bao` held 25s, `hieu` held 5s), while polling `yarn application -list -appStates ACCEPTED,RUNNING` every 3 seconds:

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

- **Result:** **Verified.** YARN Capacity Scheduler (`DominantResourceCalculator` + `maximum-am-resource-percent=0.34` + `2 vcores`) strictly limited concurrent active Spark applications to **1**, queued the second application in `ACCEPTED` state until the first exited, and then ran both to completion (`SMOKE_TEST_COUNT=3`, `SMOKE_TEST_STATUS=PASS`).
- **Concurrent human SSM sessions:** **Blocked** until at least two developers complete IAM MFA enrollment and start live `aws ssm start-session` shells simultaneously.

## 4. Controlled Reboot & Automatic Recovery Test (Verified)

- **Pre-reboot `boot_id`:** `2c1302a5-9b16-4884-b801-c3f05715f15d` (sentinel written to `/cna/staging/reboot_sentinel.txt`)
- **Action:** `aws ec2 reboot-instances --instance-ids i-0af4810ea7adb57f8`
- **Post-reboot `boot_id`:** `64f2fa3c-ee73-4481-9f00-9032d1f3d0d6`
- **Post-reboot verification (all automated, zero manual service starts):**
  - EC2 SystemStatus `ok`, InstanceStatus `ok`, SSM `Online` within ~60s.
  - All 9 systemd services active; `/opt/cna/scripts/cna-healthcheck` exited `0` (`OVERALL STATUS: HEALTHY`).
  - HDFS sentinel `/cna/staging/reboot_sentinel.txt` and all prior staging outputs intact.
  - YARN reported `1 RUNNING` NodeManager.
  - Post-reboot Spark-on-YARN smoke test as `duy` succeeded (`SMOKE_TEST_COUNT=3`, `PASS`).
  - Airflow `/api/v2/monitor/health` healthy and all 5 individual user logins succeeded (`PASS`).
  - All 5 Linux accounts intact.

## 5. Required Human / Owner Sign-Off Steps

To move items 3, 4, and concurrent human SSM sessions from **Blocked** to **Verified**:
1. Each of the 5 developers (`duy`, `bao`, `hieu`, `tuan`, `phong`) enrolls a virtual MFA device in IAM.
2. Each developer authenticates via AWS CLI with MFA, runs `aws ec2 describe-instance-status`, runs `aws ssm start-session --target i-0af4810ea7adb57f8`, and confirms `whoami` matches their Linux username.
3. At least two developers run concurrent SSM sessions simultaneously.
4. Each developer opens an SSM port-forwarding tunnel to port `8080` and signs in to the Airflow UI with their individually distributed password.
5. Each developer clones `Dyu20705/citation-network-analytics` into `/opt/cna/workspaces/<username>/` using their personal GitHub credentials.
