# CNA Shared EC2 Service Inventory

Captured and verified on `i-0af4810ea7adb57f8` (`ip-172-31-37-189.ap-southeast-1.compute.internal`) after initialization and reboot recovery on **2026-12-03 UTC**.

## 1. Installed Software & Runtime Versions

| Component | Verified Version | Installation Path | Runtime User | Notes |
|---|---|---|---|---|
| OS | Ubuntu `24.04.5 LTS` | `/` | — | Kernel `7.0.0-1018-aws` (`x86_64`) |
| Java | OpenJDK `17.0.21.1` | `/usr/lib/jvm/java-17-openjdk-amd64` | System | Reused existing JDK 17; required by Hadoop 3.5.0 & CI |
| System Python | `3.12.3` | `/usr/bin/python3.12` | System | OS default |
| Project Python | `3.11.18` | `/opt/cna/environments/project-py311` | `root:cna-dev` (`go-w`) | `pytest==9.2.0`, `PyYAML==6.0.4`, `pyspark==3.5.10` |
| Airflow Python | `3.11.18` | `/opt/cna/environments/airflow-3.4` | `root:cna-dev` (`go-w`) | Independent venv for Airflow 3.4.0 |
| Apache Hadoop | `3.5.0` | `/home/hadoop/hadoop-3.5.0` (symlink `/opt/cna/releases/hadoop`) | `hadoop` | Reused existing install; pseudo-distributed single-node |
| Apache Spark | `3.5.10` (Scala `2.12.18`) | `/opt/cna/releases/spark-3.5.10-bin-hadoop3` (symlink `/opt/cna/releases/spark`) | `hadoop` (History) / per-user (`spark-submit`) | Exact match to `pyspark==3.5.10`; bundled Hadoop client `3.3.4` verified compatible with Hadoop `3.5.0` |
| Apache Airflow | `3.4.0` | `/opt/cna/environments/airflow-3.4` (`AIRFLOW_HOME=/opt/cna/airflow`) | `airflow` | Installed via official `constraints-3.4.0/constraints-3.11.txt`; legacy SQLite state backed up to `/opt/cna/config/airflow-sqlite-backup-20261203` |
| PostgreSQL | `16.15` | `/var/lib/postgresql/16/main` | `postgres` | Native Ubuntu package; Airflow 3.4.0 metadata DB (`airflow`) |
| Git | `2.43.0` | `/usr/bin/git` | System | Individual developer auth only |
| SSM Agent | `3.3.4793.0` | `/snap/amazon-ssm-agent` | `root` | Managed node `Online` |
| Docker | Not installed | — | — | Intentionally absent (Docker prohibited for Airflow) |

## 2. Systemd Services & Recovery Configuration

All nine required services are `active` and `enabled` at boot (`Restart=on-failure`, `RestartSec=10` on all `cna-*` units).

| Service Unit | User / Group | Listening Bind | Purpose | Boot Enabled | Post-Reboot Status |
|---|---|---|---|---|---|
| `postgresql.service` | `postgres` | `127.0.0.1:5432` | Airflow metadata database | `enabled` | `active` (Verified) |
| `cna-hdfs-namenode.service` | `hadoop:hadoop` | `127.0.0.1:9000`, `127.0.0.1:9870` | HDFS NameNode RPC & Web UI | `enabled` | `active` (Verified) |
| `cna-hdfs-datanode.service` | `hadoop:hadoop` | `127.0.0.1:9864`, `9866` | HDFS DataNode storage | `enabled` | `active` (Verified) |
| `cna-yarn-resourcemanager.service` | `hadoop:hadoop` | `127.0.0.1:8088`, `8032` | YARN ResourceManager & Web UI | `enabled` | `active` (Verified) |
| `cna-yarn-nodemanager.service` | `hadoop:hadoop` | `127.0.0.1:8042` | YARN NodeManager (3072 MiB / 2 vcores) | `enabled` | `active` (Verified) |
| `cna-spark-history.service` | `hadoop:cna-dev` | `127.0.0.1:18080` | Spark History Server (`hdfs:///spark-logs`) | `enabled` | `active` (Verified) |
| `cna-airflow-apiserver.service` | `airflow:airflow` | `127.0.0.1:8080` | Airflow 3.4.0 API Server & Web UI (1 worker) | `enabled` | `active` (Verified) |
| `cna-airflow-scheduler.service` | `airflow:airflow` | — (internal `8793` serve-logs) | Airflow Scheduler + `LocalExecutor` | `enabled` | `active` (Verified) |
| `cna-airflow-dag-processor.service` | `airflow:airflow` | — | Airflow DAG Processor (`/opt/cna/releases/dags`) | `enabled` | `active` (Verified) |
| `cna-airflow-log-cleanup.timer` | `airflow:airflow` | — | Daily pruning of Airflow logs > 14 days | `enabled` | `active` (Verified) |

*Note on Airflow Triggerer:* `airflow triggerer` is intentionally not enabled because no deferrable sensors/operators are deployed and skipping it preserves ~200 MiB RAM on this 7.6 GiB host. Consequently `/api/v2/monitor/health` reports `metadatabase=healthy`, `scheduler=healthy`, `dag_processor=healthy`, and `triggerer=down` (expected).

## 3. Network & Private Access Matrix

| Port | Protocol | Service | Bind Address | Public SG Ingress | Access Path |
|---:|---|---|---|---|---|
| `22` | TCP | `sshd` | `0.0.0.0:22` | `0.0.0.0/0` (pre-existing) | Recommended to restrict/remove once team completes SSM MFA onboarding |
| `5432` | TCP | PostgreSQL 16 | `127.0.0.1` | None | Localhost only |
| `8080` | TCP | Airflow 3.4.0 UI/API | `127.0.0.1` | None | SSM Port Forwarding (`Verified` HTTP 200) |
| `8088` | TCP | YARN ResourceManager UI | `127.0.0.1` | **Revoked** | SSM Port Forwarding (`Verified` HTTP 302) |
| `9870` | TCP | HDFS NameNode UI | `127.0.0.1` | **Revoked** | SSM Port Forwarding (`Verified` HTTP 302) |
| `18080` | TCP | Spark History Server UI | `127.0.0.1` | None | SSM Port Forwarding (`Verified` HTTP 200) |

## 4. HDFS Namespace & Permissions

| HDFS Path | Owner:Group | Mode | Purpose |
|---|---|---|---|
| `/cna` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Project root namespace |
| `/cna/raw` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Raw dataset staging (gated on disk capacity) |
| `/cna/processed` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Canonical v1.0.0 processed outputs |
| `/cna/staging` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Smoke tests and intermediate staging |
| `/cna/graph` & `/cna/graph/runs` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Published citation graph runs |
| `/cna/analytics` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Graph analytics outputs |
| `/cna/evolution` | `hadoop:cna-dev` | `drwxrwxr-x` (`775`) | Evolution tables and dashboard inputs |
| `/spark-logs` | `hadoop:cna-dev` | `drwxrwxr-t` (`1775`) | Persistent Spark event logs for History Server |
| `/user/<dev>` | `<dev>:cna-dev` | `drwxr-x---` (`750`) | Individual developer HDFS home directories |
| `/user/airflow` | `airflow:cna-dev` | `drwxr-x---` (`750`) | Airflow service HDFS home directory |

## 5. Key Configuration Files

- Shared shell environment: `/opt/cna/config/cna-env.sh` and `/etc/profile.d/cna-dev.sh`
- Hadoop configs: `/home/hadoop/hadoop-3.5.0/etc/hadoop/{hadoop-env.sh,core-site.xml,hdfs-site.xml,yarn-site.xml,capacity-scheduler.xml}` (initial originals preserved in `/opt/cna/config/hadoop-backup-initial/`)
- Spark configs: `/opt/cna/releases/spark/conf/{spark-env.sh,spark-defaults.conf}`
- PostgreSQL tuning: `/etc/postgresql/16/main/conf.d/99-cna.conf`
- Airflow secrets/env: `/opt/cna/config/secrets/{airflow.env,airflow_users.json}`
- Airflow smoke DAG: `/opt/cna/releases/dags/cna_platform_smoke_test.py`
- Log rotation & journald: `/etc/logrotate.d/cna-platform`, `/etc/systemd/journald.conf.d/cna-journal.conf`
