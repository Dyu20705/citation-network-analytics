# CNA Shared EC2 Resource & Storage Capacity Report

All figures below are **measured directly** on EC2 `i-0af4810ea7adb57f8` (`m7i-flex.large`, `vol-09f262b902751f627`) on **2026-12-03 UTC**, except where explicitly labeled as an estimate for future full-dataset expansion.

## 1. Host Compute & Memory Capacity (Verified)

| Resource | Preflight Baseline (Idle Boot) | Post-Init & Reboot (All 9 Services Active) | Notes |
|---|---:|---:|---|
| vCPU | `2` (1 core × 2 threads, Xeon 8488C) | `2` | `vmstat` idle ~94–96% at rest |
| Total RAM | `7,776 MiB` (`7.6 GiB`) | `7,776 MiB` (`7.6 GiB`) | — |
| Used RAM | `479 MiB` (`6.2%`) | `2,468 MiB` (`31.7%`) | Includes OS + PG + HDFS + YARN + Spark History + Airflow |
| Available RAM | `7,296 MiB` (`93.8%`) | `5,307 MiB` (`68.3%`) | Headroom available for YARN containers + OS page cache |
| Swap | `0 B` | `0 B` | Zero swap pressure observed (`vmstat` `si=0`, `so=0`); swapfile intentionally deferred to preserve root disk space |

### Per-Service Memory Footprint (Measured via `systemctl show -p MemoryCurrent`)

| systemd Service | Measured `MemoryCurrent` | Configured JVM / Service Limit |
|---|---:|---|
| `cna-hdfs-namenode.service` | `316.9 MiB` (`332.3 MB`) | `-Xms192m -Xmx384m` |
| `cna-hdfs-datanode.service` | `232.2 MiB` (`243.5 MB`) | `-Xms192m -Xmx320m` |
| `cna-yarn-resourcemanager.service` | `365.9 MiB` (`383.6 MB`) | `-Xms192m -Xmx384m` |
| `cna-yarn-nodemanager.service` | `685.0 MiB` (`718.3 MB`) | `-Xms192m -Xmx320m` (+ post-job cgroup cache) |
| `cna-spark-history.service` | `206.3 MiB` (`216.3 MB`) | `SPARK_DAEMON_MEMORY=256m` |
| `cna-airflow-apiserver.service` | `243.0 MiB` (`254.8 MB`) | `--workers 1` |
| `cna-airflow-scheduler.service` | `232.5 MiB` (`243.7 MB`) | `LocalExecutor`, `parallelism=1` |
| `cna-airflow-dag-processor.service` | `187.2 MiB` (`196.3 MB`) | `refresh_interval=60`, `min_file_process_interval=60` |
| `postgresql.service` | ~`100–120 MiB` (Ubuntu parent service wraps cluster) | `shared_buffers=128MB`, `work_mem=4MB`, `max_connections=40` |

## 2. YARN & Spark Resource Policy (Verified)

Configured to guarantee **at most 1 concurrent Spark application** while leaving ~2.2–2.5 GiB RAM headroom for OS and platform services:

- **YARN NodeManager pool:** `3,072 MiB` RAM (`yarn.nodemanager.resource.memory-mb=3072`), `2 vcores` (`yarn.nodemanager.resource.cpu-vcores=2`).
- **YARN container bounds:** min `256 MiB` / `1 vcore`, max `2,048 MiB` / `2 vcores`.
- **YARN resource checks:** Both `pmem-check-enabled=true` and `vmem-check-enabled=true` remain **enabled** (`vmem-pmem-ratio=5.0` for OpenJDK 17 virtual address space).
- **Capacity Scheduler concurrency guard:** `DominantResourceCalculator` + `maximum-am-resource-percent=0.34` (`~1,044 MiB` max AM allocation).
- **Spark job defaults (`/opt/cna/releases/spark/conf/spark-defaults.conf`):**
  - Client mode: AM `512m + 256m = 768 MiB` (1 vcore) + 1 Executor `1024m + 384m = 1,408 -> 1,536 MiB` (1 vcore) = **`2,304 MiB` & `2 vcores`**.
  - Cluster mode: Driver/AM `768m` + 1 Executor `1,536 MiB` = **`2,304–2,560 MiB` & `2 vcores`**.
  - Shuffle partitions: `4`, dynamic allocation: `false`.
- **Airflow concurrency guard:** `parallelism=1`, `max_active_runs_per_dag=1`, `max_active_tasks_per_dag=1`, and `spark_pool` with **`1` slot**.

## 3. Root EBS Storage Capacity Breakdown (Verified)

Volume: `vol-09f262b902751f627` (`30 GiB gp3`, root partition `/dev/nvme0n1p1` = `29 GiB ext4`).

| Metric | Preflight Baseline | Post-Init & Reboot |
|---|---:|---:|
| Root Filesystem Total (`/`) | `29 GiB` | `29 GiB` |
| Root Filesystem Used | `4.8 GiB` (`17%`) | `7.7 GiB` (`28%`) |
| Root Filesystem Available | `24 GiB` (`83%` free) | `21 GiB` (`72%` free) |
| 20% Safety Reserve Floor (`~5.8 GiB`) | Met | Met (`15.2 GiB` usable headroom above 20% floor) |

### Measured Directory Footprint (`du -sh`)

| Path | Measured Size | Purpose |
|---|---:|---|
| `/home/hadoop/hadoop-3.5.0` | `1.3 GiB` | Preserved Hadoop 3.5.0 installation |
| `/opt/cna/releases/spark-3.5.10-bin-hadoop3` | `429 MiB` | Apache Spark 3.5.10 distribution |
| `/opt/cna/environments/project-py311` | `391 MiB` | Shared Python 3.11 + PySpark 3.5.10 venv |
| `/opt/cna/environments/airflow-3.4` | `346 MiB` | Shared Python 3.11 + Airflow 3.4.0 venv |
| `/home/hadoop/data/yarn` | `327 MiB` | YARN NodeManager local cache & logs |
| `/home/hadoop/.venvs/airflow-3.4.0` | `287 MiB` | Preserved pre-existing Python 3.12 Airflow venv (not deleted) |
| `/var/lib/postgresql` | `50 MiB` | PostgreSQL 16 database cluster |
| `/home/hadoop/data/hdfs` | `42 MiB` | HDFS NameNode metadata + DataNode blocks (smoke tests) |
| `/opt/cna/releases/app` | `1.4 MiB` | Staged repository release snapshot |
| `/opt/cna/airflow` | `308 KiB` | Airflow runtime home & task logs |
| `/opt/cna/logs` | `16 KiB` | Centralized Hadoop/Spark logs |

## 4. Full AMiner DBLP V10 Dataset Capacity Assessment (Estimated — Do Not Upload Yet)

Per the fixed data capacity restriction, the full compressed `dblp.v10.zip` (~4 GiB) archive has **NOT** been uploaded or extracted on this 30 GiB root volume.

| Workload Stage (Estimated) | Estimated Disk Footprint | Cumulative Peak Impact |
|---|---:|---|
| Current used disk (`Verified`) | `7.7 GiB` | `7.7 GiB` |
| Compressed archive `dblp.v10.zip` | `~4.0 GiB` | `~11.7 GiB` |
| Extracted raw JSONL (`dblp-ref-*.json`) | `~10–12 GiB` | `~22–24 GiB` |
| Canonical processed JSONL + SQLite temp index | `~10–15 GiB` | **`~32–39 GiB` (EXCEEDS 29 GiB ROOT VOLUME)** |
| HDFS canonical copy + Spark Parquet graph + shuffle spill | `~8–15 GiB` | **`EXCEEDS 29 GiB ROOT VOLUME`** |

### Remaining Safe Workload Capacity on Current 30 GiB Volume

- **Safe usable budget (keeping >= 20% / ~5.8 GiB free):** **`~15.2 GiB` total** across all five developer checkouts, HDFS dev samples, Spark temp/shuffle, and logs.
- **Approved workloads on current 30 GiB volume:**
  - Repository synthetic fixtures and full `pytest` suite (`Verified`).
  - Small stratified development samples (e.g., 10k–100k papers, `< 1–2 GiB` total across local + HDFS).
  - Pipeline logic, DAG authoring, schema validation, and Spark-on-YARN integration testing.
- **Blocked without owner approval:** Uploading, extracting, or processing the full 4 GiB AMiner V10 archive on the 30 GiB root EBS volume. Expanding EBS storage (or staging via S3 with a dedicated data volume) requires explicit owner approval.
