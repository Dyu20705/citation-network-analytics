# CNA EC2 Operations Runbook

> **Scope:** Operational procedures for maintaining the single-node shared EC2 development environment (`i-0af4810ea7adb57f8`, `ap-southeast-1`). This is a shared development host, not a production or highly available cluster.

## 1. Operational Scripts

The repository tracks operational verification scripts under `ops/ec2/`:

| Script | Purpose | Expected Exit Code |
|---|---|---|
| `ops/ec2/preflight.sh` | Live OS, CPU, RAM, disk, port, and software version inventory | `0` |
| `ops/ec2/healthcheck.sh` | Full platform healthcheck (installed on host as `/opt/cna/scripts/cna-healthcheck`) | `0` if healthy, `1` if any check fails |
| `ops/ec2/verify-hdfs.sh` | Verify NameNode/DataNode, safe mode OFF, `/cna/*` dirs, write/read/cleanup, UI | `0` |
| `ops/ec2/verify-yarn.sh` | Verify RM/NM active, 1 RUNNING node, queue status, UI | `0` |
| `ops/ec2/verify-spark.sh [client\|cluster]` | Verify Spark-on-YARN smoke job + History Server | `0` |
| `ops/ec2/verify-airflow.sh` | Verify PostgreSQL, Airflow systemd units, `/api/v2/monitor/health`, loopback bind | `0` |

## 2. Service Startup Order & systemd Management

All platform services are managed natively by `systemd` and enabled at boot. Developers should **never** manually run `start-dfs.sh`, `start-yarn.sh`, `airflow standalone`, or `spark-class`.

Boot / recovery order:
1. `postgresql.service`
2. `cna-hdfs-namenode.service` -> `cna-hdfs-datanode.service`
3. `cna-yarn-resourcemanager.service` -> `cna-yarn-nodemanager.service`
4. `cna-spark-history.service`
5. `cna-airflow-apiserver.service` -> `cna-airflow-scheduler.service` & `cna-airflow-dag-processor.service`

Common admin commands (run as `root` / `ubuntu` admin only):

```bash
# Check status of all platform services
systemctl status \
  postgresql \
  cna-hdfs-namenode cna-hdfs-datanode \
  cna-yarn-resourcemanager cna-yarn-nodemanager \
  cna-spark-history \
  cna-airflow-apiserver cna-airflow-scheduler cna-airflow-dag-processor \
  --no-pager

# Inspect service logs
journalctl -u cna-airflow-apiserver -n 100 --no-pager
journalctl -u cna-yarn-resourcemanager -n 100 --no-pager
journalctl -u cna-hdfs-namenode -n 100 --no-pager
```

## 3. Daily Health & Resource Monitoring

Run from any developer account:

```bash
/opt/cna/scripts/cna-healthcheck
```

Quick diagnostic commands:

```bash
free -h && vmstat 1 3
df -h / && hdfs dfsadmin -report | head -n 20
yarn node -list && yarn application -list
ss -tulnp | grep -E ':(5432|8042|8080|8088|9000|9870|18080)\b'
curl -s http://127.0.0.1:8080/api/v2/monitor/health
```

## 4. Log Rotation & Disk Hygiene

Because the root EBS volume is `30 GiB` (`29 GiB` usable), automated retention is enforced:

- **journald:** `/etc/systemd/journald.conf.d/cna-journal.conf` caps journal size at `SystemMaxUse=256M`, `SystemKeepFree=4G`, `MaxRetentionSec=14day`.
- **Hadoop & Spark logs:** `/etc/logrotate.d/cna-platform` rotates `/opt/cna/logs/hadoop/*`, `/opt/cna/logs/spark/*`, and `/opt/cna/logs/*.log` daily (7 rotations, compressed, 50 MiB max size).
- **YARN log aggregation:** `yarn.log-aggregation.retain-seconds=259200` (3 days) and `yarn.nodemanager.disk-health-checker.max-disk-utilization-per-disk-percentage=85.0`.
- **Spark History Server:** Cleaner enabled (`interval=1d`, `maxAge=7d`, `retainedApplications=25`).
- **Airflow task logs:** `cna-airflow-log-cleanup.timer` runs daily to prune files under `/opt/cna/airflow/logs` older than 14 days.
- **Healthcheck threshold:** `/opt/cna/scripts/cna-healthcheck` fails when `/` reaches `>= 80%` used.

## 5. Controlled Deployment of Reviewed Code & DAGs

After a PR is reviewed and merged to `main`:
1. Admin fetches the reviewed commit SHA.
2. Admin deploys DAG files into `/opt/cna/releases/dags` with ownership `root:cna-dev` and mode `0644`.
3. Admin updates `/opt/cna/releases/app/citation-network-analytics` with ownership `root:cna-dev` and mode `a+rX,go-w`.
4. Verify DAG parsing via `journalctl -u cna-airflow-dag-processor -n 50 --no-pager` and confirm zero import errors.
5. Never deploy unreviewed PR forks or modify Data Contract v1.0.0 without Project Lead approval.

## 6. Airflow Credential Management

- Generated per-user passwords are stored in `/opt/cna/config/secrets/airflow_users.json` (`airflow:airflow`, `0600`).
- Airflow runtime secrets (PostgreSQL password, Fernet key, JWT secret, API secret) are stored in `/opt/cna/config/secrets/airflow.env` (`root:airflow`, `0640`).
- **Never** copy, commit, or print these files in shared directories, terminal transcripts, or PRs.
- To distribute initial Airflow credentials securely, the project owner delivers each individual password out-of-band to its respective developer.

## 7. Stopping, Starting & Rebooting EC2

1. Before stopping or rebooting EC2, verify no active YARN/Spark jobs or Airflow DAG runs are in progress:
   ```bash
   yarn application -list -appStates ACCEPTED,RUNNING
   ```
2. Stop the instance when the team is not actively developing to minimize AWS compute charges.
3. After starting or rebooting EC2, wait ~90 seconds for systemd services to initialize and run `/opt/cna/scripts/cna-healthcheck`.
4. Never run `hdfs namenode -format` on an already formatted cluster — it will destroy existing HDFS namespace metadata.

## 8. Troubleshooting Quick Reference

| Symptom | Likely Cause | Action |
|---|---|---|
| Spark job stays `ACCEPTED` | Another Spark job is currently `RUNNING` (1-job concurrency policy) | Wait for active job to complete; inspect `yarn application -list` |
| `Permission denied` writing to `/opt/cna/releases/dags` | Protected deployment directory | Expected behavior; open a PR for controlled deployment |
| `Permission denied` on HDFS `/` | Non-superuser enforcement | Write under `/cna/staging`, `/cna/...`, or `/user/<username>` |
| SSM `start-session` denied | Missing MFA or missing `SSMSessionRunAs` tag | Enroll MFA in IAM Console and sign in with MFA session |
| Airflow UI unreachable on `127.0.0.1:8080` | Missing SSM port-forwarding tunnel or `cna-airflow-apiserver` down | Start SSM port-forwarding session; check `systemctl status cna-airflow-apiserver` |
