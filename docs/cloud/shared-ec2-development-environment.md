# CNA Shared EC2 Development Environment

> **Scope & Positioning:** This document describes a **single-node, resource-aware shared development environment** for five collaborators on one AWS EC2 instance (`i-0af4810ea7adb57f8`). It is **not** a production-grade or highly available cluster.

For the application workflow after onboarding, follow the [Five-Member End-to-End Pipeline Runbook](five-member-pipeline-runbook.md). It covers the current raw-data, HDFS graph, analytics and evolution handoffs, along with the limitations that still block a full-dataset run and complete Airflow orchestration.

## 1. Environment Overview

| Property | Verified Value |
|---|---|
| AWS Account | `530574826185` |
| AWS Region / AZ | `ap-southeast-1` / `ap-southeast-1a` (`apse1-az2`) |
| EC2 Instance ID / Name | `i-0af4810ea7adb57f8` (`bigdata`) |
| Instance Type | `m7i-flex.large` (`x86_64`, Intel Xeon Platinum 8488C, 2 vCPU) |
| RAM / Swap | `7,776 MiB` (`7.6 GiB`) RAM / `0 B` Swap |
| Root EBS Volume | `vol-09f262b902751f627` — `30 GiB gp3` (3000 IOPS, 125 MB/s, `Encrypted: false`) |
| Operating System | Ubuntu `24.04.5 LTS` (Noble Numbat), kernel `7.0.0-1018-aws` |
| Security Group | `sg-0bbecb897b448675c` (`launch-wizard-1`) — TCP 9870 and 8088 public ingress revoked; management UIs private only |
| Instance Profile | `EC2-SSM-Role` (`AmazonSSMManagedInstanceCore`) |
| Metadata Service | IMDSv2 enforced (`HttpTokens=required`, `HttpPutResponseHopLimit=2`) |

## 2. Team Access & Identity Mapping

All five developers share the common IAM group `CNA-Project-Team` (`CNA-Project-Team-Policy`, `CNA-Enforce-MFA-For-Users`, `SignInLocalDevelopmentAccess`) and connect via AWS Systems Manager Session Manager with **Run As** enabled (`SSM-SessionManagerRunShell` with `runAsEnabled: true`, `runAsDefaultUser: ""`).

| IAM User | `SSMSessionRunAs` Tag | Linux User / UID | Group | Home Directory | Workspace Directory | Airflow Role |
|---|---|---|---|---|---|---|
| `duy` | `duy` | `duy` (`1001`) | `cna-dev` | `/home/duy` (`0750`) | `/opt/cna/workspaces/duy` (`0750`) | `admin` |
| `bao` | `bao` | `bao` (`1003`) | `cna-dev` | `/home/bao` (`0750`) | `/opt/cna/workspaces/bao` (`0750`) | `user` |
| `hieu` | `hieu` | `hieu` (`1004`) | `cna-dev` | `/home/hieu` (`0750`) | `/opt/cna/workspaces/hieu` (`0750`) | `user` |
| `tuan` | `tuan` | `tuan` (`1005`) | `cna-dev` | `/home/tuan` (`0750`) | `/opt/cna/workspaces/tuan` (`0750`) | `user` |
| `phong` | `phong` | `phong` (`1006`) | `cna-dev` | `/home/phong` (`0750`) | `/opt/cna/workspaces/phong` (`0750`) | `user` |

Security boundaries enforced:
- No team developer belongs to `sudo` or `docker` (`duy` was removed from `sudo`).
- No shared `ssm-user` shell access (`runAsDefaultUser` is empty).
- No shared GitHub PAT or shared SSH private key is stored on the instance.

## 3. Directory Layout (`/opt/cna`)

```text
/opt/cna/
├── airflow/                 # airflow:airflow (0750) — AIRFLOW_HOME (logs, plugins)
├── config/                  # root:cna-dev    (0755) — cna-env.sh, hadoop.env, backups
│   └── secrets/             # root:airflow    (0750) — airflow.env (0640), airflow_users.json (0600 airflow)
├── environments/            # root:cna-dev    (0755, go-w) — centrally managed Python 3.11 venvs
│   ├── project-py311/       # Python 3.11.18 + pytest 9.2.0 + PyYAML 6.0.4 + pyspark 3.5.10
│   └── airflow-3.4/         # Python 3.11.18 + apache-airflow[postgres]==3.4.0 (official constraints)
├── logs/                    # root:cna-dev    (0755) — centralized Hadoop/Spark/Airflow logs
├── releases/                # root:cna-dev    (0755, go-w) — protected deployments
│   ├── app/                 # Read-only reviewed release staging path
│   ├── dags/                # Protected Airflow DAG directory (not writable by team users)
│   ├── hadoop -> /home/hadoop/hadoop-3.5.0
│   └── spark  -> /opt/cna/releases/spark-3.5.10-bin-hadoop3
├── reports/                 # root:cna-dev    (0755) — preflight-baseline.md
├── scripts/                 # root:cna-dev    (0755) — cna-healthcheck, spark-smoke-test.py
├── shared/                  # root:cna-dev    (2775) — setgid shared collaborative directory
└── workspaces/              # root:cna-dev    (0755) — per-developer isolated checkouts
    ├── duy/                 # duy:duy         (0750)
    ├── bao/                 # bao:bao         (0750)
    ├── hieu/                # hieu:hieu       (0750)
    ├── tuan/                # tuan:tuan       (0750)
    └── phong/               # phong:phong     (0750)
```

## 4. Developer Onboarding Workflow

### Step 1: Enroll MFA and Connect via AWS SSM

1. Sign in to the AWS Management Console as your IAM user (`duy`, `bao`, `hieu`, `tuan`, or `phong`), change your initial password if prompted, and enroll a virtual MFA device.
2. Authenticate locally with the AWS CLI (MFA required by `CNA-Enforce-MFA-For-Users`).
3. Start an interactive SSM session (automatically mapped to your Linux account via `SSMSessionRunAs` and bash login profile `/etc/profile.d/cna-dev.sh`):

```bash
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8
```

Verify your identity and preconfigured environment:

```bash
whoami && id && umask
/opt/cna/scripts/cna-healthcheck
```

### Step 2: Clone the Repository into Your Personal Workspace

Use your own GitHub identity (personal SSH key in `~/.ssh` with `chmod 600` or your own GitHub CLI / credential helper inside your home directory). Never place credentials under `/opt/cna/shared`.

```bash
cd /opt/cna/workspaces/"$(whoami)"
git clone git@github.com:Dyu20705/citation-network-analytics.git
cd citation-network-analytics
```

Do **not** create a duplicate `.venv` inside your EC2 workspace. Your login shell automatically puts `/opt/cna/environments/project-py311/bin`, `$SPARK_HOME/bin`, `$HADOOP_HOME/bin`, and `/opt/cna/scripts` on `PATH` and sets `JAVA_HOME`, `HADOOP_CONF_DIR`, `YARN_CONF_DIR`, and `PYSPARK_PYTHON`.

### Step 3: Run Tests and Spark Smoke Jobs

```bash
# Lightweight + Spark synthetic repository test suite
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py \
  tests/graph/test_validation.py \
  tests/graph/test_stats.py \
  tests/graph/test_pipeline_integration.py

# Spark-on-YARN interactive smoke test (client mode)
spark-submit --master yarn --deploy-mode client \
  /opt/cna/scripts/spark-smoke-test.py \
  --output "hdfs://localhost:9000/cna/staging/smoke-$(whoami)"
```

### Step 4: Access Private Web UIs via SSM Port Forwarding

All administrative UIs bind strictly to `127.0.0.1` and are never exposed publicly. Open a tunnel from your workstation:

| Service | Remote Port | Local Command Example | Local URL |
|---|---:|---|---|
| Airflow 3.4.0 UI | `8080` | `aws ssm start-session --region ap-southeast-1 --target i-0af4810ea7adb57f8 --document-name AWS-StartPortForwardingSession --parameters '{"portNumber":["8080"],"localPortNumber":["8080"]}'` | `http://127.0.0.1:8080` |
| HDFS NameNode UI | `9870` | `... --parameters '{"portNumber":["9870"],"localPortNumber":["9870"]}'` | `http://127.0.0.1:9870` |
| YARN ResourceManager UI | `8088` | `... --parameters '{"portNumber":["8088"],"localPortNumber":["8088"]}'` | `http://127.0.0.1:8088` |
| Spark History Server UI | `18080` | `... --parameters '{"portNumber":["18080"],"localPortNumber":["18080"]}'` | `http://127.0.0.1:18080` |

### Step 5: Code & DAG Promotion Workflow

```text
/opt/cna/workspaces/<dev>/citation-network-analytics (feature branch)
        │
        ▼
GitHub Pull Request + CI + Code Review
        │
        ▼
Merged commit on main
        │
        ▼
Controlled root/admin deployment to /opt/cna/releases/app and /opt/cna/releases/dags
```

Developers cannot directly modify `/opt/cna/releases/dags` or `/opt/cna/environments/*`.
