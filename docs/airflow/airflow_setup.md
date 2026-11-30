# Apache Airflow setup

## Deployment decision

This is a development/demo orchestration deployment, not a production Airflow cluster.

- Airflow 3.4.0 runs in Docker Compose with LocalExecutor and PostgreSQL.
- The Airflow UI/API binds to 127.0.0.1 only.
- Airflow connects over SSH to the EC2 host that contains this repository, Hadoop/HDFS and Spark.
- Python ingestion and Spark graph jobs execute on EC2. Airflow containers do not install or execute Spark/Hadoop.
- No Celery, Redis, Kubernetes or additional EC2 worker is required.

The Airflow Compose stack is separate from the Hadoop services. It may run on the developer workstation or on a management host with Docker. The SSH target remains the EC2 execution host.

For a full multi-hour ingestion/Spark run, keep the Airflow control plane and its network connection stable. The current SSHOperator tasks run remote commands synchronously and wait for completion; suspending the laptop or losing the SSH connection can interrupt the task or leave its result unknown. Use a persistent management host (the existing EC2 host is one option if it has enough memory) for the full demo. A later production design should submit durable YARN/Spark applications and poll their application IDs rather than keeping a single SSH command open for the entire computation.

## Prerequisites

- Docker Engine and Docker Compose v2.
- At least 4 GB memory available to Docker for this small Airflow stack.
- Network access from the Docker host to EC2 SSH port 22.
- An EC2 user that can run the project scripts and access the required HDFS/Spark configuration.
- The project repository checked out on EC2.
- Hadoop commands (hdfs), Spark (spark-submit), Java and Python 3.11+ available on EC2.

Airflow's official Docker quick start also recommends at least 4 GB for Docker and Compose v2. This Compose file intentionally uses LocalExecutor rather than the official Celery quick-start topology.

## 1. Prepare the Airflow directory

From the repository root:

    cd airflow
    cp .env.example .env
    mkdir -p dags logs plugins secrets

Set AIRFLOW_UID in .env to the UID used by the Docker host:

    id -u

Generate a Fernet key and a URI-safe PostgreSQL password:

    python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
    openssl rand -hex 24

Copy the first value to AIRFLOW_FERNET_KEY and the second to AIRFLOW_DB_PASSWORD in .env. The example leaves both values empty on purpose; Compose refuses to start until both are supplied. The hexadecimal database password avoids URI-escaping problems in the SQLAlchemy connection string. Protect the file:

    chmod 600 .env

AIRFLOW_ADMIN_USER selects the SimpleAuthManager username. Airflow generates its password; this repository does not define a fixed admin password. Keep the generated password file inside the persistent Airflow volume.

## 2. Configure SSH to EC2

Copy the private key used for EC2 access to:

    secrets/id_ed25519

Restrict the directory and private-key permissions:

    chmod 700 secrets
    chmod 600 secrets/id_ed25519

Collect the EC2 SSH host key, verify its fingerprint against a trusted source (for example, the EC2 console or your cloud administrator), and only then add it to the trust store:

    ssh-keyscan -T 5 YOUR_EC2_HOST > /tmp/cna-ec2-known-hosts
    ssh-keygen -lf /tmp/cna-ec2-known-hosts
    # Compare the displayed fingerprint with the trusted fingerprint first.
    cat /tmp/cna-ec2-known-hosts >> secrets/known_hosts

Do not append the key before the fingerprint matches. `ssh-keyscan` only collects a key; it does not authenticate the server. Host-key checking is enabled; do not set `no_host_key_check=true`.

Update AIRFLOW_CONN_CITATION_HADOOP_SSH in .env with the correct remote username and host. Keep the key at the path used in the URI: /home/airflow/.ssh/id_ed25519. Keep both no_host_key_check=false and allow_host_key_change=false; the DAG refuses a configuration that disables host-key verification or accepts changed host keys.

Use a dedicated SSH execution account with only the filesystem and Hadoop/HDFS permissions needed by this pipeline. Do not grant it unrestricted sudo. If Airflow runs on the same EC2 instance as Hadoop/Spark, use an address reachable from the Docker container (normally the instance's private IPv4 address), not localhost: localhost inside the scheduler container refers to that container. Confirm the SSH daemon is reachable from the Docker network and add the matching host key to secrets/known_hosts. If Airflow runs on a laptop or separate management host, use the EC2 address reachable from that host.

Example connection URI (URL-encode every query parameter):

    ssh://ec2-user@YOUR_EC2_HOST:22?key_file=%2Fhome%2Fairflow%2F.ssh%2Fid_ed25519&no_host_key_check=false&look_for_keys=false&conn_timeout=10&cmd_timeout=21600

## 3. Configure paths on EC2

Set the following values in .env. These are paths on EC2, not paths inside Docker:

- CNA_REMOTE_REPO_DIR: absolute path to the checked-out repository.
- CNA_RAW_INPUT_DIR: directory containing dblp-ref-*.json files at its top level. The current ingestion CLI reads local POSIX files; this must not be an hdfs:// URI.
- CNA_LOCAL_STAGE_ROOT: local scratch/output root on EC2. Keep enough free disk for the canonical outputs and temporary SQLite index.
- CNA_HDFS_DATA_ROOT: HDFS root for versioned canonical data runs.
- CNA_HDFS_GRAPH_ROOT: HDFS graph root. The current graph storage layout documents /project/citation-network/v10/graph/v1/.
- CNA_DATA_CONTRACT_VERSION: keep 1.0.0 unless an approved contract decision changes it.

The example HDFS data root is a proposed location. Confirm directory ownership and permissions on the actual cluster before running the DAG.

## 3.1 Verify the non-interactive SSH environment

SSHOperator executes a remote command through the SSH server; it does not guarantee that an interactive shell's `.bashrc` setup is loaded. From the same machine that runs Docker, verify the commands in a non-interactive SSH command:

    ssh -i secrets/id_ed25519 ec2-user@YOUR_EC2_HOST \
      'command -v python3 && command -v hdfs && command -v hadoop && command -v spark-submit'

If any command is missing, make the Hadoop/Spark/JAVA environment available to non-interactive SSH commands (for example, through system-wide environment configuration or a remote wrapper script). Do not assume that a command working in an interactive SSH session will also work in SSHOperator.


## 5. Build and initialize Airflow

    docker compose build
    docker compose run --rm airflow-init

Start the services:

    docker compose up -d
    docker compose ps

Open http://localhost:8080 when using the same machine. When Airflow is running on EC2 and you are accessing it from your laptop, create an SSH tunnel:

    ssh -N -L 8080:127.0.0.1:8080 ec2-user@YOUR_EC2_PUBLIC_HOST

Then open http://localhost:8080 locally. Airflow 3's SimpleAuthManager generates the admin password on first startup. Read it from the API server logs or the persisted password file:

    docker compose logs airflow-api-server
    docker compose exec airflow-api-server cat /opt/airflow/simple_auth_manager_passwords.json.generated

The Airflow UI is bound to 127.0.0.1 only. Do not expose port 8080 publicly or open it in the EC2 security group.

## 6. Validate the remote environment

The DAG is created paused and has no schedule. Enable it in the UI only after configuration is complete.

Trigger citation_network_pipeline manually. The input_check task verifies the raw files, repository scripts, HDFS access, hdfs, spark-submit and basic runtime versions. It does not process data.

The first two execution stages use existing repository entrypoints:

- scripts/prepare_graph_data.py creates the canonical Data Contract v1.0.0 output locally on EC2.
- The DAG validates its manifest and publishes that directory to a versioned HDFS path through an HDFS _staging path and rename.
- scripts/graph/pipeline.py is invoked with spark-submit, the HDFS source manifest and the graph output root.

Graph Analytics, Evolution and Dashboard tasks remain gated until their respective owners hand off executable commands and output contracts. See pipeline_dag.md. An unconfigured stage intentionally fails; do not remove the gate to make a run appear green.

## Useful commands

    docker compose ps
    docker compose logs -f airflow-scheduler
    docker compose logs -f airflow-dag-processor
    docker compose logs -f airflow-api-server
    docker compose down

docker compose down preserves the named PostgreSQL and Airflow-home volumes. Do not use docker compose down -v unless you intentionally want to delete Airflow metadata and the generated local admin password.

## Version and compatibility note

The repository currently has a runtime discrepancy that must be reconciled separately: requirements-spark.txt caps PySpark at 3.5.x, while the latest graph manifest records Spark 4.3.0 and Hadoop 3.5.0. Airflow deliberately does not install PySpark. Before the full run, confirm the Spark version and Java/Hadoop compatibility on EC2 and align the Spark test environment with the runtime actually selected by the project.

## Scope and security

This Compose configuration is for local development/demo use. It is not a production-secured deployment. Keep .env, SSH keys, known_hosts and logs out of Git. Restrict access to EC2 using the narrowest practical SSH user and key. The Airflow UI listens only on localhost.
