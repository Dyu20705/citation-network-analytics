# Airflow operations runbook

## Start and stop

From the airflow directory:

    docker compose up -d
    docker compose ps

Follow scheduler and API logs:

    docker compose logs -f airflow-scheduler
    docker compose logs -f airflow-api-server

Stop without deleting state:

    docker compose down

Do not add -v to the down command unless deliberately deleting the local Airflow metadata database and Airflow-home volume.

## First-run checklist

1. Verify PostgreSQL is healthy and the Airflow API server, scheduler and DAG processor are running.
2. Confirm the API server is available at http://localhost:8080 (use the SSH tunnel described in airflow_setup.md when Airflow runs on EC2).
3. Confirm the DAG is visible and imports without errors.
4. Confirm the DAG is enabled only after .env and SSH credentials are configured.
5. Trigger one run manually with the small/synthetic input directory before using the full dataset.
6. Inspect each task log and confirm the HDFS manifest and graph manifest paths.

## Trigger and monitor

- Use the Airflow UI to trigger citation_network_pipeline manually.
- Follow task state in the Graph view.
- Open the failed task log before clearing or retrying it.
- Record the DAG run ID, HDFS ingestion manifest, graph published path, code revision and runtime versions for the report.

The DAG does not run on a cron schedule. Full runs should be deliberately triggered because the dataset and graph jobs are resource-intensive.

## Failure handling

### project_config_check

Check the required CNA_* values and AIRFLOW_CONN_CITATION_HADOOP_SSH in airflow/.env. Recreate the container after editing:

    docker compose up -d --force-recreate airflow-scheduler airflow-api-server airflow-dag-processor

### input_check

Verify the SSH host, user, private key, known_hosts entry and EC2 security group. Log in manually from the Docker host first. Then verify on EC2:

    python3 --version
    hdfs dfs -ls /
    spark-submit --version
    hadoop version
    git -C /path/to/citation-network-analytics rev-parse --short HEAD

Do not disable host-key checking to bypass an SSH failure.

### ingestion_cleaning

Inspect the remote local run directory under CNA_LOCAL_STAGE_ROOT/data and the HDFS _staging/runs directories under CNA_HDFS_DATA_ROOT.

- A complete local manifest may be reused by a retry.
- An incomplete local output is not overwritten automatically.
- A partially copied HDFS _staging path may be removed and recopied by the task.
- A published HDFS run is never overwritten.
- If the published HDFS manifest checksum differs from the local manifest, stop and investigate.

Do not delete anything under HDFS runs/ as a routine retry action.

### graph_construction_validation

Inspect the remote graph log under CNA_LOCAL_STAGE_ROOT/logs and the graph failed/ or _staging/ paths. Read input_validation.json, graph_validation.json, failure.json and graph_manifest.json for the relevant run.

A non-zero Spark exit, BLOCKED validation or FAILED validation must not be bypassed. Fix the source/contract/runtime issue first, then trigger a new run or clear the specific task only after checking the expected output path and run-manager behavior.

### Graph Analytics, Evolution or Dashboard gate

A config-check failure means an owner has not supplied a verified CLI command/output contract. Do not remove the gate or use a dummy success command. Coordinate with the owner, update airflow/.env, then recreate all components that need the new environment:

    docker compose up -d --force-recreate airflow-scheduler airflow-dag-processor airflow-api-server

Trigger the task after confirming the input manifest and expected output path.

## Rerun policy

- Prefer retrying a failed lightweight readiness/check task.
- For ingestion and Spark jobs, diagnose first; their automatic retries are disabled to avoid repeat cloud compute and duplicate outputs.
- Clear only the failed task and downstream tasks that genuinely need to be recomputed. Do not clear successful expensive upstream tasks without a reason.
- Preserve failed-run manifests/logs for the report.
- Never use a broad HDFS rm command against published runs.

## Evidence for the project report

For the final integration report, capture:

- Airflow DAG Graph view and run ID.
- Task logs and task durations.
- Ingestion manifest, checksum and HDFS published path.
- Graph manifest, validation status, node/edge counts and runtime versions.
- Analytics/evolution manifests after owners have handed off their jobs.
- A clear statement of any stage that remains blocked or was tested only with synthetic data.
