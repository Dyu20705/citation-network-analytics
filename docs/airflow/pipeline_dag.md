# Citation Network Analytics DAG

## Workflow

    project_config_check
      -> input_check
      -> ingestion_cleaning
      -> graph_construction_validation
      -> graph_analytics_config_check
      -> graph_analytics
      -> evolution_config_check
      -> evolution_data_generation
      -> dashboard_config_check
      -> dashboard_data_check

The DAG is manual-triggered, uses one active DAG run, and permits one active task at a time. This prevents concurrent full-dataset jobs from competing for EC2 memory, disk and AWS credits.

## Task contracts

| Task | Execution | Responsibility | Output / gate |
|---|---|---|---|
| project_config_check | Airflow | Validate required environment settings and Data Contract version | Fails before SSH if configuration is incomplete |
| input_check | EC2 over SSH | Verify raw input files, repo scripts, HDFS access, Python, Hadoop and Spark commands | Readiness only; no dataset processing |
| ingestion_cleaning | EC2 over SSH | Run the existing streaming AMiner parser and validate its manifest | HDFS path to manifest.json through a small XCom |
| graph_construction_validation | EC2 over SSH | Run scripts/graph/pipeline.py through spark-submit | Published graph path through a small XCom; only SUCCESS/PASS_WITH_WARNINGS accepted |
| graph_analytics_config_check | Airflow | Require Tuân's confirmed command contract | Blocks until the command is configured |
| graph_analytics | EC2 over SSH | Run the handed-off degree/PageRank job | Must print only the output manifest/path to stdout |
| evolution_config_check | Airflow | Require Phong's confirmed command contract | Blocks until the command is configured |
| evolution_data_generation | EC2 over SSH | Run the handed-off yearly/term-trend generation job | Must print only the output manifest/path to stdout |
| dashboard_config_check | Airflow | Require a dashboard-data readiness check | Blocks until the command is configured |
| dashboard_data_check | EC2 over SSH | Verify the evolution/dashboard data handoff | Exit 0 only when dashboard inputs are ready |

Airflow XCom carries only small manifest or published-path strings. It must never carry paper records, graph edges, DataFrames, Spark results or file contents.

## Existing command interfaces

### Ingestion

The DAG invokes the existing CLI on EC2:

    python3 scripts/prepare_graph_data.py \
      --input-dir <CNA_RAW_INPUT_DIR> \
      --output-dir <local versioned run directory> \
      --contract-direction paper_to_ref \
      --data-contract-version 1.0.0 \
      --temp-dir <CNA_LOCAL_STAGE_ROOT>/sqlite

The manifest must report processing_status SUCCESS, Data Contract 1.0.0, reference_direction_status RESOLVED and direction citing_paper_id -> cited_paper_id. Required canonical files must be present.

The DAG publishes the output to:

    <CNA_HDFS_DATA_ROOT>/runs/run_id=<airflow-run-id>/

An intermediate HDFS _staging/run_id=... directory is copied and checked first. A same-filesystem HDFS rename publishes it. A published run is never overwritten. A retry reuses a complete local output or a complete published HDFS run only after checking the manifest checksum.

### Graph construction and validation

The DAG invokes the existing Spark entrypoint:

    spark-submit scripts/graph/pipeline.py \
      --source-manifest <HDFS ingestion manifest.json> \
      --output-root <CNA_HDFS_GRAPH_ROOT> \
      --data-contract-version 1.0.0

The command's stdout is parsed as JSON. Only validation_status SUCCESS or PASS_WITH_WARNINGS and a non-empty published_path are accepted. The path is returned as XCom.

## Pending module-owner contracts

The current repository tree does not yet contain a confirmed Graph Analytics or Evolution CLI entrypoint. Do not guess filenames, arguments, input paths or output schemas.

After Tuân's handoff, set CNA_GRAPH_ANALYTICS_COMMAND in airflow/.env. It must consume the graph published path produced by the previous task. The SSHOperator command is Jinja-templated and can use:

    {{ ti.xcom_pull(task_ids='graph_construction_validation') }}

The analytics command must write verbose logs to stderr or a remote log file and print only its output manifest/path to stdout. That stdout becomes the task's XCom.

After Phong's handoff, set CNA_EVOLUTION_COMMAND. It can consume the analytics handoff using:

    {{ ti.xcom_pull(task_ids='graph_analytics') }}

Set CNA_DASHBOARD_DATA_CHECK_COMMAND only after the dashboard input contract is confirmed. It can inspect the evolution handoff using:

    {{ ti.xcom_pull(task_ids='evolution_data_generation') }}

Each command must return a non-zero exit code for execution or required validation failures. The config-check tasks deliberately fail if the command is empty. This prevents an incomplete pipeline from being reported as successful.

## Reliability policy

- Input readiness and dashboard data checks retry once after two minutes.
- Full ingestion and Spark jobs have zero automatic retries. They can be expensive; inspect the remote logs and failed/staging paths before manually clearing a task.
- The DAG serializes full pipeline runs.
- Ingestion uses a run-specific local path and an HDFS staging-to-published rename. It refuses to overwrite a published path.
- Graph construction uses the graph run manager's own versioned staging and publish behavior.
- Downstream work stops on non-zero exit status or failed validation.
- A full Spark run may be repeated if the remote job publishes successfully but the SSH session is lost before Airflow receives the result. The graph run manager preserves the earlier published run; inspect recent manifests before retrying to avoid unnecessary compute.

## Runtime boundary

Airflow orchestrates remote commands. It does not install Spark, run graph transformations, load the dataset into memory, or copy large payloads through XCom. Hadoop/Spark versions, Java, HDFS permissions and the remote repository checkout remain responsibilities of the EC2 execution environment.
