# Getting Started

[← Documentation Hub](README.md) · [← Project README](../README.md)

This guide takes a contributor from a fresh clone to local tests and, when the required infrastructure and dataset are available, to data processing and graph materialization.

> **Scope:** the setup script installs Python dependencies only. It does not install Hadoop, HDFS, a Spark distribution, cluster services or Airflow. Treat local unit tests, local Spark integration tests and a full HDFS graph run as different execution levels.

## 1. Choose Your Setup Level

| Level | What you can do | Requirements |
|---|---|---|
| Python development | Inspect modules, run data-processing unit tests and graph run-manager / preview tests | Python 3.11+, Git |
| Local Spark tests | Run Spark schema, validation, statistics and integration tests on synthetic fixtures | Python setup, JDK 17, repository PySpark requirements |
| Full data processing | Process AMiner V10 raw JSONL into canonical outputs | Raw dataset, Python 3.11+, adequate disk space |
| Graph materialization | Validate canonical inputs and publish a graph run to local/HDFS storage | Canonical handoff, compatible Spark/Hadoop runtime, filesystem access and sufficient resources |

## 2. Prerequisites

### Required for development

- Git.
- Python 3.11 or later.
- pip.
- Disk space for the repository, virtual environment and test artifacts.

### Required for local Spark tests

- A JDK available in PATH.
- JDK 17 is the CI baseline.
- The PySpark package installed from requirements-spark.txt.

### Required for full graph execution

- A canonical processed handoff with manifest.
- A Spark runtime compatible with the Python, Java and Hadoop environment.
- Hadoop configuration for the target filesystem.
- Read permission for source files and write permission for the graph output root.
- Enough local/shared disk, HDFS capacity, memory and processing capacity for the input size.

The checked-in CI workflow uses Python 3.11 and Java 17 for its PySpark job. The historical full graph run report describes a separate WSL environment using Spark 4.3.0. Do not assume these are the same runtime profile. See [Spark Execution Report](../reports/graph/spark_execution_report.md).

## 3. Clone the Repository

SSH:

~~~bash
git clone git@github.com:Dyu20705/citation-network-analytics.git
cd citation-network-analytics
~~~

HTTPS:

~~~bash
git clone https://github.com/Dyu20705/citation-network-analytics.git
cd citation-network-analytics
~~~

This repository is private. The GitHub account used to clone it must have repository access.

## 4. Set Up the Python Environment

### Recommended: repository setup script

~~~bash
python scripts/setup_env.py
~~~

The script creates .venv when needed, installs requirements-test.txt and runs the lightweight test suite.

Activate the environment.

**Linux / macOS / WSL**

~~~bash
source .venv/bin/activate
~~~

**Windows PowerShell**

~~~powershell
.\.venv\Scripts\Activate.ps1
~~~

If PowerShell blocks activation, allow scripts for the current process only:

~~~powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
~~~

### Manual setup

**Linux / macOS / WSL**

~~~bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-test.txt
~~~

**Windows PowerShell**

~~~powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements-test.txt
~~~

### Setup script options

~~~bash
python scripts/setup_env.py --check
python scripts/setup_env.py --skip-tests
python scripts/setup_env.py --no-venv
~~~

| Option | Behavior |
|---|---|
| --check | Print Python, Java and package diagnostics without installing |
| --skip-tests | Install selected dependencies without running pytest |
| --no-venv | Install into the current Python interpreter instead of .venv |
| --with-spark | Install requirements-spark.txt, which includes lightweight tests and PySpark |

## 5. Enable Local Spark Tests

Install the repository's PySpark dependency group:

~~~bash
python scripts/setup_env.py --with-spark
~~~

Or install it manually after activating .venv:

~~~bash
python -m pip install -r requirements-spark.txt
~~~

Verify the environment:

~~~bash
java -version
python -c "import pyspark; print(pyspark.__version__)"
python scripts/setup_env.py --check
~~~

The requirements file constrains the PySpark package used by local tests. Do not independently upgrade PySpark, Spark and Java without checking runtime compatibility. This step does not install Hadoop binaries or configure HDFS.

## 6. Verify the Repository

Run lightweight tests:

~~~bash
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py
~~~

Run Spark-related tests after installing Java and PySpark:

~~~bash
python -m pytest -v \
  tests/graph/test_validation.py \
  tests/graph/test_stats.py \
  tests/graph/test_pipeline_integration.py
~~~

Run all tests when all required dependencies are installed:

~~~bash
python -m pytest -v
~~~

Tests use synthetic fixtures and do not require the full AMiner dataset. Passing them does not certify full-scale throughput or production cluster behavior.

## 7. Obtain and Verify AMiner V10

The dataset itself is not committed to Git. The repository tracks its provenance and raw archive checksum in:

- [Dataset Provenance](data/provenance.md)
- [Raw archive manifest](../data/manifests/aminer_dblp_v10_manifest.json)
- [SHA-256 file](../data/manifests/aminer_dblp_v10.sha256)

Recorded source URL:

https://lfs.aminer.cn/lab-datasets/citation/dblp.v10.zip

Check AMiner's usage terms before downloading or redistributing the archive or derived data.

Create a local raw-data directory:

~~~bash
mkdir -p data/raw
~~~

After downloading the archive to data/raw/dblp.v10.zip, verify its checksum:

~~~bash
sha256sum data/raw/dblp.v10.zip
cat data/manifests/aminer_dblp_v10.sha256
~~~

On Windows PowerShell:

~~~powershell
Get-FileHash data/raw/dblp.v10.zip -Algorithm SHA256
~~~

Inspect and extract:

~~~bash
unzip -l data/raw/dblp.v10.zip
mkdir -p data/raw/dblp.v10
unzip -q data/raw/dblp.v10.zip -d data/raw/dblp.v10
find data/raw -type f -name 'dblp-ref-*.json' -print
~~~

The extraction layout can vary. Use the directory that actually contains dblp-ref-*.json as the input directory. Do not assume that every machine uses the same extracted path.

## 8. Run the Data-Processing Pipeline

Implementation entry point: [scripts/prepare_graph_data.py](../scripts/prepare_graph_data.py).

The example below assumes the raw JSONL files are under data/raw/dblp.v10/dblp-ref/. Replace the input path if your archive extracts to a different layout.

Choose a **new, versioned output directory**. Never reuse an existing canonical directory for an exploratory run.

~~~bash
python scripts/prepare_graph_data.py \
  --input-dir data/raw/dblp.v10/dblp-ref \
  --output-dir data/processed/aminer_dblp_v10/local-run-01 \
  --contract-direction paper_to_ref \
  --data-contract-version 1.0.0
~~~

The output path is an example. Choose a unique name that does not already contain data.

### Main CLI options

| Option | Purpose |
|---|---|
| --input-dir | Directory containing dblp-ref-*.json files |
| --input-files | Explicit input file list; takes precedence over --input-dir |
| --output-dir | Required target directory |
| --overwrite | Explicitly allows replacing a non-empty output directory; avoid for canonical data |
| --progress-interval | Log progress every N physical lines; default 100,000 |
| --temp-dir | Directory for the temporary SQLite index |
| --contract-direction paper_to_ref | Use approved direction citing_paper_id → cited_paper_id |
| --data-contract-version 1.0.0 | Record the approved contract version |

### Verify the output

Inspect at least:

- manifest.json: processing status, contract version, direction, input/output identity, checksums and counts.
- reports/data_quality/quality_summary.json: data-quality counters and invariant results.
- reports/reference_direction_evidence.json: supporting evidence for citation direction.
- quarantine/: malformed/conflicting paper records and invalid reference entries.
- README_HANDOFF.md: human-readable handoff notes (when directed canonical output is produced).

For canonical downstream use, require processing_status SUCCESS, data_contract_version 1.0.0, reference_direction_status RESOLVED and invariants_check.all_passed true. Follow the authoritative [Data Contract v1.0.0](data/data-contract-v1.md) and [Processing Usage](data/processing_usage.md).

## 9. Run the Graph Pipeline

Implementation entry point: python -m scripts.graph.pipeline.

Graph construction must consume an approved canonical handoff through its manifest. The repository reports that the canonical v1.0.0 handoff was created at the runtime location data/processed/aminer_dblp_v10/v2/. That dataset directory is not stored in Git; obtain it from the team's approved storage and verify its manifest and checksums before running.

Before execution:

1. Confirm the manifest declares the approved Data Contract v1.0.0.
2. Confirm processing_status is SUCCESS and reference_direction_status is RESOLVED.
3. Confirm the declared node, edge and unresolved-reference files exist and match their manifest.
4. Configure the Spark/Hadoop environment and HDFS permissions.
5. Choose an output root that does not overlap the source input root.
6. Generate a new run ID for this execution.

Example based on the [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md):

~~~bash
set -o pipefail
V2="$PWD/data/processed/aminer_dblp_v10/v2"
HDFS_URI=$(hdfs getconf -confKey fs.defaultFS)
GRAPH="${HDFS_URI%/}/tmp/citation-network/graph/v1"
RUN_ID=$(python3 -c 'from scripts.graph.run_manager import new_run_id; print(new_run_id())')

python3 -m scripts.graph.pipeline \
  --source-manifest "file://$V2/manifest.json" \
  --output-root "$GRAPH" \
  --run-id "$RUN_ID" \
  --data-contract-version 1.0.0 \
  --target-part-mib 128
~~~

This command assumes HDFS is already configured and reachable. It does not start HDFS or provision Spark services.

### Inspect the published run

~~~bash
RUN="$GRAPH/runs/run_id=$RUN_ID"

hdfs dfs -ls "$RUN"
hdfs dfs -cat "$RUN/reports/input_validation.json"
hdfs dfs -cat "$RUN/reports/graph_validation.json"
hdfs dfs -cat "$RUN/reports/graph_stats.json"
hdfs dfs -cat "$RUN/manifest/graph_manifest.json"
~~~

A failed or blocked attempt is retained under the failed run area with diagnostics. A diagnostic manifest under failed does not mean the graph was published successfully. Use a new run ID for every retry.

See the [Graph Construction Guide](graph/graph_construction_guide.md), [Graph Storage Layout](graph/graph_storage_layout.md) and [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md) for environment-specific procedures.

## 10. Common Setup Problems

For detailed diagnosis, commands and recovery guidance, use the [Troubleshooting Guide](troubleshooting.md).

Common first checks:

~~~bash
python --version
python scripts/setup_env.py --check
java -version
python -c "import pyspark; print(pyspark.__version__)"
hdfs getconf -confKey fs.defaultFS
hdfs dfs -ls /
~~~

## 11. What to Read Next

- [Documentation Hub](README.md): choose a reading path by role or question.
- [Data Contract v1.0.0](data/data-contract-v1.md): canonical field semantics and citation direction.
- [Graph Data Contract](graph/graph_data_contract.md): node/edge schema and graph invariants.
- [Graph Storage Layout](graph/graph_storage_layout.md): staging, successful and failed run structure.
- [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md): run, inspect, compare and recover graph runs.
- [Contributing Guide](../CONTRIBUTING.md): branch, commit, test and pull-request requirements.
