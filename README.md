# Citation Network Analytics

> Reproducible data engineering and graph construction for scholarly citation networks.

Citation Network Analytics là dự án xây dựng pipeline xử lý dữ liệu và phân tích mạng trích dẫn khoa học từ bộ dữ liệu **AMiner DBLP-Citation-network V10**. Hệ thống chuyển dữ liệu bài báo và quan hệ tham chiếu thành dữ liệu canonical có kiểm chứng, sau đó xây dựng directed citation graph bằng PySpark và Hadoop FileSystem/HDFS.

Mục tiêu kỹ thuật hiện tại là tạo ra graph data **đúng schema, có provenance, có thể kiểm định và tái lập**. Các bài toán như influential-paper ranking, PageRank, community detection và technology-trend analysis là các bước downstream riêng, không được xem là đã hoàn thành chỉ vì graph đã được materialize.

[Documentation Hub](docs/README.md) · [Contributing Guide](CONTRIBUTING.md) · [Repository Guide for Agents](AGENTS.md)

---

## Table of Contents

- [1. 30-Second Project Overview](#1-30-second-project-overview)
- [2. Project Goals and Scope](#2-project-goals-and-scope)
- [3. Technology Stack](#3-technology-stack)
- [4. How It Works](#4-how-it-works)
  - [4.1 End-to-End Workflow](#41-end-to-end-workflow)
  - [4.2 Data Engineering](#42-data-engineering)
  - [4.3 Graph Construction](#43-graph-construction)
  - [4.4 Validation and Run Publishing](#44-validation-and-run-publishing)
  - [4.5 Citation Direction](#45-citation-direction)
- [5. Installation and Environment Setup](#5-installation-and-environment-setup)
  - [5.1 Prerequisites](#51-prerequisites)
  - [5.2 Clone the Repository](#52-clone-the-repository)
  - [5.3 Set Up Python](#53-set-up-python)
  - [5.4 Enable PySpark Tests](#54-enable-pyspark-tests)
  - [5.5 Verify the Environment](#55-verify-the-environment)
- [6. Running the Pipeline](#6-running-the-pipeline)
  - [6.1 Obtain and Verify the Dataset](#61-obtain-and-verify-the-dataset)
  - [6.2 Run Data Processing](#62-run-data-processing)
  - [6.3 Run Graph Construction](#63-run-graph-construction)
  - [6.4 Inspect a Published Run](#64-inspect-a-published-run)
  - [6.5 Run Tests](#65-run-tests)
- [7. Repository Contents](#7-repository-contents)
- [8. Troubleshooting](#8-troubleshooting)
- [9. Data Management and Reproducibility](#9-data-management-and-reproducibility)
- [10. Current Implementation Status](#10-current-implementation-status)
- [11. Contributing](#11-contributing)
- [12. Documentation and Further Reading](#12-documentation-and-further-reading)

---

## 1. 30-Second Project Overview

| Question | Answer |
|---|---|
| **What is it?** | A data engineering and graph construction pipeline for scholarly citation data. |
| **What data does it use?** | AMiner DBLP-Citation-network V10. |
| **What goes in?** | Raw paper metadata and reference lists in JSONL files. |
| **What happens?** | Python streaming processing produces canonical data; PySpark validates and materializes the citation graph. |
| **What comes out?** | Paper nodes, directed citation edges, manifests, quality reports and graph-run diagnostics. |
| **What is implemented?** | Data normalization, canonical handoff generation, graph validation and Spark/Hadoop filesystem materialization. |
| **What is not implemented yet?** | The downstream MapReduce analytics, PageRank/ranking, community detection and technology-trend analysis. |

**Pipeline at a glance**

~~~text
AMiner V10
    |
    v
Python streaming + SQLite index
    |
    v
Canonical JSONL (Data Contract v1.0.0)
    |
    v
PySpark preflight + graph validation
    |
    v
Hadoop FileSystem / HDFS graph output
    |
    v
Manifest + reports + graph statistics
    |
    v
Downstream analytics (separate work)
~~~

A previous full-dataset graph run, documented in the repository, reported **3,079,007 nodes** and **25,166,994 internal citation edges** in a WSL/Spark/HDFS test environment. This is historical execution evidence, not a claim about the current state or production readiness of the AWS environment. See the [Spark execution report](reports/graph/spark_execution_report.md).

**Want the details?** Start at the [Documentation Hub](docs/README.md). It maps the documents by topic and by the questions they answer.

## 2. Project Goals and Scope

### Current engineering goals

1. Process the AMiner V10 JSONL files without loading the complete dataset into process memory.
2. Normalize paper metadata and references against an approved, versioned data contract.
3. Preserve malformed records, duplicate conflicts and unresolved references as auditable outputs.
4. Verify provenance and integrity through manifests, record counts, byte sizes and SHA-256 checksums.
5. Construct a directed citation graph using explicit Spark schemas and distributed validation.
6. Publish immutable graph runs with unique identifiers and retain diagnostics for blocked or failed runs.
7. Make the workflow understandable and reproducible for all team members.

### Downstream analysis direction

The graph is intended to support analysis such as:

- In-degree, out-degree and degree distributions.
- Influential-paper ranking and PageRank.
- Community structure and groups of related papers.
- Citation patterns across publication years.
- Evidence-based analysis of emerging or evolving technology topics.

These are downstream objectives. Each requires an implementation, tests, evaluation criteria and an evidence-backed report before it can be described as complete.

## 3. Technology Stack

| Layer | Technology | Responsibility |
|---|---|---|
| Data processing | Python 3.11+ | Streaming parser, normalization and orchestration |
| Disk-backed indexing | SQLite | Index and lookup without keeping the entire dataset in RAM |
| Data interchange | UTF-8 JSONL | Record-oriented input and output |
| Integrity and provenance | SHA-256, JSON manifests | File identity, counts, sizes and traceability |
| Graph processing | PySpark | Distributed graph input validation and materialization |
| Storage integration | Hadoop FileSystem / HDFS | Read source data and publish graph output |
| Testing | pytest, synthetic fixtures | Unit and local integration tests |
| CI | GitHub Actions | Automated checks for pull requests and main |
| Collaboration | GitHub Issues and Pull Requests | Task ownership, review and change tracking |

Dependency files:

- [requirements-test.txt](requirements-test.txt): lightweight Python test dependencies.
- [requirements-spark.txt](requirements-spark.txt): test dependencies plus the PySpark package constraint used by this repository.

**Important distinction:** installing Python requirements does not install or configure Hadoop, HDFS, a Spark cluster or Airflow. Those services and their runtime configurations are separate infrastructure concerns.

## 4. How It Works

### 4.1 End-to-End Workflow

~~~text
               AMiner DBLP-Citation-network V10
                               |
                               v
                       Raw JSONL files
                               |
                               v
                scripts/prepare_graph_data.py
                               |
                               v
                 Streaming parser + normalizer
                               |
                               v
                    SQLite disk-backed index
                               |
                               v
                 Canonical Data Contract v1.0.0
                   /             |             \
                  v              v              v
          papers_clean     citation_edges    unresolved
             .jsonl         _internal.jsonl   + quarantine
                   \             |             /
                    \            |            /
                     v           v           v
                  Manifest + data quality reports
                               |
                               v
                  scripts.graph.pipeline (PySpark)
                               |
                               v
                  Input preflight and verification
                               |
                               v
                    Directed graph validation
                               |
                               v
                 Hadoop FileSystem / HDFS output
                               |
                               v
                  Run manifest and graph reports
                               |
                               v
                    Downstream graph analytics
                       (separate workstream)
~~~

The pipeline has two main processing boundaries:

1. **Data engineering:** raw dataset to canonical paper records and citation edges.
2. **Graph construction:** canonical handoff to a validated, published graph run.

Downstream consumers must use the manifest and contract to identify the exact input version. They must not guess file paths or assume a directory is canonical based only on its name.

### 4.2 Data Engineering

**Entry point:** [scripts/prepare_graph_data.py](scripts/prepare_graph_data.py)  
**Implementation:** [scripts/aminer_v10/](scripts/aminer_v10/README.md)

The data-processing pipeline:

1. Discovers input files named dblp-ref-*.json or accepts explicit file paths.
2. Reads records incrementally instead of loading the complete dataset into memory.
3. Normalizes paper metadata according to Data Contract v1.0.0.
4. Uses a SQLite-backed index to resolve paper IDs and reference targets.
5. Produces canonical paper records and internal citation edges.
6. Writes malformed records, invalid fields and conflicting duplicate IDs to quarantine outputs.
7. Retains unresolved reference targets in a separate audit dataset.
8. Checks processing invariants and generates quality reports and a manifest.
9. Publishes staged output after successful processing.

**Main output artifacts**

| Artifact | Meaning |
|---|---|
| papers_clean.jsonl | Canonical paper/node records |
| citation_edges_internal.jsonl | Internal directed citation edges |
| reference_targets_unresolved.jsonl | Reference targets not resolved to canonical papers; audit only |
| quarantine/records.jsonl | Invalid or conflicting paper records |
| quarantine/reference_entries.jsonl | Invalid, duplicate or self-reference entries |
| reports/data_quality/quality_summary.json | Data-quality counters and invariant results |
| reports/reference_direction_evidence.json | Evidence related to citation direction |
| manifest.json | Input/output metadata, counts, sizes, checksums and processing status |
| README_HANDOFF.md | Human-readable handoff summary |

See [Data Processing Usage](docs/data/processing_usage.md) for the full CLI options and output contract.

### 4.3 Graph Construction

**Implementation:** [scripts/graph/](scripts/graph/README.md)

The graph pipeline consumes the canonical handoff through its manifest. It resolves declared input files, validates source metadata and reads JSONL with explicit Spark schemas.

The graph representation contains:

- **Nodes:** canonical paper records keyed by paper_id.
- **Edges:** internal directed citation relationships.
- **Unresolved targets:** separate audit records; they must not be converted into graph nodes or internal edges.

The graph stage validates inputs and graph invariants before publishing. It does not silently repair invalid input or infer a different citation direction.

### 4.4 Validation and Run Publishing

The graph pipeline checks:

- Source manifest status, contract version and citation direction.
- Declared input paths, byte sizes, checksums and record counts.
- JSONL encoding, schema and required fields.
- Non-empty and unique paper IDs.
- Non-empty edge endpoints.
- Duplicate directed edges and self-loops.
- Whether both endpoints of each internal edge exist in the node set.
- Whether unresolved-reference audit records satisfy the graph contract.

Each graph execution uses a unique run_id. The intended output lifecycle is:

~~~text
graph/v1/
├── _staging/
│   └── run_id=<unique-id>/
├── runs/
│   └── run_id=<unique-id>/
│       ├── nodes/
│       ├── edges/internal/
│       ├── reports/
│       └── manifest/
└── failed/
    └── run_id=<unique-id>/
        ├── reports/
        └── failure.json
~~~

A successful run is published from staging into runs only after the required validation succeeds. Failed or blocked attempts are retained under failed with diagnostic information. Published runs must not be overwritten.

See [Graph Data Contract](docs/graph/graph_data_contract.md), [Graph Storage Layout](docs/graph/graph_storage_layout.md) and [Graph Pipeline Runbook](docs/graph/graph_pipeline_runbook.md).

### 4.5 Citation Direction

The approved citation direction is:

~~~text
Paper A  ──cites──>  Paper B

citing_paper_id = Paper A
cited_paper_id  = Paper B
~~~

An edge points from the paper that makes the citation to the paper being cited.

Do not reverse this direction when calculating in-degree, out-degree or downstream ranking. The semantics are defined by the approved data and graph contracts, not by an individual analysis script.

## 5. Installation and Environment Setup

### 5.1 Prerequisites

**For repository development and pure-Python tests**

- Git.
- Python 3.11 or later.
- pip.
- Disk space for a virtual environment and test artifacts.

**For PySpark graph tests**

- The development prerequisites above.
- JDK 17 is the recommended baseline for consistency with the repository CI workflow.
- PySpark installed through requirements-spark.txt.

**For full-data processing or execution against HDFS**

- Access to the AMiner raw dataset and sufficient local/shared disk capacity.
- The required canonical processed handoff and its manifest for graph construction.
- A compatible Spark / Hadoop runtime.
- Correct Hadoop configuration and permissions for the target filesystem.
- Sufficient driver, executor and disk resources for the workload.

Python setup does not provision Hadoop services. For infrastructure setup, read the [Graph Construction Guide](docs/graph/graph_construction_guide.md) and the [Graph Pipeline Runbook](docs/graph/graph_pipeline_runbook.md).

Check the tools available in your terminal:

~~~bash
git --version
python --version
java -version
~~~

On systems where Python 3 is exposed as python3:

~~~bash
python3 --version
~~~

### 5.2 Clone the Repository

Use SSH if your GitHub account has an authorized SSH key:

~~~bash
git clone git@github.com:Dyu20705/citation-network-analytics.git
cd citation-network-analytics
~~~

Or use HTTPS:

~~~bash
git clone https://github.com/Dyu20705/citation-network-analytics.git
cd citation-network-analytics
~~~

For a private repository, the GitHub account used for cloning must have repository access.

### 5.3 Set Up Python

The recommended setup script creates a local .venv, installs lightweight test requirements and runs the available non-Spark test suite.

~~~bash
python scripts/setup_env.py
~~~

Activate the environment for subsequent commands.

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

You can also set up the virtual environment manually.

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

Other setup utility options:

~~~bash
python scripts/setup_env.py --check
python scripts/setup_env.py --skip-tests
python scripts/setup_env.py --no-venv
~~~

- **--check:** print Python, Java and package diagnostics without installing dependencies.
- **--skip-tests:** install dependencies but do not run pytest.
- **--no-venv:** install into the current Python interpreter rather than creating .venv.

### 5.4 Enable PySpark Tests

Install the Spark test dependency group:

~~~bash
python scripts/setup_env.py --with-spark
~~~

Or install it manually in the active virtual environment:

~~~bash
python -m pip install -r requirements-spark.txt
~~~

Verify the runtime:

~~~bash
java -version
python -c "import pyspark; print(pyspark.__version__)"
~~~

Use the repository's requirements file rather than installing an arbitrary PySpark version. The Python package, Java runtime and any separately installed Spark/Hadoop distribution must be compatible with one another.

This step prepares the local PySpark test environment. It does not provision a multi-node Spark or Hadoop cluster.

### 5.5 Verify the Environment

Run the environment diagnostics:

~~~bash
python scripts/setup_env.py --check
~~~

Run the lightweight tests:

~~~bash
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py
~~~

If Java and PySpark are configured, run the Spark-related tests too:

~~~bash
python -m pytest -v \
  tests/graph/test_validation.py \
  tests/graph/test_stats.py \
  tests/graph/test_pipeline_integration.py
~~~

A successful local test run verifies the tested code paths in that environment. It does not certify full-dataset performance or production cluster behavior.

## 6. Running the Pipeline

> **Warning:** Full-data commands are operational examples. Verify actual input paths and target locations before execution. Do not overwrite an existing canonical handoff or published graph run.

### 6.1 Obtain and Verify the Dataset

The raw dataset is not stored in this Git repository. Its source URL, archive checksum and provenance are recorded in [Dataset Provenance](docs/data/provenance.md) and [data/manifests/](data/manifests/).

Create a local raw-data directory:

~~~bash
mkdir -p data/raw
~~~

The recorded source URL is:

[AMiner DBLP-Citation-network V10 archive](https://lfs.aminer.cn/lab-datasets/citation/dblp.v10.zip)

Check the dataset's source and usage terms before downloading or redistributing it. After downloading, verify the archive checksum against the repository manifest:

~~~bash
sha256sum data/raw/dblp.v10.zip
cat data/manifests/aminer_dblp_v10.sha256
~~~

On Windows PowerShell:

~~~powershell
Get-FileHash data/raw/dblp.v10.zip -Algorithm SHA256
~~~

Inspect and extract the archive:

~~~bash
unzip -l data/raw/dblp.v10.zip
mkdir -p data/raw/dblp.v10
unzip -q data/raw/dblp.v10.zip -d data/raw/dblp.v10
~~~

Locate the actual JSONL files:

~~~bash
find data/raw -type f -name 'dblp-ref-*.json' -print
~~~

The extracted directory structure may vary. Use the directory that contains the dblp-ref-*.json files as the processor input. Do not assume that the extraction path is identical on every machine.

### 6.2 Run Data Processing

The following example assumes the input files are under data/raw/dblp.v10/dblp-ref/. Replace this path if your extraction layout differs.

Choose a **new output directory**. Do not reuse the canonical v2 directory for exploratory processing.

~~~bash
python scripts/prepare_graph_data.py \
  --input-dir data/raw/dblp.v10/dblp-ref \
  --output-dir data/processed/aminer_dblp_v10/<new-run-directory> \
  --contract-direction paper_to_ref \
  --data-contract-version 1.0.0
~~~

The output directory placeholder must be replaced with a valid directory name that does not already contain data.

Important command-line options:

| Option | Purpose |
|---|---|
| --input-dir | Directory containing dblp-ref-*.json files |
| --input-files | Explicit list of input JSONL files; takes precedence over --input-dir |
| --output-dir | Target output directory; required |
| --overwrite | Explicitly permits replacing a non-empty output directory; avoid for canonical data |
| --progress-interval | Log progress every N physical lines; default is 100,000 |
| --temp-dir | Directory for the temporary SQLite index |
| --contract-direction paper_to_ref | Select the approved direction for citing_paper_id → cited_paper_id |
| --data-contract-version 1.0.0 | Record the approved contract version in the output manifest |

When the processor finishes, inspect its manifest and quality summary. Confirm that processing_status is SUCCESS, the contract version is correct, the citation direction is RESOLVED and all required invariants pass.

Full CLI details are in [docs/data/processing_usage.md](docs/data/processing_usage.md).

### 6.3 Run Graph Construction

Graph construction requires a canonical processed handoff. The documented canonical handoff is described in [reports/data/second_run_readiness.md](reports/data/second_run_readiness.md). Its files are runtime data and are not committed to Git.

Before running:

1. Confirm the canonical handoff is available on the machine or mounted storage.
2. Verify its manifest and file checksums.
3. Confirm the Data Contract version and resolved citation direction.
4. Configure Spark, Hadoop and HDFS according to your target environment.
5. Choose a graph output root separate from the input root.

The following command is based on the repository's graph runbook. It assumes that the source handoff is locally available and the graph output root resolves to HDFS.

~~~bash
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

This command assumes that HDFS is already configured and available. It does not start NameNode, DataNode, ResourceManager or NodeManager services.

For environment-specific setup and a full execution walkthrough, follow the [Graph Construction Guide](docs/graph/graph_construction_guide.md) and [Graph Pipeline Runbook](docs/graph/graph_pipeline_runbook.md).

### 6.4 Inspect a Published Run

After a successful run, inspect the exact run path:

~~~bash
RUN="$GRAPH/runs/run_id=$RUN_ID"

hdfs dfs -ls "$RUN"
hdfs dfs -cat "$RUN/reports/input_validation.json"
hdfs dfs -cat "$RUN/reports/graph_validation.json"
hdfs dfs -cat "$RUN/reports/graph_stats.json"
hdfs dfs -cat "$RUN/manifest/graph_manifest.json"
~~~

The exact report layout is described in [Graph Storage Layout](docs/graph/graph_storage_layout.md).

For an unsuccessful run, inspect its diagnostics under the corresponding failed/run_id directory. Do not assume that a diagnostic manifest in failed means the graph was successfully published.

The graph CLI documents these exit-code meanings:

| Exit code | Meaning |
|---:|---|
| 0 | Successful publish |
| 1 | Execution error |
| 2 | Structural validation failure |
| 3 | Blocked run or run-ID conflict |

Generate a new run ID for a retry. Preserve the failed run and its diagnostics for investigation.

### 6.5 Run Tests

**Lightweight Python tests**

~~~bash
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py
~~~

**PySpark graph tests**

~~~bash
python -m pytest -v \
  tests/graph/test_validation.py \
  tests/graph/test_stats.py \
  tests/graph/test_pipeline_integration.py
~~~

**All tests**, when all required dependencies are installed:

~~~bash
python -m pytest -v
~~~

The GitHub Actions workflow runs Python and PySpark test jobs using synthetic fixtures. It does not run the full AMiner dataset or validate the current AWS cluster.

## 7. Repository Contents

The root README gives a high-level map. Each directory README describes its local responsibility and current contents.

| Path | Responsibility |
|---|---|
| [.github/](.github/README.md) | GitHub collaboration templates and automation |
| [data/](data/README.md) | Dataset manifests, checksums and storage conventions |
| [docs/](docs/README.md) | Technical specifications, operating guides and documentation navigation |
| [reports/](reports/README.md) | Decision records, audits, validation evidence and execution reports |
| [results/](results/README.md) | Runtime-generated results and demo artifacts |
| [scripts/](scripts/README.md) | Python CLI and implemented processing / graph modules |
| [src/](src/README.md) | Reserved for future application or Hadoop implementation |
| [tests/](tests/README.md) | Unit tests, graph tests and synthetic fixtures |

Important root files:

| File | Purpose |
|---|---|
| README.md | Project overview and onboarding entry point |
| CONTRIBUTING.md | Branch, commit, test and pull-request workflow |
| AGENTS.md | Repository rules, source of truth and constraints for contributors / coding agents |
| requirements-test.txt | Lightweight Python test dependencies |
| requirements-spark.txt | PySpark test dependency group |
| pom.xml | Currently empty; Java/Maven implementation has not been initialized |
| .gitignore | Excludes raw/processed datasets, environments and generated outputs |

### Code entry points

| Component | Entry point / location |
|---|---|
| Data processing CLI | scripts/prepare_graph_data.py |
| Data processing implementation | scripts/aminer_v10/ |
| Graph processing CLI | python -m scripts.graph.pipeline |
| Graph implementation | scripts/graph/ |
| Environment setup | scripts/setup_env.py |
| Python preprocessing tests | tests/test_prepare_graph_data.py |
| Graph tests | tests/graph/ |
| CI workflow | .github/workflows/ci.yml |

For deeper file-by-file descriptions, follow the README in each directory.

## 8. Troubleshooting

Start with environment diagnostics before changing dependencies or configuration:

~~~bash
python --version
python scripts/setup_env.py --check
git status --short
~~~

For Spark/Hadoop issues, also capture:

~~~bash
java -version
python -c "import pyspark; print(pyspark.__version__)"
hdfs getconf -confKey fs.defaultFS
hdfs dfs -ls /
~~~

### 8.1 Python version is too old

**Symptoms:** setup exits with a message that Python 3.11+ is required, or a virtual environment uses an unexpected interpreter.

**Check:**

~~~bash
python --version
python3 --version
~~~

**Resolution:** install/use Python 3.11 or later and recreate the virtual environment with the intended interpreter. For example:

~~~bash
python3.11 -m venv .venv
~~~

On Windows, use the Python launcher:

~~~powershell
py -0p
py -3.11 -m venv .venv
~~~

Make sure subsequent pip and pytest commands use the Python executable inside that environment.

### 8.2 pip installs packages into the wrong environment

**Symptoms:** installation reports success but Python cannot import pytest, yaml or pyspark.

**Check:**

~~~bash
which python
python -m pip --version
python -m pip show pytest PyYAML pyspark
~~~

On Windows:

~~~powershell
Get-Command python
python -m pip --version
~~~

**Resolution:** activate the intended .venv and use python -m pip instead of an unrelated global pip command. If the environment is inconsistent, recreate .venv and install from the repository requirement file.

### 8.3 PowerShell cannot activate .venv

**Symptoms:** PowerShell reports that script execution is disabled when running the activation script.

**Resolution:** allow script execution only for the current PowerShell process:

~~~powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
~~~

Alternatively, avoid activation and invoke the environment interpreter directly:

~~~powershell
.\.venv\Scripts\python.exe -m pytest -v
~~~

### 8.4 Java is not found

**Symptoms:** java is not recognized, setup reports Java is missing, or PySpark cannot start its JVM gateway.

**Check:**

~~~bash
which java
echo "$JAVA_HOME"
java -version
~~~

**Resolution:**
- Install a JDK supported by the Spark runtime being used.
- Set JAVA_HOME to the JDK installation directory.
- Ensure the JDK bin directory is on PATH.
- Open a new terminal after changing system environment variables.
- Re-run java -version and the repository environment check.

On Windows, use where.exe java and verify JAVA_HOME in the same shell that runs Python.

### 8.5 PySpark cannot import or start

**Symptoms:** ModuleNotFoundError for pyspark, or Spark fails while creating its Java gateway / SparkSession.

**Check:**

~~~bash
python -c "import sys; print(sys.executable)"
python -c "import pyspark; print(pyspark.__version__)"
java -version
python scripts/setup_env.py --check
~~~

**Resolution:**
1. Confirm the active Python environment is the one where requirements-spark.txt was installed.
2. Install the repository's Spark test requirements.
3. Confirm Java is available to that same shell.
4. Check that the PySpark package and Java/Spark runtime are compatible.
5. Re-run one small Spark test before attempting a full graph run.

Do not fix an environment mismatch by randomly upgrading Spark, PySpark or Java independently. Keep the tested runtime combination explicit.

### 8.6 hdfs or Hadoop commands are not found

**Symptoms:** hdfs: command not found, start-dfs.sh is missing, or the graph pipeline cannot resolve the target filesystem.

**Cause:** Hadoop command-line binaries are not installed or Hadoop environment variables are not configured. Installing Python requirements does not install Hadoop.

**Check:**

~~~bash
which hdfs
echo "$HADOOP_HOME"
echo "$HADOOP_CONF_DIR"
hdfs version
~~~

**Resolution:**
- Install/configure the Hadoop distribution required by the target environment.
- Set HADOOP_HOME to the Hadoop installation directory.
- Add Hadoop bin and sbin directories to PATH where appropriate.
- Set HADOOP_CONF_DIR to the directory containing the cluster configuration.
- Verify the configured filesystem URI using hdfs getconf -confKey fs.defaultFS.

For environment-specific instructions, use [Graph Construction Guide](docs/graph/graph_construction_guide.md). Do not assume a local pseudo-distributed setup is equivalent to the AWS cluster.

### 8.7 HDFS is in safe mode or output is not writable

**Symptoms:** HDFS rejects writes, reports safe mode, permission denied or a missing output path.

**Check:**

~~~bash
hdfs dfsadmin -safemode get
hdfs dfs -ls /
hdfs dfs -ls <parent-output-directory>
hdfs dfs -test -w <parent-output-directory>
~~~

**Resolution:**
- Confirm the required NameNode/DataNode services are running.
- Confirm the cluster has left safe mode before attempting a write.
- Confirm the effective user has permission on the destination directory.
- Ask the cluster administrator to resolve storage or permission issues where needed.

Do not disable safe mode or recursively change HDFS permissions as a blind workaround. Do not delete an existing graph output directory to force a retry.

### 8.8 Source manifest or checksum validation fails

**Symptoms:** graph preflight reports a missing input, checksum mismatch, byte-size mismatch, record-count mismatch or unsupported contract status.

**Check:**
- Confirm the path passed to --source-manifest exists and is readable.
- Open the manifest and inspect its declared output_files.
- Confirm every declared file exists at its manifest-resolved location.
- Recompute SHA-256 and compare the actual file bytes to the manifest.
- Confirm data_contract_version is 1.0.0, processing_status is SUCCESS and reference_direction_status is RESOLVED.

**Resolution:** restore or transfer the exact canonical handoff and verify it again. Do not edit a manifest to hide a mismatch, rename files to satisfy a preflight check, or use an exploratory output as canonical without approval. See [Data Contract](docs/data/data-contract-v1.md) and [Graph Construction Guide](docs/graph/graph_construction_guide.md).

### 8.9 Citation direction is UNRESOLVED

**Symptoms:** the processing output contains unoriented reference pairs or its manifest does not declare the approved directed convention.

**Cause:** the processor was run without the approved direction option, or it was not given the approved contract version.

**Resolution:** after verifying the approved contract, run processing into a **new output directory** with:

~~~bash
--contract-direction paper_to_ref --data-contract-version 1.0.0
~~~

Do not rename unoriented pairs into directed edges or guess the direction from field names. The canonical convention is citing_paper_id → cited_paper_id.

### 8.10 Graph run is BLOCKED or FAILED

**Symptoms:** the pipeline exits non-zero or places diagnostics under the failed run directory.

**Resolution:**
1. Record the run ID and command used.
2. Inspect failure.json and the input_validation / graph_validation reports available for that run.
3. Determine whether the issue is a source-manifest blocker, schema/invariant violation, filesystem failure or execution error.
4. Fix the underlying issue at the responsible upstream or infrastructure layer.
5. Generate a new run ID and retry without deleting the failed run.

A diagnostic manifest under failed does not mean a valid graph was published. See the run lifecycle in [Graph Storage Layout](docs/graph/graph_storage_layout.md).

### 8.11 Output directory or run ID already exists

**Symptoms:** processing refuses to overwrite a non-empty output directory, or graph run creation reports a conflict.

**Resolution:**
- Choose a new versioned processing output path for a new data-processing run.
- Generate a new graph run ID for each graph execution.
- Preserve previous successful and failed runs for traceability.

Do not use --overwrite on canonical data as a routine retry mechanism. Do not reuse an existing published graph run ID.

### 8.12 Full-data run is slow or runs out of memory

**Symptoms:** processing is unusually slow, the operating system kills the process, or Spark executors/driver fail due to resource pressure.

**Check:**
- Available RAM and disk space.
- Free space where the SQLite index and staging data are written.
- Spark driver/executor logs and configured memory.
- Input/output location and filesystem throughput.
- Whether code accidentally collects large distributed datasets to the driver.

**Resolution:**
- Keep the data-engineering stage streaming; do not load the entire dataset into a Python list or DataFrame on the driver.
- Keep Spark operations distributed and avoid collect() on full nodes or edges.
- Check disk capacity for temporary SQLite files, staging outputs and published parts.
- Adjust Spark parallelism and memory according to the actual machine/cluster capacity and measured workload.
- Start with synthetic fixtures or a controlled sample before rerunning a full dataset.

Do not assume that a successful small fixture run predicts full-dataset resource requirements.

### 8.13 Tests pass locally but fail in GitHub Actions

**Symptoms:** local tests pass but the CI job fails or reports a different environment.

**Check:** open the failing job in the repository Actions tab and compare Python, Java, dependency versions, command and test report.

**Resolution:** reproduce the CI dependency group locally, run the failing test module, and inspect the complete traceback. CI uses synthetic data and a managed runner; it is not intended to mirror the AWS cluster exactly.

### 8.14 Running from Windows or WSL causes path problems

**Symptoms:** a path exists in Windows but cannot be read from WSL, or HDFS / Spark receives a path in the wrong filesystem namespace.

**Resolution:**
- Keep commands and paths in the shell environment where the process executes.
- From WSL, use Linux paths such as /home/... or /mnt/c/... .
- Do not pass a Windows drive path directly to a Linux process.
- Distinguish a local file URI from an HDFS URI.
- Confirm the actual input path and the filesystem URI before starting a graph run.

### When reporting a new issue

Include the operating system, Python version, Java version, PySpark version (if relevant), exact command, complete error message, run ID, relevant manifest/report and whether the failure is reproducible. Remove credentials, access tokens and private infrastructure details before posting logs.

## 9. Data Management and Reproducibility

### Git versus runtime data

The repository tracks source code, small manifests, checksums, documentation, reports and synthetic test fixtures. It must not track large raw or processed datasets.

| Data | Intended location | Git policy |
|---|---|---|
| Raw archive and extracted JSONL | data/raw/ | Ignore |
| Intermediate processing data | data/interim/ | Ignore |
| Canonical processed datasets | data/processed/ | Ignore |
| Dataset manifests and checksums | data/manifests/ | Track |
| Synthetic test fixtures | tests/fixtures/ | Track |
| Generated demo outputs | results/generated/ | Ignore |

Review [.gitignore](.gitignore) and [data/README.md](data/README.md) before adding data artifacts.

### Reproducibility requirements

For a data-processing output, preserve its input identity, contract version, processing status, record counts, byte sizes and checksums.

For a graph run, preserve the run ID, source manifest identity, code revision, contract version, validation reports and output manifest.

Do not silently discard malformed records, duplicate conflicts, unresolved references or graph invariant violations. Follow the quarantine, audit and blocking rules in the approved contracts.

### Dataset usage

The dataset provenance document records the AMiner source, raw archive metadata and a research-purpose usage note. Check AMiner's current terms before redistributing the archive or derived data. Do not publish a mirror of the raw dataset without authorization.

## 10. Current Implementation Status

This table describes the implementation represented in the repository and its tracked reports. It is not a live status check of EC2, HDFS or an external Airflow installation.

| Workstream | Repository status |
|---|---|
| Dataset provenance | Manifest and SHA-256 for the raw archive are tracked |
| Canonical data contract | Data Contract v1.0.0 is recorded as approved |
| Data engineering | Streaming parser, normalizer, SQLite index, quality reports and quarantine are implemented |
| Canonical processed handoff | Reports record the v1.0.0 handoff as completed; large files remain outside Git |
| Graph construction | PySpark preflight, graph validation, materialization, run management and graph statistics are implemented |
| Graph tests | Synthetic fixtures, unit tests and local Spark integration tests exist |
| Hadoop MapReduce analytics | No MapReduce implementation is currently present in the source tree |
| Degree / PageRank / ranking / community detection | Not implemented in the current modules |
| Technology evolution / trend analysis | Not implemented in the current modules |
| Airflow orchestration | No Airflow DAG is currently committed in this repository |
| Java application | src/ contains only a placeholder; pom.xml is empty pending an architecture decision |

For evidence and context, read [Data Handoff Readiness](reports/data/second_run_readiness.md), [Graph Construction Report](reports/graph/cg_epic_report.md) and [Spark Execution Report](reports/graph/spark_execution_report.md).

## 11. Contributing

Contributions should be tied to an approved GitHub Issue with a clear scope and acceptance criteria.

Typical workflow:

1. Read the assigned Issue and the relevant documentation / contracts.
2. Update your local main branch.
3. Create a dedicated feature, fix, test or documentation branch.
4. Make a scoped change and add/update tests where needed.
5. Run the relevant test group and record the actual result.
6. Open a Pull Request to main using the repository template.
7. Link the Issue and respond to review feedback.

Example:

~~~bash
git switch main
git pull --ff-only origin main
git switch -c docs/update-pipeline-guide
~~~

Commit messages follow Conventional Commits, for example:

~~~text
docs(graph): clarify graph run recovery
fix(data): preserve null author metadata
test(graph): add dangling endpoint fixture
~~~

### Contribution rules

- Do not commit directly to main.
- Do not include raw datasets, generated large outputs, credentials, SSH keys or local environments.
- Do not change approved data or graph contracts without Project Lead approval.
- Preserve citation direction: citing_paper_id → cited_paper_id.
- Do not silently drop or repair malformed records to make a validation pass.
- Do not claim tests pass unless they were actually run after the final change.
- Keep PRs reviewable and update documentation when behavior or interfaces change.

Read the complete [CONTRIBUTING.md](CONTRIBUTING.md) before opening a PR. The [AGENTS.md](AGENTS.md) file contains additional repository constraints and source-of-truth rules.

## 12. Documentation and Further Reading

The [Documentation Hub](docs/README.md) is the detailed navigation index. Use it to follow the project from dataset understanding to contracts, processing, graph construction, operations and evidence.

Recommended first reads:

1. [Dataset Provenance](docs/data/provenance.md) — what dataset is used and what is actually known about the downloaded archive.
2. [Data Contract v1.0.0](docs/data/data-contract-v1.md) — the authoritative paper schema, null semantics, quarantine and citation direction.
3. [Data Processing Usage](docs/data/processing_usage.md) — how raw records become canonical outputs.
4. [Graph Data Contract](docs/graph/graph_data_contract.md) — the node/edge interface and validation invariants.
5. [Graph Storage Layout](docs/graph/graph_storage_layout.md) — where staging, successful and failed graph runs live.
6. [Graph Pipeline Runbook](docs/graph/graph_pipeline_runbook.md) — how to run, inspect and reproduce graph materialization.

Additional team and implementation references:

- [Directory README index](docs/README.md#repository-navigation) — purpose and status of each documented area.
- [Folder-level README files](data/README.md) and sibling directory README files — what each repository folder contains.
- [Reports index](reports/README.md) — execution evidence, audits and decision records.
- [Contributing Guide](CONTRIBUTING.md) — collaboration and pull-request rules.

---

**Project:** Citation Network Analytics  
**Dataset:** AMiner DBLP-Citation-network V10  
**Canonical Data Contract:** v1.0.0  
**Primary graph semantics:** citing_paper_id → cited_paper_id
