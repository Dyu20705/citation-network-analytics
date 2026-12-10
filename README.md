# Citation Network Analytics

> **A reproducible data engineering and graph construction pipeline for scholarly citation networks.**

Citation Network Analytics xử lý bộ dữ liệu **AMiner DBLP-Citation-network V10**, chuẩn hóa metadata bài báo và quan hệ trích dẫn thành dữ liệu canonical, sau đó xây dựng directed citation graph bằng **PySpark + Hadoop FileSystem/HDFS**.

Mục tiêu là tạo ra graph data có **schema rõ ràng, provenance, validation và khả năng tái lập**. Downstream hiện có graph analytics và [publication-year evolution/dashboard](docs/evolution/dashboard_guide.md). Kết quả kiểm chứng local và phần HDFS/YARN chưa xác minh được ghi riêng trong báo cáo từng module.

[Documentation Hub](docs/README.md) · [Getting Started](docs/getting-started.md) · [Troubleshooting](docs/troubleshooting.md) · [Contributing](CONTRIBUTING.md)

---

## Table of Contents

- [30-Second Overview](#30-second-overview)
- [How It Works](#how-it-works)
- [Quick Start](#quick-start)
- [What's Inside](#whats-inside)
- [Implementation Status](#implementation-status)
- [Contributing](#contributing)
- [Documentation](#documentation)
- [Data and Reproducibility](#data-and-reproducibility)

## 30-Second Overview

| Question | Answer |
|---|---|
| **Problem domain** | Scholarly paper citation networks |
| **Dataset** | AMiner DBLP-Citation-network V10 |
| **Input** | Raw paper metadata and reference lists in JSONL |
| **Processing** | Python streaming pipeline + SQLite-backed index |
| **Graph layer** | PySpark validation and Hadoop FileSystem / HDFS materialization |
| **Output** | Canonical paper records, directed citation edges, graph runs, manifests and validation reports |
| **Current boundary** | Data engineering, graph construction, graph analytics and evolution/dashboard modules; deployment verification is run-specific |

**The pipeline in one picture**

~~~text
AMiner V10 raw JSONL
        |
        v
Python streaming parser + normalizer
        |
        v
SQLite-backed reference resolution
        |
        v
Canonical JSONL (Data Contract v1.0.0)
        |
        v
PySpark preflight + graph validation
        |
        v
Hadoop FileSystem / HDFS graph materialization
        |
        v
Immutable run + manifest + reports
        |
        v
Graph analytics → Evolution tables / dashboard
~~~

**Graph semantics:** an edge points from the paper that makes a citation to the paper being cited.

~~~text
citing_paper_id  ─────>  cited_paper_id
       Paper A               Paper B
~~~

## How It Works

The implementation has two main processing stages.

### 1. Data Engineering

Entry point: `scripts/prepare_graph_data.py`

- Reads AMiner JSONL incrementally; it does not load the complete dataset into memory.
- Normalizes paper metadata according to Data Contract v1.0.0.
- Uses SQLite as a disk-backed index for paper/reference lookup.
- Produces canonical paper records and internal citation edges.
- Preserves malformed records, conflicting duplicates and invalid reference entries in quarantine outputs.
- Keeps unresolved reference targets in a separate audit dataset.
- Writes data-quality reports, checksums, record counts and a manifest.

### 2. Graph Construction

Entry point: `python -m scripts.graph.pipeline`

- Resolves input files from the canonical handoff manifest.
- Verifies input identity, byte sizes, SHA-256 checksums, counts, schema and encoding.
- Uses explicit Spark schemas to read nodes and edges.
- Validates unique nodes, valid endpoints, duplicate edges, self-loops and graph invariants.
- Writes graph outputs and reports through a staging → published / failed run lifecycle.
- Assigns a unique run ID and preserves diagnostics for unsuccessful executions.

The authoritative specifications are [Data Contract v1.0.0](docs/data/data-contract-v1.md), [Graph Data Contract](docs/graph/graph_data_contract.md) and [Graph Storage Layout](docs/graph/graph_storage_layout.md).

## Quick Start

This quick start prepares the Python development environment and runs lightweight tests. It does **not** install Hadoop, HDFS, Spark services or Airflow.

**Requirements:** Git and Python 3.11+.

~~~bash
git clone git@github.com:Dyu20705/citation-network-analytics.git
cd citation-network-analytics

python scripts/setup_env.py
~~~

Activate the environment:

**Linux / macOS / WSL**

~~~bash
source .venv/bin/activate
~~~

**Windows PowerShell**

~~~powershell
.\.venv\Scripts\Activate.ps1
~~~

Run the lightweight test group:

~~~bash
python -m pytest -v \
  tests/test_prepare_graph_data.py \
  tests/graph/test_run_manager.py \
  tests/graph/test_preview.py
~~~

For local Spark tests, install the repository's PySpark dependency group and configure Java:

~~~bash
python scripts/setup_env.py --with-spark
java -version
python -c "import pyspark; print(pyspark.__version__)"
~~~

For full installation, dataset preparation, data processing and HDFS graph execution, follow [Getting Started](docs/getting-started.md). For errors, see the [Troubleshooting Guide](docs/troubleshooting.md).

## What's Inside

| Path | Responsibility |
|---|---|
| [`.github/`](.github/CONFIGURATION.md) | GitHub Actions, PR template and repository automation |
| [`data/`](data/README.md) | Dataset metadata, provenance, manifests and checksums |
| [`docs/`](docs/README.md) | Documentation hub, contracts, setup guides and runbooks |
| [`reports/`](reports/README.md) | Data / graph decisions, audits and execution evidence |
| [`results/`](results/README.md) | Curated cloud execution snapshots and gitignored runtime output area (`results/generated/`) |
| [`scripts/`](scripts/README.md) | Python CLI and data / graph / analytics / evolution implementations |
| [`tests/`](tests/README.md) | Unit tests, graph tests and synthetic fixtures |

Key files:

| File | Purpose |
|---|---|
| `README.md` | 30-second introduction and project entry point |
| `CONTRIBUTING.md` | Branch, commit, testing and PR workflow |
| `AGENTS.md` | Engineering constraints and source-of-truth rules |
| `requirements-test.txt` | Lightweight Python test dependencies |
| `requirements-spark.txt` | PySpark test dependency group |
| `.gitignore` | Excludes runtime datasets, environments and generated outputs |

Every major directory contains a local README describing its responsibility and current state.

## Implementation Status

This table describes the code and reports tracked in this repository. It is **not** a live status check of EC2, HDFS or an external Airflow installation.

| Workstream | Status |
|---|---|
| Dataset provenance | Manifest and SHA-256 for the raw archive are tracked |
| Canonical data contract | Data Contract v1.0.0 is recorded as approved |
| Data engineering | Streaming parser, normalizer, SQLite index, quality reports and quarantine are implemented |
| Canonical processed handoff | Reports record the v1.0.0 handoff as completed; large data files remain outside Git |
| Graph construction | PySpark preflight, validation, materialization, run management and graph statistics are implemented |
| Automated tests | Python and PySpark test suites and synthetic fixtures are present |
| Hadoop MapReduce / Java application | Retired by [ADR-0001](docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md); the Hadoop ecosystem layer standardizes on HDFS + YARN + Apache Spark (`pom.xml` and `src/` removed) |
| Degree / PageRank / ranking / community detection | `scripts/analytics/` implements degree, PageRank and optional P1 labels; [schema and runbook](docs/graph/graph_analytics_schema.md) |
| Technology evolution / trend analysis | PySpark cohort/term/topic tables and Python dashboard; see [run guide](docs/evolution/dashboard_guide.md) and [verification limits](reports/evolution/limitations.md) |
| Airflow orchestration | No Airflow DAG is committed in this repository |

A previous full-dataset graph execution report records **3,079,007 nodes** and **25,166,994 internal edges** in a WSL/Spark/HDFS test environment. Treat this as historical execution evidence, not proof that the current AWS environment has been validated. See the [Spark Execution Report](reports/graph/spark_execution_report.md).

## Contributing

Contributions should be tied to an assigned GitHub Issue with explicit scope and acceptance criteria.

~~~bash
git switch main
git pull --ff-only origin main
git switch -c feat/short-description
~~~

Run the relevant tests, keep changes scoped, preserve approved contracts and open a Pull Request to `main`. Use the repository [PR template](.github/pull_request_template.md) and report only test commands/results that were actually observed.

Read the complete [Contributing Guide](CONTRIBUTING.md) before opening a PR.

## Documentation

Use the [Documentation Hub](docs/README.md) to navigate by topic or by the question you need to answer.

| I want to understand... | Start here |
|---|---|
| Dataset source and archive evidence | [Dataset Provenance](docs/data/provenance.md) |
| Canonical paper schema and citation semantics | [Data Contract v1.0.0](docs/data/data-contract-v1.md) |
| Raw-to-canonical processing | [Processing Usage](docs/data/processing_usage.md) |
| Graph nodes, edges and invariants | [Graph Data Contract](docs/graph/graph_data_contract.md) |
| HDFS layout and run lifecycle | [Graph Storage Layout](docs/graph/graph_storage_layout.md) |
| How to run and reproduce graph materialization | [Graph Pipeline Runbook](docs/graph/graph_pipeline_runbook.md) |
| Installation and end-to-end walkthrough | [Getting Started](docs/getting-started.md) |
| Common environment and execution failures | [Troubleshooting](docs/troubleshooting.md) |
| What has actually been verified | [Reports Index](reports/README.md) |

## Data and Reproducibility

Raw archives, extracted JSONL, processed datasets, credentials, SSH keys, local environments and generated runtime outputs must not be committed to Git.

The repository tracks code, documentation, small manifests, checksums, reports and synthetic test fixtures. For every processing or graph run, preserve the source manifest, contract version, checksums, counts, code revision, run ID and validation reports required by the corresponding contract.

Check [data/README.md](data/README.md), [Data Contract v1.0.0](docs/data/data-contract-v1.md) and [Graph Storage Layout](docs/graph/graph_storage_layout.md) before adding or transferring data.

---

**Dataset:** AMiner DBLP-Citation-network V10 · **Data Contract:** v1.0.0 · **Citation direction:** citing_paper_id → cited_paper_id
