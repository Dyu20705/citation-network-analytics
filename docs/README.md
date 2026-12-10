# Project Documentation

[← Project README](../README.md) · [Getting Started](getting-started.md) · [Troubleshooting](troubleshooting.md)

This directory is the technical documentation hub for **Citation Network Analytics**.

The root [README](../README.md) is the landing page: it gives the project overview, architecture at a glance, quick start, repository map and current implementation boundary. Use this hub when you need the detailed data model, implementation procedure, operational runbook or execution evidence.

> **Reading principle:** understand the dataset and approved contract first; inspect the implementation and tests second; follow the runbook third; use reports to establish what actually happened in a particular execution.

## 30-Second Summary

The project processes AMiner DBLP-Citation-network V10. A Python streaming pipeline normalizes paper records and references into canonical JSONL under Data Contract v1.0.0. A PySpark graph pipeline validates the manifest, schema and graph invariants, then materializes a directed citation graph on Hadoop-compatible storage / HDFS.

The repository contains data engineering, graph construction, graph analytics and
[evolution/dashboard](evolution/dashboard_guide.md) modules. Execution evidence and
cluster verification are recorded separately; see [evolution limits](../reports/evolution/limitations.md).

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
Hadoop FileSystem / HDFS graph materialization
    |
    v
Run manifest + reports
    |
    v
Graph analytics → Evolution tables / dashboard
~~~

Approved edge direction:

~~~text
citing_paper_id  →  cited_paper_id
~~~

## Start Here: Choose a Reading Path

| I want to... | Read in this order |
|---|---|
| Understand the project quickly | [Root README](../README.md) |
| Set up a local development environment | [Getting Started](getting-started.md) → [Troubleshooting](troubleshooting.md) |
| Onboard the five-member shared EC2 environment and run the cloud pipeline | [Shared EC2 Environment](cloud/shared-ec2-development-environment.md) → [Five-Member Pipeline Runbook](cloud/five-member-pipeline-runbook.md) → [EC2 Operations](cloud/ec2-operations-runbook.md) |
| Run tests or prepare a local Spark environment | [Getting Started](getting-started.md#4-set-up-the-python-environment) |
| Understand the source dataset | [Dataset Provenance](data/provenance.md) → [Data Contract](data/data-contract-v1.md) |
| Understand what a paper / citation record means | [Data Contract](data/data-contract-v1.md) → [Graph Data Contract](graph/graph_data_contract.md) |
| Understand raw-to-canonical processing | [Processing Usage](data/processing_usage.md) → [Data Contract](data/data-contract-v1.md) |
| Implement or review data processing | [Data Contract](data/data-contract-v1.md) → [Processing Usage](data/processing_usage.md) → [Data reports](../reports/data/README.md) |
| Understand the graph representation | [Graph Data Contract](graph/graph_data_contract.md) → [Graph Statistics](graph/graph_statistics_definitions.md) |
| Implement or review graph construction | [Graph Construction Guide](graph/graph_construction_guide.md) → [Graph Storage Layout](graph/graph_storage_layout.md) |
| Run or reproduce the Spark graph pipeline | [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md) → [Input Validation Report](graph/input_validation_report.md) → [Spark Execution Report](../reports/graph/spark_execution_report.md) |
| Run downstream graph analytics | [Graph Data Contract](graph/graph_data_contract.md) → [Analytics schema and runbook](graph/graph_analytics_schema.md) |
| Debug a local / Spark / HDFS failure | [Troubleshooting Guide](troubleshooting.md) |
| Understand what has actually been verified | [Data reports](../reports/data/README.md) → [Graph reports](../reports/graph/README.md) |
| Run publication-year analytics and dashboard | [Evolution guide](evolution/dashboard_guide.md) → [Output schema](evolution/evolution_schema.md) → [Methodology](../reports/evolution/methodology.md) |
| Review the retired MapReduce handoff proposal | [Historical handoff note](graph/graph_handoff_to_mapreduce.md) (reference only; not an active runbook) |
| Contribute code or documentation | [CONTRIBUTING.md](../CONTRIBUTING.md) → [AGENTS.md](../AGENTS.md) |

## Documentation by Domain

### 1. Onboarding and Operations

| Document | What it answers | Use |
|---|---|---|
| [getting-started.md](getting-started.md) | How do I clone the repository, set up Python / PySpark, run tests, verify the dataset and execute the available pipelines? | Installation and end-to-end usage walkthrough |
| [troubleshooting.md](troubleshooting.md) | How do I diagnose Python, Java, PySpark, Hadoop/HDFS, manifest, graph-run, resource and Windows/WSL failures? | Troubleshooting and recovery reference |
| [cloud/shared-ec2-development-environment.md](cloud/shared-ec2-development-environment.md) | How do the five IAM/Linux users connect to the shared EC2 host and access its preconfigured services? | Shared cloud environment and developer onboarding |
| [cloud/five-member-pipeline-runbook.md](cloud/five-member-pipeline-runbook.md) | How do Bảo, Hiếu, Tuân, Phong and Duy hand off manifests and run each implemented pipeline stage on EC2/HDFS/YARN? | **End-to-end cloud pipeline runbook** |
| [cloud/ec2-operations-runbook.md](cloud/ec2-operations-runbook.md) | How are platform services monitored, recovered and deployed safely? | EC2 operations and recovery |

### 2. Dataset and Data Engineering

These documents explain where the data comes from, how it is represented, and how the canonical handoff is produced.

| Document | What it answers | Authority / use |
|---|---|---|
| [provenance.md](data/provenance.md) | Which dataset and archive are used? What source, download metadata and checksum are recorded? What is still unknown? | Dataset provenance record |
| [data-contract-v1.md](data/data-contract-v1.md) | What is a canonical paper record? What do null / missing values mean? How are malformed records and references handled? What is citation direction? | **Authoritative Data Contract v1.0.0** |
| [processing_usage.md](data/processing_usage.md) | How do I invoke the parser? What CLI options and output files does it produce? | Data processor CLI and output contract |
| [data-contract-proposal-v1.md](data/data-contract-proposal-v1.md) | What was proposed before the approved contract? | Historical proposal; not the current contract |

**Recommended sequence:** provenance → approved contract → processing usage → data reports.

### 3. Graph Engineering

These documents define the graph interface, validation rules, storage lifecycle and operational procedures.

| Document | What it answers | Authority / use |
|---|---|---|
| [graph_data_contract.md](graph/graph_data_contract.md) | What are nodes and edges? Which direction does an edge represent? Which invariants must pass? | **Graph interface / contract** |
| [graph_construction_guide.md](graph/graph_construction_guide.md) | What must be checked before graph construction? How should the canonical handoff be consumed? | Implementation and environment guide |
| [spark_graph_construction.md](graph/spark_graph_construction.md) | How is graph materialization structured around Spark? | Implementation guide |
| [graph_storage_layout.md](graph/graph_storage_layout.md) | Where do staging, successful and failed runs live? How are run IDs, manifests and part files managed? | **Approved storage layout and run lifecycle** |
| [graph_pipeline_runbook.md](graph/graph_pipeline_runbook.md) | How do I execute, inspect, retry and compare graph runs? | Operational runbook |
| [graph_statistics_definitions.md](graph/graph_statistics_definitions.md) | How are graph-level counts and statistics defined? | Metric definitions |
| [graph_validation_report.md](graph/graph_validation_report.md) | What graph invariants are checked and what evidence is recorded? | Validation reference |
| [input_validation_report.md](graph/input_validation_report.md) | What is checked before Spark graph processing begins? | Input preflight reference |
| [graph_handoff_to_mapreduce.md](graph/graph_handoff_to_mapreduce.md) | What was the original proposed JSONL handoff to a Java MapReduce consumer? | **Historical reference only; superseded by ADR-0001** |

**Recommended sequence:** graph contract → construction guide → storage layout → runbook → validation/statistics → handoff.

### 4. Execution Evidence and Reports

Specifications describe intended behavior. Execution reports provide evidence from a particular input, code revision and environment.

Use the [reports index](../reports/README.md) to navigate:

- [Data reports](../reports/data/README.md): contract decisions, first-run audit and canonical handoff readiness.
- [Graph reports](../reports/graph/README.md): graph epic summary, Spark execution evidence, run manifests, validation snapshots and figures.

When interpreting a number or claiming that a run succeeded, inspect the report and its run context. Do not treat a historical WSL/Spark/HDFS test as proof that the current AWS environment is healthy.

## Repository Navigation

Each major directory also contains a README describing its local responsibility and current implementation status.

| Directory | Directory guide |
|---|---|
| GitHub automation | [../.github/README.md](../.github/README.md) |
| Dataset metadata and storage | [../data/README.md](../data/README.md) |
| Documentation | [README.md](README.md) |
| Reports and evidence | [../reports/README.md](../reports/README.md) |
| Curated results & cloud snapshots | [../results/README.md](../results/README.md) |
| Python implementation | [../scripts/README.md](../scripts/README.md) |
| Architecture decisions (ADRs) | [adr/README.md](adr/README.md) |
| Tests and fixtures | [../tests/README.md](../tests/README.md) |

Directory README files are explanatory indexes. They do not replace source code, approved contracts or test results.

## Which Document Is the Source of Truth?

When documents disagree, use this precedence:

1. **Approved contracts:** [Data Contract v1.0.0](data/data-contract-v1.md) and [Graph Data Contract](graph/graph_data_contract.md) define data semantics and shared interfaces.
2. **Approved decisions and storage layout:** [Graph Storage Layout](graph/graph_storage_layout.md) and relevant decision records define accepted operational constraints.
3. **Implementation and tests:** current source code and automated tests show what the repository actually implements.
4. **Runbooks and usage guides:** explain how to use the implementation; update them when behavior changes.
5. **Reports:** provide historical evidence for specific executions and decisions; they do not silently change a contract.
6. **Historical proposals:** retain design history but do not override an approved contract.

The root [AGENTS.md](../AGENTS.md) provides repository-wide collaboration rules and additional source-of-truth guidance.

## Documentation Maintenance Rules

- Update the root README when project purpose, top-level architecture, quick start or implementation status changes.
- Put detailed setup, execution and troubleshooting procedures in dedicated documents under docs/.
- Update the relevant approved contract before changing data semantics or shared interfaces; obtain approval and version breaking changes.
- Update runbooks when command-line options, input paths, output layout or operational behavior changes.
- Add execution reports only with actual run context, source manifest, code revision, environment and observed results.
- Keep directory README files focused on folder responsibilities and current contents.
- Mark proposals and historical reports explicitly; do not present them as current implementation.
- Verify relative links and commands before merging documentation changes.

## Current Documentation Coverage and Gaps

The documentation covers dataset provenance, canonical schema, processing usage, graph contracts, materialization, validation, storage, runbooks, statistics, downstream handoff, onboarding and troubleshooting. The [shared EC2 environment](cloud/shared-ec2-development-environment.md) and [five-member cloud pipeline runbook](cloud/five-member-pipeline-runbook.md) connect the existing stage-specific guides into one sample-scale team workflow and explicitly document current MFA, storage and Airflow-DAG limitations.

The evolution module documents its metric definitions, lexical methodology,
report-dashboard tests and verification limits. Full-data HDFS/YARN results still
require actual cluster evidence. Java/Hadoop MapReduce was considered in the original
implementation plan but retired by [ADR-0001](adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md).
Active graph analytics use PySpark; the old MapReduce handoff note is retained for history only.
