# Project Documentation

This directory is the technical documentation hub for **Citation Network Analytics**. The root [README](../README.md) is the quick introduction and onboarding page; this index routes readers to deeper material based on the question they need to answer.

> **Reading principle:** first understand the data and its contract, then understand the implementation, then follow the runbook, and finally inspect reports for execution evidence. A design document explains intended behavior; a report records what happened in a particular run.

## 30-Second Summary

The project processes AMiner DBLP-Citation-network V10. A Python streaming pipeline normalizes paper records and references into canonical JSONL under Data Contract v1.0.0. A PySpark graph pipeline validates the manifest, schema and graph invariants, then materializes a directed citation graph on Hadoop-compatible storage / HDFS. The current repository contains data engineering and graph construction; downstream MapReduce, PageRank/ranking, community detection and technology-trend analysis are not implemented yet.

The approved edge direction is:

~~~text
citing_paper_id  →  cited_paper_id
~~~

## Start Here: Choose a Reading Path

| I want to... | Read in this order |
|---|---|
| Understand the project quickly | [Root README](../README.md) → this documentation index |
| Understand the source dataset | [Dataset Provenance](data/provenance.md) → [Data Contract](data/data-contract-v1.md) |
| Understand what each paper / citation record means | [Data Contract](data/data-contract-v1.md) → [Graph Data Contract](graph/graph_data_contract.md) |
| Understand how raw data is processed | [Processing Usage](data/processing_usage.md) → [Data Contract](data/data-contract-v1.md) |
| Implement or review data processing | [Data Contract](data/data-contract-v1.md) → [Processing Usage](data/processing_usage.md) → [Data reports](../reports/data/README.md) |
| Understand the graph representation | [Graph Data Contract](graph/graph_data_contract.md) → [Graph Statistics](graph/graph_statistics_definitions.md) |
| Implement or review graph construction | [Graph Construction Guide](graph/graph_construction_guide.md) → [Graph Storage Layout](graph/graph_storage_layout.md) → [Graph Validation Report](graph/graph_validation_report.md) |
| Run or reproduce the Spark graph pipeline | [Graph Pipeline Runbook](graph/graph_pipeline_runbook.md) → [Input Validation Report](graph/input_validation_report.md) → [Spark Execution Report](../reports/graph/spark_execution_report.md) |
| Consume graph output in a downstream job | [Graph Data Contract](graph/graph_data_contract.md) → [Graph Storage Layout](graph/graph_storage_layout.md) → [MapReduce Handoff](graph/graph_handoff_to_mapreduce.md) |
| Understand what has actually been verified | [Data reports](../reports/data/README.md) → [Graph reports](../reports/graph/README.md) |
| Contribute code or documentation | [CONTRIBUTING.md](../CONTRIBUTING.md) → [AGENTS.md](../AGENTS.md) |

## Documentation by Domain

### 1. Dataset and Data Engineering

These documents explain where the data comes from, how it is represented, and how the canonical handoff is produced.

| Document | What it answers | Authority / use |
|---|---|---|
| [provenance.md](data/provenance.md) | Which dataset and archive are used? What source, download metadata and checksum are recorded? What is still unknown? | Dataset provenance record |
| [data-contract-v1.md](data/data-contract-v1.md) | What is a canonical paper record? What do null / missing values mean? How are malformed records and references handled? What is citation direction? | **Authoritative Data Contract v1.0.0** |
| [processing_usage.md](data/processing_usage.md) | How do I invoke the parser? What CLI options and output files does it produce? | Operational usage guide |
| [data-contract-proposal-v1.md](data/data-contract-proposal-v1.md) | What was proposed before the approved contract? | Historical proposal; not the current contract |

**Recommended sequence:** provenance → approved contract → processing usage → data reports.

### 2. Graph Engineering

These documents define the graph interface, validation rules, storage lifecycle and operational procedures.

| Document | What it answers | Authority / use |
|---|---|---|
| [graph_data_contract.md](graph/graph_data_contract.md) | What are nodes and edges? Which direction does an edge represent? Which invariants must pass? | **Graph interface / contract** |
| [graph_construction_guide.md](graph/graph_construction_guide.md) | What must be checked before graph construction? How should the canonical handoff be consumed? | Implementation and setup guide |
| [spark_graph_construction.md](graph/spark_graph_construction.md) | How is graph materialization structured around Spark? | Implementation design / guide |
| [graph_storage_layout.md](graph/graph_storage_layout.md) | Where do staging, successful and failed runs live? How are run IDs, manifests and part files managed? | **Approved storage layout and run lifecycle** |
| [graph_pipeline_runbook.md](graph/graph_pipeline_runbook.md) | How do I execute, inspect, retry and compare graph runs? | Operational runbook |
| [graph_statistics_definitions.md](graph/graph_statistics_definitions.md) | How are graph-level counts and statistics defined? | Metric definitions |
| [graph_validation_report.md](graph/graph_validation_report.md) | What graph invariants are checked and what evidence is recorded? | Validation reference / report |
| [input_validation_report.md](graph/input_validation_report.md) | What is checked before Spark graph processing begins? | Input preflight reference |
| [graph_handoff_to_mapreduce.md](graph/graph_handoff_to_mapreduce.md) | What output layout and verification information should a downstream MapReduce consumer expect? | Downstream handoff contract / guide |

**Recommended sequence:** graph contract → construction guide → storage layout → runbook → validation/statistics → handoff.

### 3. Execution Evidence and Reports

Specifications describe intended behavior. Execution reports provide evidence from a particular input, code revision and environment.

Use the [reports index](../reports/README.md) to navigate:

- [Data reports](../reports/data/README.md): contract decisions, first-run audit and canonical handoff readiness.
- [Graph reports](../reports/graph/README.md): graph epic summary, Spark execution evidence, run manifests, validation snapshots and figures.

When interpreting a number or claiming that a run succeeded, inspect the report and its run context. Do not treat a historical WSL/Spark/HDFS test as proof that the current AWS environment is healthy.

## Repository Navigation

Each major directory also contains a README that explains its local responsibility and current implementation status.

| Directory | Directory guide |
|---|---|
| GitHub automation | [../.github/README.md](../.github/README.md) |
| Dataset metadata and storage | [../data/README.md](../data/README.md) |
| Documentation | [README.md](README.md) |
| Reports and evidence | [../reports/README.md](../reports/README.md) |
| Runtime results | [../results/README.md](../results/README.md) |
| Python implementation | [../scripts/README.md](../scripts/README.md) |
| Reserved application source | [../src/README.md](../src/README.md) |
| Tests and fixtures | [../tests/README.md](../tests/README.md) |

For implementation details, use the code and tests as the source of truth. Directory README files are explanatory indexes; they do not replace source code, contracts or test results.

## Which Document Is the Source of Truth?

When documents disagree, use this precedence:

1. **Approved contracts:** [Data Contract v1.0.0](data/data-contract-v1.md) and [Graph Data Contract](graph/graph_data_contract.md) define data semantics and interfaces.
2. **Approved decisions and storage layout:** [Graph Storage Layout](graph/graph_storage_layout.md) and relevant decision records define accepted operational constraints.
3. **Implementation and tests:** current source code and automated tests show what the repository actually implements.
4. **Runbooks and usage guides:** explain how to use the implementation; update them when behavior changes.
5. **Reports:** provide historical evidence for specific executions and decisions; they do not silently change a contract.
6. **Historical proposals:** retain design history but do not override an approved contract.

The root [AGENTS.md](../AGENTS.md) provides repository-wide collaboration rules and additional source-of-truth guidance.

## Documentation Maintenance Rules

When changing the project:

- Update the root README when project purpose, top-level architecture, setup or implementation status changes.
- Update the relevant contract before changing data semantics or shared interfaces; obtain the required approval and version breaking changes.
- Update runbooks when command-line options, input paths, output layout or operational behavior changes.
- Add execution reports only with the actual run context, source manifest, code revision, environment and observed results.
- Keep directory README files focused on folder responsibilities and current contents.
- Mark proposals and historical reports explicitly; do not present them as current implementation.
- Verify relative links and commands before merging documentation changes.

## Current Documentation Coverage and Gaps

The repository has documentation for dataset provenance, canonical data schema, processing usage, graph contracts, graph materialization, validation, storage, runbooks, statistics and downstream handoff.

The documentation describes some downstream interfaces and intended analysis, but the corresponding MapReduce, ranking and trend-analysis implementations are not present in the current source tree. A future research/analysis workstream should add its own problem definition, methodology, metric definitions, evaluation protocol and reproducible results before claiming those capabilities.
