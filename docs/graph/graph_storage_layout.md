# Citation Graph HDFS Storage Layout

**Owner:** Person 3 — Graph Construction  
**Status:** PROPOSAL — coordinate final paths with Project Lead, Person 2, Person 4 and Person 5  
**Graph contract version:** 1.0.0  
**Dataset:** AMiner DBLP-Citation-network V10

## 1. Design principles

1. Keep DE-07 canonical inputs immutable; do not copy or rename them unless the handoff contract requires it.
2. Store graph nodes and edges separately. The edge list is the primary representation.
3. Separate temporary staging, immutable published runs, and failed-run diagnostics.
4. Use a unique run identifier and never overwrite a successful published run.
5. Keep JSONL splittable and distributed; do not collect full datasets to the Spark driver.
6. Store reports and manifest alongside the graph output so downstream jobs can validate provenance before reading it.

## 2. Proposed HDFS layout

Base path (subject to DE-07/Project Lead confirmation):

```text
/project/citation-network/v10/
├── processed/
│   └── v1/                              # DE-07 canonical handoff (read-only)
│       ├── papers_clean/
│       ├── citation_edges_internal/
│       ├── citation_edges_external/     # unresolved targets; audit only
│       ├── manifest/
│       └── reports/
└── graph/
    └── v1/
        ├── _staging/
        │   └── run_id=<UTC timestamp>-<short git sha>/
        ├── runs/
        │   └── run_id=<UTC timestamp>-<short git sha>/
        │       ├── nodes/
        │       ├── edges/
        │       │   └── internal/
        │       ├── reports/
        │       │   ├── input_validation.json
        │       │   ├── graph_validation.json
        │       │   └── graph_stats.json
        │       └── manifest/
        │           └── graph_manifest.json
        └── failed/
            └── run_id=<UTC timestamp>-<short git sha>/
                ├── reports/
                └── failure.json
```

The layout above is a logical proposal. The actual DE-07 manifest is authoritative for the canonical input directory names. If DE-07 already stores the files directly under a different layout, configure the Spark job with explicit input paths rather than moving upstream data.

## 3. Staging and publish protocol

1. Generate a unique `run_id` before starting the job.
2. Read canonical inputs from the exact paths in the DE-07 manifest.
3. Write candidate outputs and reports under `graph/v1/_staging/run_id=...`.
4. Run all input and graph invariants against the staged datasets.
5. Write `graph_manifest.json` with `validation_status=SUCCESS` only after all required checks pass.
6. Atomically rename the staging directory to `graph/v1/runs/run_id=...` on the same HDFS filesystem.
7. If validation or writing fails, move diagnostics to `graph/v1/failed/run_id=...`; do not publish the run.
8. Never replace an existing `runs/run_id=...` directory. A rerun gets a new run ID.

HDFS directory rename is the publish boundary. Do not write a mutable `latest` directory as the sole reference; downstream consumers should pin the exact run ID from the manifest or orchestration configuration.

## 4. File format and partitioning

- Initial interoperable format: JSONL (UTF-8, no BOM, LF), matching the canonical input contract.
- Nodes retain the approved canonical node fields.
- Internal edges contain only `citing_paper_id` and `cited_paper_id`.
- Write multiple reasonably sized part files; do not use `coalesce(1)` for multi-million-row datasets.
- Do not use a partition key that creates millions of tiny directories/files. Initial output should be a bounded number of partitions chosen from input size and cluster capacity.
- Do not enable a single gzip stream. Compression/Parquet may be introduced only after Person 4 and Person 5 confirm compatibility and the manifest records the format and codec.

## 5. Reports

| Artifact | Required content |
|---|---|
| `input_validation.json` | Input paths, manifest identity, expected/observed byte sizes, checksums, record counts, schema checks, upstream processing status |
| `graph_validation.json` | Node uniqueness, null/empty IDs, duplicate edges, self-loops, dangling source/target endpoints, unresolved-edge exclusion, status |
| `graph_stats.json` | Node count, edge count, density, validation counters; **no** in-degree, out-degree, degree distribution, PageRank or HITS |
| `graph_manifest.json` | Graph/data contract versions, run ID/time, code revision, Spark/Hadoop/Python versions, source manifest, input/output paths/formats, counts, sizes/checksums where feasible, validation status |

Density is (|E|/(|V|(|V|-1))) for a simple directed graph without self-loops. If (|V|<2), record density as null and explain why. Do not compute degree metrics in this workstream.

## 6. Downstream interface

- **Person 4 — Hadoop MapReduce:** consumes `nodes/` and `edges/internal/` from a pinned successful run. Confirm whether JSONL TextInputFormat is sufficient or whether a separate explicitly versioned TSV/SequenceFile export is required. Do not silently change the canonical graph output format.
- **Person 5 — Ranking & Evaluation:** consumes the same pinned graph run; node metadata remains separate and joinable by `paper_id`.
- **Project Lead/Airflow:** invokes the Spark job with explicit input/output/run parameters. Orchestration must not contain graph transformation logic.

## 7. Operational commands (illustrative)

Create base directories:

```bash
hdfs dfs -mkdir -p /project/citation-network/v10/graph/v1/_staging
hdfs dfs -mkdir -p /project/citation-network/v10/graph/v1/runs
hdfs dfs -mkdir -p /project/citation-network/v10/graph/v1/failed
```

Inspect a published run:

```bash
hdfs dfs -ls -R /project/citation-network/v10/graph/v1/runs/<run_id>
hdfs dfs -cat /project/citation-network/v10/graph/v1/runs/<run_id>/manifest/graph_manifest.json
```

These commands do not imply that the production run has been executed.
