# Citation Graph HDFS Storage Layout

**Owner:** Đức Hiếu (`DHieu2105`) — Graph Construction  
**Status:** `APPROVED` — Project Lead (`Dyu20705`) — `2026-11-28` (Implemented layout, verified on `data/processed/aminer_dblp_v10/v2/`)  
**Graph contract version:** 1.0.0  
**Dataset:** AMiner DBLP-Citation-network V10

## 1. Design principles

1. Keep DE-07 canonical inputs immutable; do not copy or rename them unless the handoff contract requires it.
2. Store graph nodes and edges separately. The edge list is the primary representation.
3. Separate temporary staging, immutable published runs, and failed-run diagnostics.
4. Use a unique composite run identifier and never overwrite a successful published run.
5. Keep JSONL splittable and distributed; do not collect full datasets to the Spark driver.
6. Store reports and manifest alongside the graph output so downstream jobs can validate provenance before reading it.

## 2. Proposed HDFS layout

Illustrative graph base path (subject to environment confirmation). The processed-input paths are **not** prescribed here; resolve each input from the DE-07 manifest:

```text
/project/citation-network/v10/
├── processed/
│   └── <manifest-declared-input-location>/  # do not infer canonical status
│       ├── papers_clean.jsonl
│       ├── citation_edges_internal.jsonl
│       ├── reference_targets_unresolved.jsonl  # audit only
│       └── manifest.json
└── graph/
    └── v1/
        ├── _staging/
        │   └── run_id=<YYYYMMDDTHHMMSSZ>-<full_git_sha>-<uuid4>/
        ├── runs/
        │   └── run_id=<YYYYMMDDTHHMMSSZ>-<full_git_sha>-<uuid4>/
        │       ├── nodes/
        │       ├── edges/
        │       │   └── internal/
        │       ├── reports/
        │       │   ├── input_validation.json
        │       │   ├── graph_validation.json
        │       │   ├── spark_materialization_summary.json
        │       │   └── graph_stats.json
        │       └── manifest/
        │           └── graph_manifest.json
        └── failed/
            └── run_id=<YYYYMMDDTHHMMSSZ>-<full_git_sha>-<uuid4>/
                ├── reports/
                ├── manifest/
                │   └── graph_manifest.json  # diagnostic only, when written
                └── failure.json
```

The graph output root is a proposed team path. The DE-07 manifest's `output_files` entries are authoritative for input paths. The unresolved-target entry must use `reference_targets_unresolved.jsonl`. A missing entry or file blocks preflight. Keep the source handoff immutable.

Each run ID has the form `YYYYMMDDTHHMMSSZ-<full_git_sha>-<uuid4>`. The timestamp is UTC, the Git SHA is the current repository commit, and the final component is a UUID4. Allocate this ID before Spark session startup; if the repository SHA cannot be verified, do not start a run. A successful graph manifest must record a valid `code_revision` matching the SHA embedded in the run ID. Missing or invalid revision blocks publication.

The pipeline creates a unique staging directory, rejects existing staging, successful, and failed destinations, and moves a run into `runs/` only after input preflight, graph validation, output writing, and graph-manifest creation succeed. A blocked or failed attempt is retained under `failed/` with diagnostics. The configured graph output root must not equal, contain, or be contained by the manifest-declared input root; overlapping paths block the run before graph outputs are written. Normalize local and HDFS paths before comparison rather than relying on string prefixes.

## 3. Staging and publish protocol

1. Before Spark startup, generate a unique `run_id` in `YYYYMMDDTHHMMSSZ-<full_git_sha>-<uuid4>` format. The timestamp is UTC; fail to start if the current repository SHA is missing or invalid.
2. Resolve nodes, internal edges, and unresolved targets from the DE-07 manifest; verify manifest-declared checksums, byte sizes, and record counts.
3. Normalize the graph output root and manifest-declared input root. If either root equals, contains, or is contained by the other, block before writing graph outputs.
4. Write candidate outputs and reports under `graph/v1/_staging/run_id=...`.
5. Require Data Contract `1.0.0`, `reference_direction_status=RESOLVED`, and `citing_paper_id -> cited_paper_id`.
6. Validate JSONL encoding/schema and all graph invariants. Duplicate directed edges, self-loops, and dangling endpoints fail validation; do not silently remove or repair them. Unresolved targets are audit-only and never become nodes or internal edges.
7. A `graph_manifest.json` for a successful published graph is written only when all required metadata is available, `code_revision` is a valid Git SHA matching the run ID, and validation is `SUCCESS` or `PASS_WITH_WARNINGS`.
8. Atomically rename the staging directory to `graph/v1/runs/run_id=...` on the same filesystem; check the rename result and destination.
9. For `BLOCKED` or `FAILED` attempts, the pipeline may write a diagnostic `graph_manifest.json` in staging before moving the attempt and its diagnostics to `graph/v1/failed/run_id=...`. A manifest in `failed/` is diagnostic only; it does not mean a valid graph was published. Do not publish the run.
10. Never replace an existing `runs/run_id=...` directory. A rerun gets a new run ID.

The repository's `data/manifests/aminer_dblp_v10_manifest.json` describes the downloaded archive, not the processed DE-07 handoff. Exploratory `v1/` is preserved untouched as non-canonical; the authoritative [Data Contract v1.0.0](../data/data-contract-v1.md) is approved (`2026-11-28`) and the canonical `v1.0.0` DE-07 handoff is published at `data/processed/aminer_dblp_v10/v2/manifest.json`, unblocking Graph Construction (`DHieu2105`).

HDFS directory rename is the publish boundary. Do not write a mutable `latest` directory as the sole reference; downstream consumers should pin the exact run ID from the manifest or orchestration configuration.

## 4. File format and partitioning

- Input and output format: JSONL, UTF-8, no BOM, LF only (no CRLF).
- Every node contains the approved keys, including `extra_fields_json`; its value and `authors` may be null. Non-null `authors` is an array of strings.
- Internal edges contain only `citing_paper_id` and `cited_paper_id`.
- Target approximately 128 MiB of uncompressed JSONL per output part. Set `--target-part-mib` to the target cluster's preferred size when it differs.
- For each dataset use `max(1, min(record_count, ceil(verified_input_bytes / target_bytes)))` Spark write partitions. This yields 27 node and 23 edge partitions for the current V2 inputs at the default setting. Part sizes vary with record size and Spark's partition boundaries.
- Coalesce when reducing the input partition count, repartition when increasing it, and leave an equal count as-is. Keep node and edge part folders flat. The graph manifest records the chosen target and write partition counts under `outputs.partitioning`.
- Do not enable a single gzip stream. Compression/Parquet may be introduced only after Tuân Ngô (`vantuann205`) and Hoàng Phong (`punnohoang`) confirm compatibility and the manifest records the format and codec.

## 5. Reports

| Artifact | Required content |
|---|---|
| `input_validation.json` | Manifest-resolved paths for nodes, internal edges, and unresolved targets; manifest identity; byte sizes, checksums, record counts, JSONL/schema checks; upstream status |
| `graph_validation.json` | Node uniqueness, null/empty IDs, duplicate edges, self-loops, dangling source/target endpoints, unresolved-edge exclusion, status |
| `spark_materialization_summary.json` | Application ID, execution mode and timing, source lineage, observed write row counts and part file inventory |
| `graph_stats.json` | Node, candidate edge, valid edge and published edge counts, unresolved references, density and validation counters |
| `graph_manifest.json` | Graph/data contract versions, run ID/time, code revision, Spark/Hadoop/Python versions, source manifest path/SHA-256, all manifest-resolved input paths including unresolved targets, output paths/formats, counts, validation status |

Density is `|E| / (|V| × (|V| − 1))` for a simple directed graph. Record `null` if there are fewer than two nodes or if the run fails validation. See [statistic definitions](graph_statistics_definitions.md).

## 6. Downstream interface

- **Tuân Ngô (`vantuann205`) — Hadoop MapReduce:** read `nodes/part-*.json` and `edges/internal/part-*.json` from the manifest of a pinned run with `TextInputFormat`. Parse each text value as one JSON object. Keep citation IDs as strings in the mapper. Confirm whether JSONL `TextInputFormat` is sufficient or whether a separate explicitly versioned TSV/SequenceFile export is required. Do not silently change the canonical graph output format.
- **Hoàng Phong (`punnohoang`) — Ranking, Prediction & Evolution:** use the same run's `nodes_path` and `edges_path`. Join computed scores to nodes on the string `paper_id`. Each source or target edge field joins to the same node key. Node metadata remains separate and joinable by `paper_id`.
- **Project Lead/Airflow:** invokes the Spark job with explicit input/output/run parameters. Orchestration must not contain graph transformation logic.

## 7. Decision and review record

| Choice | Decision | Reason |
|---|---|---|
| Representation | `nodes/` plus `edges/internal/` | Edge scans stay narrow and ranking can join metadata on demand. |
| Graph version and output root | `/project/citation-network/v10/graph/v1/` | Version the graph interface independently of the processed `v2` source drop. |
| Run isolation | `_staging/`, `runs/`, and `failed/` with timestamp, commit SHA, and UUID4 | Publish by a single rename on HDFS and preserve provenance and prior runs. |
| Output serialization | Inherit UTF-8 LF JSONL from DE-04, retain explicit nulls and plain part files | Spark and MapReduce read the same records with their normal text readers. |
| Partition sizing | 128 MiB target by default, configurable per deployment | Bound the part count using verified input size without a single large output file. |

| Reviewer | Confirmation to record in the PR | Status in this record |
|---|---|---|
| Project Lead (`Dyu20705`) & DE-07 (`VuNgNgocBao04`) | Confirm `v2/` input handoff path and HDFS graph output layout (`/project/citation-network/v10/graph/v1/`) | `APPROVED` (Project Lead `Dyu20705` — `2026-11-29`) |
| Tuân Ngô (`vantuann205` — MapReduce) | Confirm JSONL part files and directed string IDs work for MapReduce | `READY FOR HANDOFF` (Next step: MapReduce) |
| Hoàng Phong (`punnohoang` — Ranking, Prediction & Evolution) | Confirm run manifest paths and the `paper_id` metadata join | `READY FOR HANDOFF` (Next step: Ranking & Evaluation) |

In the WSL smoke run, Hadoop `TextInputFormat` read all 8 JSONL edge records from HDFS. Spark joined both endpoints of all 8 records to the `paper_id` node key.

The full V2 verification run also published successfully to a WSL HDFS test root. It recorded 3,079,007 nodes and 25,166,994 valid edges, with zero validation errors. The verified output had 27 node part files and 23 edge part files.

**Project Lead Decision (`2026-11-29`):** Project Lead (`Dyu20705`) approved the CG-02 implementation, HDFS storage layout, and full V2 verification results. The project proceeds to the next stage: **Hadoop MapReduce (`vantuann205`)** and **Ranking, Prediction & Evolution (`punnohoang`)** consuming a pinned `runs/run_id=.../manifest/graph_manifest.json`.

The V2 handoff package carries the same run ID and JSONL records with paths relative to the package root. The recipient can validate the downloaded parts and copy them to the filesystem used by their MapReduce job. [Portable handoff guide](graph_handoff_to_mapreduce.md)

## 8. Inspect a published run

```bash
hdfs dfs -ls "$RUN"
hdfs dfs -cat "$RUN/manifest/graph_manifest.json"
```

Set `RUN` to the `published_path` from the successful run. See the [WSL runbook and screenshot steps](graph_construction_guide.md#6-chạy-v2-trên-wsl-và-xuất-ảnh-đồ-thị).
