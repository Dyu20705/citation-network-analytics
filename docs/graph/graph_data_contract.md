# Citation Graph Data Contract

**Owner:** Đức Hiếu (`DHieu2105`) — Graph Construction  
**Status:** `APPROVED` — Aligned with [Data Contract v1.0.0](../data/data-contract-v1.md) (Project Lead `Dyu20705` — `2026-11-28`); ready for CG execution using `data/processed/aminer_dblp_v10/v2/`  
**Graph contract version:** 1.0.0  
**Dataset:** AMiner DBLP-Citation-network V10

## 1. Purpose and scope

This contract defines the smallest stable directed-graph representation shared by Spark Graph Construction, Hadoop MapReduce, and Ranking & Evaluation. The graph is represented as a node dataset and a directed edge-list dataset. The edge list is the primary graph representation.

The approved [DE-04 Data Contract v1.0.0](../data/data-contract-v1.md) (`APPROVED — Project Lead Dyu20705 — 2026-11-28`) defines the canonical schema, citation direction, and serialization. DE-07's canonical handoff at `data/processed/aminer_dblp_v10/v2/manifest.json` is verified and ready for Graph Construction preflight. The [construction guide](graph_construction_guide.md) shows how to use the processed `v2` handoff.

## 2. Graph semantics

The simple directed graph is `G = (V, E)`.

- (V) is the set of unique, valid `paper_id` values in the canonical `papers_clean.jsonl` input.
- (E) is the set of unique internal citation pairs whose two endpoints both belong to (V).
- An edge `u -> v` means **paper u cites paper v**.
- The serialized edge fields are `citing_paper_id` and `cited_paper_id`.
- A paper referenced by another paper is not created as a node unless it exists in the canonical node input.
- Unresolved/external reference targets are retained only in upstream audit data and are excluded from (E).

**Approved direction:** `citing_paper_id -> cited_paper_id`; the source paper cites the destination paper. The matching manifest value is `reference_direction_status=RESOLVED` and publication requires a verified DE-07 handoff. Do not reverse this mapping.

## 3. Input datasets

The expected DE-07 handoff consists of:

| Logical input | Expected artifact | Use |
|---|---|---|
| Canonical nodes | `papers_clean.jsonl` | Defines (V) and node metadata |
| Internal directed edges | `citation_edges_internal.jsonl` | Defines candidate (E), after validation |
| Unresolved targets | `reference_targets_unresolved.jsonl` | Audit only; never used to create graph nodes or internal edges |
| Handoff manifest | `manifest.json` | Provenance, contract version, status, file sizes, counts and SHA-256 |
| Quality report | `reports/data_quality/quality_summary.json` | Upstream reconciliation and quality status |
| Direction evidence | `reports/reference_direction_evidence.json` | Supporting evidence only; does not replace a verified DE-07 handoff |

Resolve all input paths from the `output_files` entries in the DE-07 manifest. The unresolved-target entry must use the canonical filename `reference_targets_unresolved.jsonl`; if it is absent or its declared file is unavailable, block the graph run. Do not infer paths or accept legacy names as aliases. `citation_edges_external.jsonl` and `reference_pairs_external_unresolved.jsonl` are legacy producer outputs, not substitutes without an approved migration rule.

## 4. Logical schemas

### 4.1 Node record

One JSON object per paper, keyed by `paper_id`.

| Field | Logical type | Nullability | Rule |
|---|---|---|---|
| `paper_id` | string | NOT NULL | Unique canonical identifier; preserve verbatim |
| `title` | string | NULL | Preserve upstream value |
| `authors` | array<string> | NULL | Nullable because upstream reports missing-author records |
| `venue` | string | NULL | Preserve empty string separately from null |
| `year` | integer | NULL | Preserve upstream value |
| `n_citation_source` | integer | NULL | Source metadata only; not graph in-degree |
| `abstract` | string | NULL | Preserve upstream value |
| `metadata_quality_flags` | array<string> | NOT NULL | Empty array when no flags; preserve upstream flags |
| `extra_fields_json` | string | NULL | Required key; value may be null |

`authors` may be null; when non-null it is an array of strings. Every node record must include all schema keys, including `extra_fields_json`, even when its value is null. This table is a graph integration summary, not a replacement for the authoritative Data Contract.

### 4.2 Directed edge record

| Field | Logical type | Nullability | Rule |
|---|---|---|---|
| `citing_paper_id` | string | NOT NULL | Source/ citing node |
| `cited_paper_id` | string | NOT NULL | Destination/ cited node |

Example:

```json
{"citing_paper_id":"paper-A","cited_paper_id":"paper-B"}
```

This means paper-A cites paper-B. Do not reverse the fields in a downstream job.

## 5. Graph invariants

The published graph must satisfy all of the following:

1. Every node has a non-null, non-empty `paper_id`.
2. Node IDs are unique.
3. Every edge has non-null, non-empty source and target IDs.
4. No self-loop exists (`citing_paper_id != cited_paper_id`).
5. No duplicate directed edge exists.
6. Both endpoints of every edge exist in (V).
7. Each audit row has a canonical source `paper_id` and a `reference_id` absent from `V`. Audit rows stay outside both published datasets.
8. Counts reconcile with the input manifest and validation reports.

If an invariant fails—including duplicate directed edges, self-loops, or dangling endpoints—the run is FAILED/BLOCKED. Do not silently drop, deduplicate, repair, or reverse invalid input edges in the graph stage. Report the offending count and notify upstream owners.

## 6. Serialization and compatibility

- Canonical interchange format: UTF-8 JSON Lines (JSONL), one valid JSON object per physical line.
- No UTF-8 BOM; lines use LF (`\n`) only, with no CRLF.
- Preserve string IDs exactly; do not cast IDs to numbers.
- Use explicit Spark schemas; never use schema inference on the full dataset.
- Do not gzip a single monolithic input stream; HDFS/Spark/Hadoop must be able to split the data.
- Keep node metadata separate from edge records. Never repeat title/authors/abstract on every edge.
- Spark checks IDs and edges using distributed operations. The primary edge list and separate nodes support downstream jobs without an adjacency list, adjacency matrix, or graph database.
- Apply the [part sizing policy](graph_storage_layout.md#4-file-format-and-partitioning) independently to nodes and edges.

The concrete output serialization and field ordering must be aligned with Tuân Ngô (`vantuann205` — MapReduce) and Hoàng Phong (`punnohoang` — Ranking, Prediction & Evolution) before the implementation is marked complete.

## 7. Versioning

- `graph_contract_version` versions this graph interface independently of the upstream `data_contract_version`.
- Breaking changes to node/edge field names, types, direction, or semantics require a new MAJOR version and a new output version directory.
- Every graph run has a unique `run_id`; never overwrite an existing published run.
- A `graph_manifest.json` under `runs/` describes a successfully published graph. A `BLOCKED` or `FAILED` attempt may retain a diagnostic `graph_manifest.json` under `failed/`; that diagnostic is not evidence that a valid graph was published.
- `graph_manifest.json` records the source manifest identity and contract version. `input_validation.json` records the SHA-256, byte size, and line count observed for each graph input.

## 8. Ownership and handoff evidence

| Item | Owner / reviewer | Status / evidence |
|---|---|---|
| Approved schema and direction decisions | Project Lead (`Dyu20705`) | `APPROVED` (`2026-11-28`) in [data-contract-v1.md](../data/data-contract-v1.md) |
| DE-07 canonical handoff | Ngọc Bảo (`VuNgNgocBao04`) / DE-07 | `COMPLETED` (`2026-11-28`) at `data/processed/aminer_dblp_v10/v2/manifest.json` |
| Graph contract and HDFS layout | Đức Hiếu (`DHieu2105`) | This document and [graph_storage_layout.md](graph_storage_layout.md) |
| MapReduce & Ranking/Prediction/Evolution alignment | Project Lead (`Dyu20705`), Tuân Ngô (`vantuann205`), Hoàng Phong (`punnohoang`) | Offline alignment confirmed by Project Lead (`2026-11-28`); ready for CG execution |

## 9. Handoff and review gates

1. [Data Contract v1.0.0](../data/data-contract-v1.md) is approved and present in the repository.
2. `v1/` is reconciled as exploratory/non-canonical and preserved untouched; `data/processed/aminer_dblp_v10/v2/` is the approved canonical `v1.0.0` DE-07 handoff.
3. `v2/papers_clean.jsonl` includes `extra_fields_json`, `v2/manifest.json` declares `reference_targets_unresolved.jsonl`, `data_contract_version="1.0.0"`, `reference_direction_status="RESOLVED"`, and `invariants_check.all_passed=true`.
4. Graph Construction (Đức Hiếu — `DHieu2105`) completed CG-02 against `v2/manifest.json` (3,079,007 nodes and 25,166,994 valid internal edges, 27 node parts / 23 edge parts).
5. **Project Lead (`Dyu20705`) approved CG-02 (`2026-11-29`)** and authorized proceeding to the next stage: **MapReduce (`vantuann205`)** and **Ranking, Prediction & Evolution (`punnohoang`)** consuming the pinned `runs/run_id=...` graph manifest. Pipeline preflight and the [decision and review record](graph_storage_layout.md#7-decision-and-review-record) track downstream acceptance separately from successful validation.
