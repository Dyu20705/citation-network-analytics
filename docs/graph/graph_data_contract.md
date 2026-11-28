# Citation Graph Data Contract

**Owner:** Person 3 — Graph Construction  
**Status:** Graph-side integration summary; not the authoritative Data Contract or a DE-07 handoff
**Graph contract version:** 1.0.0  
**Dataset:** AMiner DBLP-Citation-network V10

## 1. Purpose and scope

This contract defines the smallest stable directed-graph representation shared by Spark Graph Construction, Hadoop MapReduce, and Ranking & Evaluation. The graph is represented as a node dataset and a directed edge-list dataset. The edge list is the primary graph representation.

This document summarizes only the graph-facing decisions confirmed for Data Contract v1.0.0. It does not replace or recreate `docs/data/data-contract-v1.md`, which is currently absent, and it does not assert that DE-07 has completed its handoff. DE-07's manifest and declared paths remain necessary to identify and verify actual inputs.

## 2. Graph semantics

Let (G=(V,E)).

- (V) is the set of unique, valid `paper_id` values in the canonical `papers_clean.jsonl` input.
- (E) is the set of unique internal citation pairs whose two endpoints both belong to (V).
- An edge `u -> v` means **paper u cites paper v**.
- The serialized edge fields are `citing_paper_id` and `cited_paper_id`.
- A paper referenced by another paper is not created as a node unless it exists in the canonical node input.
- Unresolved/external reference targets are retained only in upstream audit data and are excluded from (E).

**Approved direction:** `citing_paper_id -> cited_paper_id`; the source paper cites the destination paper. The matching manifest value is `reference_direction_status=RESOLVED`. Do not reverse this mapping. Graph publication remains blocked until DE-07 supplies a handoff manifest and inputs that satisfy the contract; this document does not establish that the handoff is complete.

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
7. No unresolved target is converted into a node or internal edge.
8. Counts reconcile with the input manifest and validation reports.

If an invariant fails—including duplicate directed edges, self-loops, or dangling endpoints—the run is FAILED/BLOCKED. Do not silently drop, deduplicate, repair, or reverse invalid input edges in the graph stage. Report the offending count and notify upstream owners.

## 6. Serialization and compatibility

- Canonical interchange format: UTF-8 JSON Lines (JSONL), one valid JSON object per physical line.
- No UTF-8 BOM; lines use LF (`\n`) only, with no CRLF.
- Preserve string IDs exactly; do not cast IDs to numbers.
- Use explicit Spark schemas; never use schema inference on the full dataset.
- Do not gzip a single monolithic input stream; HDFS/Spark/Hadoop must be able to split the data.
- Keep node metadata separate from edge records. Never repeat title/authors/abstract on every edge.
- Do not create adjacency matrices or load the complete graph into driver memory.
- Output part-file count must be bounded and appropriate for HDFS block sizes; avoid one tiny file per partition.

The concrete output serialization and field ordering must be reviewed with Person 4 (MapReduce) and Person 5 (Ranking & Evaluation) before the implementation is marked complete.

## 7. Versioning

- `graph_contract_version` versions this graph interface independently of the upstream `data_contract_version`.
- Breaking changes to node/edge field names, types, direction, or semantics require a new MAJOR version and a new output version directory.
- Every graph run has a unique `run_id`; never overwrite an existing published run.
- A `graph_manifest.json` under `runs/` describes a successfully published graph. A `BLOCKED` or `FAILED` attempt may retain a diagnostic `graph_manifest.json` under `failed/`; that diagnostic is not evidence that a valid graph was published.
- Each manifest records the exact upstream manifest/version and input file checksums used.

## 8. Ownership and handoff evidence

| Item | Owner / reviewer | Required evidence |
|---|---|---|
| Approved schema and direction decisions | Confirmed for Data Contract v1.0.0 | The authoritative contract file is absent from this repository; do not reconstruct it here |
| DE-07 handoff | Person 2 / DE-07 | Manifest declaring and verifying the required files and their actual paths |
| Graph contract and HDFS layout | Person 3 | This document and storage layout |
| MapReduce compatibility | Person 4 | Review of node/edge serialization and paths |
| Ranking input compatibility | Person 5 | Review of graph schema and metadata availability |
| Final run eligibility | Project Lead and DE-07 | Reconciled handoff status and verified manifest; no canonical status is inferred here |

## 9. Remaining handoff blockers

1. `docs/data/data-contract-v1.md` is absent. Obtain the authoritative approved document from its owner; do not recreate it from this summary.
2. The current v1 manifest and readiness records have conflicting canonical/exploratory interpretations. Reconcile them with Project Lead and DE-07; neither interpretation is resolved by this document.
3. Confirm that the delivered node records include `extra_fields_json`, and that the manifest declares the canonical `reference_targets_unresolved.jsonl` at its actual path. The current producer's legacy filenames are not aliases.
4. Verify manifest checksums, byte sizes, record counts, JSONL encoding, node/edge schemas, and `reference_direction_status=RESOLVED` before running the graph pipeline.

These are handoff prerequisites, not pending direction decisions. Until they are met, this summary does not establish official-run eligibility or claim a canonical dataset.
