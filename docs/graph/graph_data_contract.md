# Citation Graph Data Contract

**Owner:** Person 3 — Graph Construction  
**Status:** PROPOSAL — requires confirmation against approved DE-04/DE-07 artifacts  
**Graph contract version:** 1.0.0  
**Dataset:** AMiner DBLP-Citation-network V10

## 1. Purpose and scope

This contract defines the smallest stable directed-graph representation shared by Spark Graph Construction, Hadoop MapReduce, and Ranking & Evaluation. The graph is represented as a node dataset and a directed edge-list dataset. The edge list is the primary graph representation.

This document does not redefine upstream cleaning rules. The canonical Data Contract and DE-07 handoff manifest remain authoritative for field types, nullability, file names, checksums, and citation direction.

## 2. Graph semantics

Let (G=(V,E)).

- (V) is the set of unique, valid `paper_id` values in the canonical `papers_clean.jsonl` input.
- (E) is the set of unique internal citation pairs whose two endpoints both belong to (V).
- An edge `u -> v` means **paper u cites paper v**.
- The serialized edge fields are `citing_paper_id` and `cited_paper_id`.
- A paper referenced by another paper is not created as a node unless it exists in the canonical node input.
- Unresolved/external reference targets are retained only in upstream audit data and are excluded from (E).

**Direction gate:** the repository's DE-04 proposal and second-run readiness report currently say direction approval is pending. Therefore a production directed graph MUST NOT be published until the Project Lead's approval is recorded in DE-04 and the DE-07 manifest reports a resolved direction. The proposed mapping is `paper_id -> reference_id` as `citing_paper_id -> cited_paper_id`; this proposal is not itself approval.

## 3. Input datasets

The expected DE-07 handoff consists of:

| Logical input | Expected artifact | Use |
|---|---|---|
| Canonical nodes | `papers_clean.jsonl` | Defines (V) and node metadata |
| Internal directed edges | `citation_edges_internal.jsonl` | Defines candidate (E), after validation |
| Unresolved targets | `citation_edges_external.jsonl` or the DE-07-approved unresolved-target name | Audit only; never used to create graph edges/nodes |
| Handoff manifest | `manifest.json` | Provenance, contract version, status, file sizes, counts and SHA-256 |
| Quality report | `reports/data_quality/quality_summary.json` | Upstream reconciliation and quality status |
| Direction evidence | `reports/reference_direction_evidence.json` | Supporting evidence; does not replace approval |

Input file names and paths must be read from the approved manifest when available. Do not silently substitute a similarly named artifact.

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

The above is the node schema in the supplied DE-07 handoff description. The repository's draft DE contract also proposes `extra_fields_json`; this is a schema discrepancy that must be reconciled with Person 2/Project Lead before freezing the contract. Graph code must not invent or drop that field independently.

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

If an invariant fails, the run is FAILED/BLOCKED. Do not silently drop, deduplicate, repair, or reverse invalid input edges in the graph stage. Report the offending count and notify upstream owners.

## 6. Serialization and compatibility

- Canonical interchange format: UTF-8 JSON Lines (JSONL), one JSON object per physical line.
- No UTF-8 BOM; line terminator is LF (\n).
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
- Each manifest records the exact upstream manifest/version and input file checksums used.

## 8. Ownership and sign-off

| Item | Owner / reviewer | Required evidence |
|---|---|---|
| Canonical schema and direction | Person 2 + Project Lead (DE-04/DE-07) | Approved Data Contract and resolved handoff manifest |
| Graph contract and HDFS layout | Person 3 | This document and storage layout |
| MapReduce compatibility | Person 4 | Review of node/edge serialization and paths |
| Ranking input compatibility | Person 5 | Review of graph schema and metadata availability |
| Final approval | Project Lead | Explicit approval recorded in project issue/decision log |

## 9. Current known handoff discrepancies to close

1. The repository's `docs/data/data-contract-proposal-v1.md` and `reports/data/second_run_readiness.md` still mark DE-04 direction approval as pending, while a directed-edge handoff has subsequently been described to the Graph owner. Confirm the approval record and ensure the delivered manifest says `RESOLVED`.
2. The proposal includes `extra_fields_json`, but the supplied graph handoff schema does not. Person 2 must confirm the exact canonical schema.
3. The proposal prefers `reference_targets_unresolved.jsonl`, while the supplied handoff description uses `citation_edges_external.jsonl` (zero records). Keep this dataset audit-only and follow the manifest's exact name.
4. The repository's current graph guide contains sample code but there is no committed Spark graph pipeline implementation yet.

Until these are resolved, this document is a reviewable interface proposal, not a claim that the full production graph is approved.
