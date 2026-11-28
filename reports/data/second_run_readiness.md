# Second Processing Run and Graph Handoff Readiness

**Status:** `CONTRACT APPROVED — SECOND-RUN IMPLEMENTATION READY; OFFICIAL GRAPH HANDOFF BLOCKED PENDING RECONCILIATION`
**Authoritative Contract:** [data-contract-v1.md](../../docs/data/data-contract-v1.md) (`v1.0.0`)
**Approval Record:** Project Lead (`Dyu20705`) — `2026-11-28` (`Asia/Ho_Chi_Minh`)

> [!IMPORTANT]
> The second full processing run has not been executed and its canonical output has not been generated. Contract approval unblocks implementation and testing, but does not confirm a DE-07 handoff or authorize an official graph run.

## 1. Confirmed contract decisions

- Data contract version: `1.0.0`.
- Citation direction: `paper_id -> reference_id`, mapped to `citing_paper_id -> cited_paper_id`; manifest status must be `RESOLVED`.
- `authors` may be null; otherwise it is an array of strings.
- Every node has the `extra_fields_json` key; its value may be null.
- Canonical unresolved-target filename: `reference_targets_unresolved.jsonl`; it is audit-only and never creates graph nodes or internal edges.
- JSONL is UTF-8, has no BOM, and uses LF line endings only.
- Duplicate directed edges, self-loops, dangling endpoints, malformed records, and count/checksum mismatches fail or block graph validation; they are not silently removed.
- Graph statistics exclude degree, PageRank, and HITS. For a successfully validated graph with fewer than two nodes, density is `0.0`; when validation fails, density is `null`.
- Staging, successful runs, and failed-run diagnostics remain separate. Successful runs use unique IDs and are immutable.

## 2. Existing `v1/` status must be reconciled

Earlier readiness records describe `data/processed/aminer_dblp_v10/v1/` as exploratory, with `data_contract_version: null` and unresolved direction. The current manifest is reported to say contract `1.0.0`, `RESOLVED`, and `SUCCESS`. These records conflict; manifest fields alone do not establish canonical status.

Project Lead and DE-07 must reconcile the provenance and status of `v1/` and identify which handoff, if any, is eligible for official use. Until then, do not treat `v1/` as canonical, overwrite it, or use it for an official graph run. Do not edit the source data or manifest as a substitute for reconciliation.

## 3. Completed approval gates (DE-04)

- [x] Approve citation direction as `citing_paper_id -> cited_paper_id` (`reference_direction_status: RESOLVED`), supported by the reference-direction evidence (99.30% `paper_year >= ref_year`; 463,764 papers have `n_citation = 0` with non-empty `references`). Approved by the Project Lead on `2026-11-28`.
- [x] Approve the `PaperRecord` schema, including nullable `authors`, required `extra_fields_json`, audit-only `reference_targets_unresolved.jsonl`, abstract alias handling, validation/quarantine policies, and UTF-8 LF JSONL serialization.
- [x] Freeze Data Contract v1.0.0 in [data-contract-v1.md](../../docs/data/data-contract-v1.md) and update [contract_decision_matrix.md](contract_decision_matrix.md).

## 4. Pending implementation gates

- [ ] Update `scripts/aminer_v10/normalizer.py` to emit `extra_fields_json: string | null` consistently on every `papers_clean.jsonl` record and flag empty string elements inside `authors`, if any.
- [ ] Update `scripts/aminer_v10/pipeline.py` to aggregate `metadata_quality_flags` counts and `year` / `n_citation` min, max, and zero statistics in `reports/data_quality/quality_summary.json`.
- [ ] Update the producer to emit `reference_targets_unresolved.jsonl` and place/reference `reference_direction_evidence.json` consistently in the handoff layout.
- [ ] Add file logging (`logs/processing.log`) alongside console logging.
- [ ] Update and pass `tests/test_prepare_graph_data.py` for the approved v1.0.0 schema, canonical unresolved filename, and summary aggregates.

## 5. Handoff prerequisites for an official graph run

- [ ] DE-07 supplies a handoff manifest whose `output_files` entries and published handoff location resolve the node, internal-edge, and unresolved-target files. The unresolved-target entry must use exactly `reference_targets_unresolved.jsonl`; legacy filenames are not aliases.
- [ ] Verify `papers_clean.jsonl` has all required node keys, including `extra_fields_json`, and that field types/nullability match v1.0.0. Null `authors` values are valid.
- [ ] Verify internal edge records have `citing_paper_id` and `cited_paper_id` and follow the approved direction.
- [ ] Verify all declared JSONL files are UTF-8, BOM-free, and LF-only; compare byte sizes, SHA-256 values, and record counts with the manifest.
- [ ] Verify DE-07 quality and reconciliation evidence and resolve any mismatch before graph preflight.
- [ ] Agree on a new output location for an eligible run. Do not overwrite or reclassify the existing `v1/` directory.
- [ ] Run only after all inputs pass preflight. Any duplicate directed edges, self-loops, dangling endpoints, malformed records, missing keys, or count/checksum mismatch must block or fail the run.

## 6. Pending second-run execution gates

Before starting the second full processing run:

- [ ] All unit tests pass (`pytest -v tests/test_prepare_graph_data.py`).
- [ ] Target output is a clean, new versioned directory, such as `data/processed/aminer_dblp_v10/v2/`.
- [ ] Invoke the CLI with `--contract-direction paper_to_ref --data-contract-version 1.0.0`.
- [ ] Execute and verify the second full processing run.
- [ ] Verify the final manifest declares `data_contract_version: 1.0.0`, `reference_direction_status: RESOLVED`, and `reference_direction_convention: citing_paper_id -> cited_paper_id`.

Expected output layout:

```text
<new-versioned-output-dir>/
├── papers_clean.jsonl
├── citation_edges_internal.jsonl
├── reference_targets_unresolved.jsonl
├── quarantine/
│   ├── records.jsonl
│   └── reference_entries.jsonl
├── reports/
│   ├── data_quality/quality_summary.json
│   └── reference_direction_evidence.json
├── manifest.json
└── README_HANDOFF.md
```

## 7. Legacy producer filenames and scope

The current processor emits `reference_pairs_external_unresolved.jsonl` and, when directed output is enabled, `citation_edges_external.jsonl`. These are legacy names and do not satisfy the canonical unresolved-target filename requirement without an approved migration rule. DE-07 must align the producer and handoff; do not rename a file, fabricate an empty file, or alter a manifest merely to pass graph preflight.

Graph construction consumes canonical nodes and internal directed edges only. The unresolved-target dataset is verified and recorded for audit, but excluded from the graph. This workstream does not compute degree, degree distributions, PageRank, or HITS.

## 8. Run manifests and diagnostics

A `graph_manifest.json` in a successful `runs/` directory describes a graph that passed validation and was published. For `BLOCKED` or `FAILED` attempts, the pipeline may retain a diagnostic `graph_manifest.json` with the run under `failed/`; that diagnostic does not establish that a valid graph was published. Staging, successful runs, and failed-run diagnostics remain separate, and successful runs are not overwritten.
