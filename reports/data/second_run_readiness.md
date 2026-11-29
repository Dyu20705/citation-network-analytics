# Second Processing Run and Graph Handoff Readiness

**Status:** `APPROVED & COMPLETED — CANONICAL v1.0.0 HANDOFF READY FOR GRAPH CONSTRUCTION (CG / DHieu2105)`
**Authoritative Contract:** [data-contract-v1.md](../../docs/data/data-contract-v1.md) (`v1.0.0`)
**Approval Record:** Project Lead (`Dyu20705`) — `2026-11-28` (`Asia/Ho_Chi_Minh`)
**Canonical DE-07 Output:** `data/processed/aminer_dblp_v10/v2/` ([manifest.json](../../data/processed/aminer_dblp_v10/v2/manifest.json), [README_HANDOFF.md](../../data/processed/aminer_dblp_v10/v2/README_HANDOFF.md))

> [!NOTE]
> The second full processing run has **COMPLETED** and passed all invariants (`invariants_check.all_passed = true`). Project Lead (`Dyu20705`) has approved all DE-04/DE-07 gates and coordinated downstream alignment across Ngọc Bảo (`VuNgNgocBao04` — DE), Đức Hiếu (`DHieu2105` — CG), Tuấn Ngô (`vantuann205` — MapReduce), and Hoàng Phong (`punnohoang` — Ranking, Prediction & Evolution) so **Graph Construction (CG — Đức Hiếu / `DHieu2105`)** is unblocked to proceed using `data/processed/aminer_dblp_v10/v2/`. First-run `v1/` remains preserved untouched as exploratory/non-canonical.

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

## 2. Reconciled `v1/` vs. Canonical `v2/` Status

- `data/processed/aminer_dblp_v10/v1/` is **reconciled and classified as exploratory/non-canonical** (pre-contract producer run). It is preserved untouched and must not be overwritten or used for official graph construction.
- `data/processed/aminer_dblp_v10/v2/` is the **approved canonical `v1.0.0` DE-07 handoff** (`processing_status: SUCCESS`, `data_contract_version: 1.0.0`, `reference_direction_status: RESOLVED`, `reference_direction_convention: citing_paper_id -> cited_paper_id`, `invariants_check.all_passed: true`).

## 3. Completed approval gates (DE-04)

- [x] Approve citation direction as `citing_paper_id -> cited_paper_id` (`reference_direction_status: RESOLVED`), supported by the reference-direction evidence (99.30% `paper_year >= ref_year`; 463,764 papers have `n_citation = 0` with non-empty `references`). Approved by the Project Lead on `2026-11-28`.
- [x] Approve the `PaperRecord` schema, including nullable `authors`, required `extra_fields_json`, audit-only `reference_targets_unresolved.jsonl`, abstract alias handling, validation/quarantine policies, and UTF-8 LF JSONL serialization.
- [x] Freeze Data Contract v1.0.0 in [data-contract-v1.md](../../docs/data/data-contract-v1.md) and update [contract_decision_matrix.md](contract_decision_matrix.md).

## 4. Completed implementation gates

- [x] Update `scripts/aminer_v10/normalizer.py` to emit `extra_fields_json: string | null` consistently on every `papers_clean.jsonl` record and flag empty string elements inside `authors`, if any.
- [x] Update `scripts/aminer_v10/pipeline.py` to aggregate `metadata_quality_flags_counts` and `year` / `n_citation` min, max, and zero statistics in `reports/data_quality/quality_summary.json`.
- [x] Update the producer to emit `reference_targets_unresolved.jsonl`, lock `--contract-direction` to `paper_to_ref`, and generate `README_HANDOFF.md` alongside `reports/reference_direction_evidence.json`.
- [x] Add file logging (`logs/processing.log`) alongside console logging.
- [x] Update and pass `tests/test_prepare_graph_data.py` (`3 passed`) for the approved v1.0.0 schema, canonical unresolved filename, and summary aggregates.

## 5. Verified handoff prerequisites for Graph Construction (CG / `DHieu2105`)

- [x] DE-07 supplies `data/processed/aminer_dblp_v10/v2/manifest.json` resolving `papers_clean.jsonl` (`3,079,007` records), `citation_edges_internal.jsonl` (`25,166,994` records), and `reference_targets_unresolved.jsonl` (`0` records).
- [x] `papers_clean.jsonl` includes all required node keys, including `extra_fields_json` (`string | null`), and nullable `authors`.
- [x] `citation_edges_internal.jsonl` records use `citing_paper_id` and `cited_paper_id` following `citing_paper_id -> cited_paper_id`.
- [x] All declared JSONL files are UTF-8, BOM-free, and LF-only, with byte sizes, SHA-256 checksums, and record counts recorded in `v2/manifest.json`.
- [x] `v2/reports/data_quality/quality_summary.json` passes all reconciliation invariants (`invariants_check.all_passed = true`).
- [x] `v2/` created as a clean new versioned directory; `v1/` preserved untouched.
- [x] Project Lead (`Dyu20705`) approved handoff on `2026-11-28`; CG preflight (`scripts/graph/`) may proceed immediately against `v2/manifest.json`.

## 6. Completed second-run execution gates

- [x] All unit tests pass (`pytest -v tests/test_prepare_graph_data.py` — 3 passed).
- [x] Target output is a clean, new versioned directory (`data/processed/aminer_dblp_v10/v2/`).
- [x] CLI invoked with `--contract-direction paper_to_ref --data-contract-version 1.0.0`.
- [x] Second full processing run executed and verified (`SUCCESS`).
- [x] Final `v2/manifest.json` verified to declare `data_contract_version: 1.0.0`, `reference_direction_status: RESOLVED`, and `reference_direction_convention: citing_paper_id -> cited_paper_id`.

Published canonical `v2/` layout:

```text
data/processed/aminer_dblp_v10/v2/
├── papers_clean.jsonl
├── citation_edges_internal.jsonl
├── reference_targets_unresolved.jsonl
├── logs/
│   └── processing.log
├── quarantine/
│   ├── records.jsonl
│   └── reference_entries.jsonl
├── reports/
│   ├── data_quality/quality_summary.json
│   └── reference_direction_evidence.json
├── manifest.json
└── README_HANDOFF.md
```

## 7. Legacy producer filenames removed

The updated producer no longer emits `reference_pairs_external_unresolved.jsonl` or `citation_edges_external.jsonl`; it emits `reference_targets_unresolved.jsonl` directly in compliance with Data Contract v1.0.0.

Graph construction consumes canonical nodes and internal directed edges only. The unresolved-target dataset is verified and recorded for audit, but excluded from the graph. This workstream does not compute degree, degree distributions, PageRank, or HITS.

## 8. Run manifests and diagnostics

A `graph_manifest.json` in a successful `runs/` directory describes a graph that passed validation and was published. For `BLOCKED` or `FAILED` attempts, the pipeline may retain a diagnostic `graph_manifest.json` with the run under `failed/`; that diagnostic does not establish that a valid graph was published. Staging, successful runs, and failed-run diagnostics remain separate, and successful runs are not overwritten.
