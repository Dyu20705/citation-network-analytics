# Second Full Processing Run Readiness Checklist

**Status:** `CONTRACT APPROVED — READY FOR SECOND-RUN IMPLEMENTATION`  
**Authoritative Contract:** [data-contract-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md) (`v1.0.0`)  
**Approval Record:** Project Lead (`Dyu20705`) — `2026-11-28` (`Asia/Ho_Chi_Minh`)

> [!IMPORTANT]
> The second full processing run has **NOT** been executed yet, and second-run canonical output has **NOT** been generated. Contract approval unblocks implementation and testing, not downstream graph execution.

---

## 1. First-Run Outputs Remain Exploratory & Non-Canonical

The first full run at `data/processed/aminer_dblp_v10/v1/` was an exploratory/diagnostic run (`data_contract_version: null`, `reference_direction_status: "UNRESOLVED"`):

- `data/processed/aminer_dblp_v10/v1/manifest.json` (`data_contract_version: null`, `UNRESOLVED`)
- `data/processed/aminer_dblp_v10/v1/reference_pairs_internal_unoriented.jsonl` (unoriented intermediate pairs only)
- `data/processed/aminer_dblp_v10/v1/papers_clean.jsonl` (generated under pre-contract draft rules)

**Rules:**
- First-run `v1/` **MUST NOT** be treated as canonical `v1.0.0` output.
- First-run `v1/` **MUST NOT** be deleted or overwritten; the second full run **MUST** write to a new versioned output directory (e.g., `data/processed/aminer_dblp_v10/v2/` or `processed-v1/`).

---

## 2. Completed Approval Gates (DE-04)

- [x] **Approve Citation Direction (DE-04):** `paper_id -> reference_id` mapped to `citing_paper_id -> cited_paper_id` (`reference_direction_status: "RESOLVED"`), supported by [reference_direction_evidence.json](file:///d:/Src/citation-network-analytics/data/processed/aminer_dblp_v10/v1/reports/reference_direction_evidence.json) (99.30% `paper_year >= ref_year`, 463,764 `n_citation = 0` with non-empty `references`) — *Approved by Project Lead (`Dyu20705`) on `2026-11-28`*.
- [x] **Approve `PaperRecord` Schema (`data-contract-v1.md`):**
  - [x] `authors: array<string> | null` (missing remains `null`, accommodating the 4 `MISSING_AUTHORS` records).
  - [x] `extra_fields_json: string | null` (deterministically serialized with sorted keys on every canonical `PaperRecord`).
  - [x] `reference_targets_unresolved.jsonl` (`{"paper_id": "string", "reference_id": "string"}`, audit-only).
  - [x] Abstract alias resolution (`abstract` vs `abtract`), year/citation validation, duplicate handling, quarantine provenance, UTF-8 LF JSONL serialization, and `data_contract_version = 1.0.0`.
- [x] **Freeze Data Contract v1.0.0** in [data-contract-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md) and update [contract_decision_matrix.md](file:///d:/Src/citation-network-analytics/reports/data/contract_decision_matrix.md).

---

## 3. Pending Implementation Gates (Required Before Second Run)

- [ ] Update `scripts/aminer_v10/normalizer.py` to emit `extra_fields_json: string | null` consistently on every `papers_clean.jsonl` record (and flag empty string elements inside `authors` if any).
- [ ] Update `scripts/aminer_v10/pipeline.py` to aggregate `metadata_quality_flags` counts (including `ABSTRACT_FROM_ABTRACT_TYPO`, `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`, `ABSTRACT_ABTRACT_CONFLICT`, `OUT_OF_RANGE_YEAR`, `NEGATIVE_N_CITATION`) and `year` / `n_citation` min/max/zero stats into `reports/data_quality/quality_summary.json`.
- [ ] Update `scripts/aminer_v10/pipeline.py` to emit `reference_targets_unresolved.jsonl` (replacing `citation_edges_external.jsonl`) and place/reference `reference_direction_evidence.json` consistently with the handoff layout (`README_HANDOFF.md` + `manifest.json`).
- [ ] Add file logging (`logs/processing.log`) alongside console logging.
- [ ] Update unit tests in `tests/test_prepare_graph_data.py` to assert the approved `1.0.0` schema (`extra_fields_json`, `reference_targets_unresolved.jsonl`, summary aggregates).

---

## 4. Pending Execution Gates & Expected Second-Run Output Contract

Before starting the second full run:
- [ ] All unit tests pass (`pytest -v tests/test_prepare_graph_data.py`).
- [ ] Target output directory is a clean, new versioned directory (`data/processed/aminer_dblp_v10/v2/` or `processed-v1/`).
- [ ] CLI invoked with `--contract-direction paper_to_ref --data-contract-version 1.0.0`.
- [ ] Second full processing run executed and verified (not yet run).
- [ ] Final `manifest.json` verified to declare `"data_contract_version": "1.0.0"`, `"reference_direction_status": "RESOLVED"`, and `"reference_direction_convention": "citing_paper_id -> cited_paper_id"`.

Expected second-run canonical output layout (to be generated):
```text
<new-versioned-output-dir>/
├── papers_clean.jsonl                       # Canonical PaperRecord rows (with extra_fields_json)
├── citation_edges_internal.jsonl            # {"citing_paper_id", "cited_paper_id"} rows
├── reference_targets_unresolved.jsonl       # {"paper_id", "reference_id"} audit-only rows
├── quarantine/
│   ├── records.jsonl
│   └── reference_entries.jsonl
├── reports/
│   ├── data_quality/
│   │   └── quality_summary.json             # includes flag aggregates & year/n_citation stats
│   └── reference_direction_evidence.json
├── manifest.json                            # data_contract_version="1.0.0", status="RESOLVED"
└── README_HANDOFF.md                        # for Google Drive handoff to CG-01
```
