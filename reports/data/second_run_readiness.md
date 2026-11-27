# Second Full Processing Run Readiness Checklist

**Status:** `BLOCKED — WAITING FOR PROJECT LEAD APPROVAL (DE-04)`

---

## 1. First-Run Outputs Not Canonical

The first full run at `data/processed/aminer_dblp_v10/v1/` was an exploratory/diagnostic run (`data_contract_version: null`, `reference_direction_status: "UNRESOLVED"`). It **MUST NOT** be treated as the final canonical handoff for Spark Graph Construction:

- `data/processed/aminer_dblp_v10/v1/manifest.json` (`data_contract_version: null`, `UNRESOLVED`)
- `data/processed/aminer_dblp_v10/v1/reference_pairs_internal_unoriented.jsonl` (unoriented intermediate pairs only)
- `data/processed/aminer_dblp_v10/v1/papers_clean.jsonl` (generated under pre-contract draft rules)

*Do not delete or overwrite `v1/` until the second run is ready to publish to a new versioned directory (e.g., `v2/` or `processed-v1/` after contract sign-off).*

---

## 2. Decisions Requiring Project Lead Approval Before Second Run

- [ ] **Approve Citation Direction (DE-04):** Confirm `paper_id -> reference_id` maps to `citing_paper_id -> cited_paper_id` based on [reference_direction_evidence.json](file:///d:/Src/citation-network-analytics/data/processed/aminer_dblp_v10/v1/reports/reference_direction_evidence.json) (99.30% `paper_year >= ref_year`, 463,764 `n_citation = 0` with non-empty `references`).
- [ ] **Approve `PaperRecord` Schema (`data-contract-proposal-v1.md`):**
  - [ ] Confirm `authors: ["string"] | null` (accommodating the 4 `MISSING_AUTHORS` records).
  - [ ] Confirm `extra_fields_json: string | null` for Spark static schema compatibility.
  - [ ] Confirm `reference_targets_unresolved.jsonl` (or `citation_edges_external.jsonl`) naming.
- [ ] **Freeze Data Contract v1.0.0** in `docs/data/data-contract-v1.md` and update Issue #6.

---

## 3. Required Implementation Changes Before Second Run

*(Do not implement until Project Lead approves the contract; list for the implementation PR after approval)*

- [ ] Update `normalizer.py` to emit `extra_fields_json: string | null` consistently on every `papers_clean.jsonl` record (and flag empty string elements inside `authors` if any).
- [ ] Update `pipeline.py` to aggregate `metadata_quality_flags` counts (including `ABSTRACT_FROM_ABTRACT_TYPO`, `HAS_EXTRA_FIELDS`) and `year` / `n_citation` min/max/zero stats into `reports/data_quality/quality_summary.json`.
- [ ] Align unresolved reference filename (`reference_targets_unresolved.jsonl`) and copy/place `reference_direction_evidence.json` consistently with the Google Drive handoff layout (`README_HANDOFF.md` + `manifest.json`).
- [ ] Add file logging (`logs/processing.log`) alongside console logging.
- [ ] Update unit tests in `tests/test_prepare_graph_data.py` to assert the frozen `1.0.0` schema and new summary fields.

---

## 4. Pre-Run Validation & Expected Second-Run Output Contract

Before starting the second full run:
- [ ] All unit tests pass (`pytest -v tests/test_prepare_graph_data.py`).
- [ ] Target output directory is clean or versioned (`data/processed/aminer_dblp_v10/v2/` or `processed-v1/`).
- [ ] CLI invoked with `--contract-direction paper_to_ref --data-contract-version 1.0.0`.

Expected second-run canonical outputs:
```text
<output-dir>/
├── papers_clean.jsonl                       # 3,079,007 canonical PaperRecord rows
├── citation_edges_internal.jsonl            # 25,166,994 {"citing_paper_id", "cited_paper_id"} rows
├── reference_targets_unresolved.jsonl       # 0 rows (verified by invariant)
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
