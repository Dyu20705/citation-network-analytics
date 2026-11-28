# First Full Processing Run Audit — AMiner DBLP-Citation V10

**Audit Date:** 2026-11-27  
**Audited Run Output:** `data/processed/aminer_dblp_v10/v1/` (exploratory pre-contract run; **not** canonical `v1.0.0`)  
**Manifest Timestamp:** `2026-11-27T15:07:20.021680+00:00`  
**Parser Version:** `1.0.0` (`scripts/prepare_graph_data.py`, `scripts/aminer_v10/*`)  
**Subsequent Approved Contract:** [data-contract-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md) (`v1.0.0`, approved `2026-11-28`)

---

## 1. Executive Summary

The first full processing run of AMiner DBLP-Citation-network V10 completed with `processing_status: "SUCCESS"` across all 4 raw JSONL files (~4.38 GB total) and passed all 4 automated reconciliation invariants (`invariants_check.all_passed = true`).

**Key Confirmed Findings:**
- **3,079,007** physical lines were processed with **0** blank lines, **0** malformed JSON lines, **0** invalid IDs, and **0** duplicate/conflicting paper IDs.
- **25,166,994** reference entries were processed; **100%** (`25,166,994`) resolved to internal accepted papers within the 3,079,007 node set, with **0** unresolved/external targets, **0** self-references, and **0** duplicate references within a paper.
- **Metadata completeness gaps** were observed in `authors` (4 missing), `venue` (506,699 empty strings `""`, 16.46%), `abstract` (530,475 missing, 17.23%), and `references` (362,865 missing + 212,019 empty `[]`, 18.67%).
- **Citation direction** remains `UNRESOLVED` pending DE-04 Project Lead approval, though statistical evidence strongly favors `paper_id -> reference_id` (`citing_paper_id -> cited_paper_id`) with **99.30%** year-ordering consistency (`paper_year >= ref_year`) across all 25,166,994 pairs.

**Overall Assessment:** The first run is **diagnostically sound** for understanding V10's structure, was generated under pre-contract draft rules, and **must NOT be treated or retroactively labeled as the canonical `v1.0.0` handoff**. Following Project Lead approval of [data-contract-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md) on `2026-11-28`, the implementation gaps identified in Section 5 must be resolved before running the second full processing run into a new versioned output directory.

---

## 2. Implementation Review (`scripts/aminer_v10/`)

Reviewed files:
- [scripts/prepare_graph_data.py](file:///d:/Src/citation-network-analytics/scripts/prepare_graph_data.py)
- [scripts/aminer_v10/pipeline.py](file:///d:/Src/citation-network-analytics/scripts/aminer_v10/pipeline.py)
- [scripts/aminer_v10/normalizer.py](file:///d:/Src/citation-network-analytics/scripts/aminer_v10/normalizer.py)
- [scripts/aminer_v10/sqlite_index.py](file:///d:/Src/citation-network-analytics/scripts/aminer_v10/sqlite_index.py)

### Strengths Verified
- **Bounded-RAM Streaming:** Reads raw files line-by-line in binary mode (`rb`), decodes UTF-8 per line (stripping optional BOM on line 1), and uses a disk-backed SQLite index (`PRAGMA cache_size=-65536`, ~64 MiB cap) across 2 sequential passes.
- **No Silent Coercion / No Silent Drops:** Preserves `0`, `""`, and `[]`; distinguishes missing vs `null` vs `empty` via `metadata_quality_flags`; quarantines malformed records and conflicting IDs without first-wins/last-wins.
- **Atomic Staging:** Writes to a `.staging_<id>` directory and renames to the target output directory only after all invariants pass.

### Limitations & Risks Identified
1. **No aggregate counters for `metadata_quality_flags` in `quality_summary.json`:** Flags such as `ABSTRACT_FROM_ABTRACT_TYPO`, `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`, `ABSTRACT_ABTRACT_CONFLICT`, and `HAS_EXTRA_FIELDS` are emitted per record in `papers_clean.jsonl`, but `quality_summary.json` does not aggregate them. Consequently, the first-run summary does not report how many records (if any) used `abtract` or had unknown fields.
2. **Untyped `extra_fields` dictionary:** `normalizer.py` omits `extra_fields` when empty and writes an arbitrary-key JSON object when non-empty. Downstream Spark `spark.read.json(schema=...)` cannot statically type an arbitrary-key struct cleanly without `MAP<STRING, STRING>` or a JSON-encoded string (`extra_fields_json`).
3. **No min/max/distribution stats for `year` and `n_citation`:** `quality_summary.json` tracks validity counts (`3,079,007` valid for both) but does not record `min`, `max`, or percentile/bucket distributions.
4. **No persisted processing log file:** Logs are written only to stderr/console, not saved to `logs/processing.log` inside the run output.
5. **Naming of `citation_edges_external.jsonl`:** In `pipeline.py`, when `--contract-direction` is enabled, unresolved targets are written to `citation_edges_external.jsonl`. Calling missing/quarantined targets "external" overclaims what the data proves; `unresolved` is more accurate.
6. **Empty string elements inside `authors`:** `normalizer.py` checks `isinstance(a, str)` for each author element, but does not flag empty/whitespace-only author strings `""`.
7. **Location of `reference_direction_evidence.json`:** Currently written under `reports/reference_direction_evidence.json`, whereas the proposed Google Drive handoff layout expects it at the root of `processed-v1/` (or referenced consistently in `manifest.json`).

---

## 3. First-Run Output Inspection

Inspected artifacts in `data/processed/aminer_dblp_v10/v1/`:
- `manifest.json` (2,981 bytes)
- `papers_clean.jsonl` (3,493,211,273 bytes; 3,079,007 records)
- `reference_pairs_internal_unoriented.jsonl` (2,743,202,346 bytes; 25,166,994 records)
- `reference_pairs_external_unresolved.jsonl` (0 bytes; 0 records)
- `quarantine/records.jsonl` (0 bytes; 0 records)
- `quarantine/reference_entries.jsonl` (0 bytes; 0 records)
- `reports/data_quality/quality_summary.json` (1,916 bytes)
- `reports/reference_direction_evidence.json` (1,883 bytes)

### Sampled Record Conformance
Sampled the first 5 records of `papers_clean.jsonl` and `reference_pairs_internal_unoriented.jsonl`:
- `papers_clean.jsonl` records conform to the expected JSONL structure (`paper_id`, `title`, `authors`, `venue`, `year`, `n_citation_source`, `abstract`, `metadata_quality_flags`).
- Numeric zero is preserved (`n_citation_source: 0`), empty venue is preserved (`venue: ""` with `"EMPTY_VENUE"`), and missing optional fields are `null` with explicit flags (`"MISSING_ABSTRACT"`, `"MISSING_REFERENCES"`).
- `reference_pairs_internal_unoriented.jsonl` records use neutral keys `{"paper_id": "...", "reference_id": "..."}` with no premature directed-edge claim.

---

## 4. Statistical Reconciliation

### 4.1 Input Files & Physical Line Reconciliation
| Input File | Size (bytes) | Physical Lines |
|---|---:|---:|
| `dblp-ref-0.json` | 1,293,823,315 | 1,000,000 |
| `dblp-ref-1.json` | 1,524,492,609 | 1,000,000 |
| `dblp-ref-2.json` | 1,467,129,164 | 1,000,000 |
| `dblp-ref-3.json` | 95,898,307 | 79,007 |
| **Total** | **4,381,343,395** | **3,079,007** |

Reconciliation:
```text
total_physical_lines (3,079,007)
  = blank_lines (0)
  + malformed_json_records (0)
  + invalid_json_type_records (0)
  + missing_or_invalid_paper_id_records (0)
  + accepted_unique_papers (3,079,007)
  + exact_duplicate_records (0)
  + conflicting_duplicate_records (0)
  = 3,079,007  [EXACT MATCH]
```

### 4.2 Field-Level Completeness (across 3,079,007 papers)
| Field | Valid | Missing | Null | Empty (`""` / `[]`) | Invalid Type / Out-of-Range |
|---|---:|---:|---:|---:|---:|
| `title` | 3,079,007 | 0 | 0 | 0 | 0 |
| `authors` | 3,079,003 | **4** | 0 | 0 | 0 |
| `venue` | 2,572,308 | 0 | 0 | **506,699** | 0 |
| `year` | 3,079,007 | 0 | 0 | — | 0 |
| `n_citation` | 3,079,007 | 0 | 0 | — | 0 |
| `abstract` | 2,548,532 | **530,475** | 0 | 0 | 0 |
| `references` | 2,504,123 | **362,865** | 0 | **212,019** | 0 |

*Unverified in first-run summary:* `year` min/max distribution, `n_citation` min/max/percentiles, count of `abtract` vs `abstract`, and count of `extra_fields` (not aggregated in `quality_summary.json`).

### 4.3 Reference Entry Reconciliation
```text
total_reference_entries (25,166,994)
  = internal_reference_pairs (25,166,994)
  + external_unresolved_reference_pairs (0)
  + invalid_reference_entries (0)
  + duplicate_reference_occurrences (0)
  + self_reference_occurrences (0)
  = 25,166,994  [EXACT MATCH]
```

### 4.4 Reference Direction Evidence
- **Comparable records** (`n_citation >= 0` and `references` is a list): `2,716,142`
  - `len(references) == n_citation`: `127,899` (**4.71%**)
  - `len(references) > n_citation`: `1,000,904` (**36.85%**)
  - `len(references) < n_citation`: `1,587,339` (**58.44%**)
  - `n_citation == 0` with non-empty `references`: **463,764** papers
  - `n_citation > 0` with empty/missing `references`: **320,398** papers
- **Year ordering across all 25,166,994 internal pairs** (100% have both years):
  - `paper_year > ref_year`: `24,138,044` (**95.91%**)
  - `paper_year == ref_year`: `852,869` (**3.39%**)
  - `paper_year < ref_year`: `176,081` (**0.70%**)
  - Combined `paper_year >= ref_year`: **99.30%**

---

## 5. Risks Requiring Correction Before Second Full Run

1. **DE-04 Direction Approval (Resolved Post-Audit on 2026-11-28):** At the time of the first run, Project Lead approval of `paper_id -> reference_id` as `citing_paper_id -> cited_paper_id` was pending. This decision has since been approved in [data-contract-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md), unblocking the second-run implementation.
2. **Schema Alignment on `authors` Nullability & `extra_fields_json`:** Issue #6's original proposal listed `"authors": ["string"]` without `null`, yet 4 real papers have `MISSING_AUTHORS` (`authors: null`). Approved Contract `1.0.0` sets `authors: array<string> | null` and `extra_fields_json: string | null`.
3. **Summary Completeness:** `quality_summary.json` should aggregate `metadata_quality_flags` counts (including `abtract` typo and `extra_fields` counts) and basic `year`/`n_citation` min/max/zero stats so future runs are auditable without rescanning 3M records.
4. **Terminology Alignment:** Rename `citation_edges_external.jsonl` to `reference_targets_unresolved.jsonl` (approved in Contract `1.0.0`) so unresolved targets are not mislabeled as external.
