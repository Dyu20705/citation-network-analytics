# Data Contract Decision Matrix — AMiner DBLP-Citation V10

**Status:** Proposal for DE-04 Review  
**Companion Contract:** [data-contract-proposal-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-proposal-v1.md)

---

## 1. Decision Comparison Table

| Decision | Recommended option | Alternatives | Evidence | Reason | Downstream impact |
|---|---|---|---|---|---|
| **D1. Citation edge direction** *(Requires Project Lead Approval)* | `paper_id -> reference_id` mapped to `citing_paper_id -> cited_paper_id` | (A) Keep `UNRESOLVED` unoriented pairs only; (B) Reverse `reference_id -> paper_id` | **Observed:** 99.30% of 25,166,994 internal pairs have `paper_year >= ref_year` (95.91% strictly greater, 3.39% equal, 0.70% less); 463,764 papers have `n_citation = 0` with non-empty `references`. Reverse has only 4.09% year consistency. | Matches bibliography semantics and 99.30% temporal ordering; statistical consistency is strong, though formal DE-04 sign-off is still required. | Unblocks Spark Graph Construction (CG-EPIC) and Hadoop MapReduce PageRank/HITS/in-degree computation. |
| **D2. `authors` nullability** *(Requires Project Lead Approval)* | `["string"] \| null` (nullable array of strings) | (A) Coerce missing `authors` to `[]` (Issue #6 example); (B) Drop the 4 papers | **Observed:** 4 of 3,079,007 papers lack `authors` (`MISSING_AUTHORS`); 0 have `EMPTY_AUTHORS`. | Preserves distinction between missing metadata and an empty author list without dropping valid citation nodes. | Spark/Hadoop readers must declare `authors` as nullable `ARRAY<STRING>`. |
| **D3. `extra_fields` representation** | `extra_fields_json: string \| null` (JSON-serialized string) | (A) Dynamic JSON object `extra_fields: {...}` (current v1 script); (B) Drop unknown fields | **Confirmed:** Spark static schemas cannot cleanly type arbitrary-key objects with mixed value types; dropping fields violates no-silent-loss. | Guarantees static Spark/Hadoop schema stability across all 3M+ rows while preserving unknown keys and `_raw_*` values. | Spark reads a fixed `STRING` column (`null` for normal rows); zero schema inference needed. |
| **D4. Unresolved target naming** | `reference_targets_unresolved.jsonl` | Keep `citation_edges_external.jsonl` (Issue #6/#9) | **Observed:** 0 unresolved targets in V10 first run, but any target absent from `papers_clean.jsonl` could be missing or quarantined (`DUPLICATE_ID_CONFLICT`). | Calling missing targets "external" overclaims provenance; "unresolved" is semantically exact. | Minor filename update in DE-07 / CG-01 input validation contract. |
| **D5. `abtract` vs `abstract` resolution** | Map `abtract` -> `abstract` with `ABSTRACT_FROM_ABTRACT_TYPO`; preserve conflict in `extra_fields_json` | (A) Drop `abtract`; (B) Keep two separate columns in canonical schema | **Confirmed:** AMiner V10 reference docs mention `abtract`; 800-line raw sample showed `abstract`; aggregate typo count was unverified in first-run summary. | Single canonical `abstract` field for downstream consumers without silent overwrite or data loss. | Downstream sees one `abstract` column; aggregate count added to `quality_summary.json`. |
| **D6. Year & citation count validation** | Preserve `year` (flag `OUT_OF_RANGE_YEAR` outside `[1800, 2030]`); set negative `n_citation` to `null` + flag; keep `0` | (A) Drop out-of-range papers; (B) Coerce invalid/negative values to `0` | **Observed:** All 3,079,007 V10 papers have valid `year` in `[1800, 2030]` and `n_citation >= 0`. | Keeps graph nodes intact while allowing year-adjusted ranking to filter on `metadata_quality_flags`. | Ranking jobs can filter `!array_contains(metadata_quality_flags, 'OUT_OF_RANGE_YEAR')`. |
| **D7. Duplicate & conflict policy** | Collapse exact duplicates (1 copy); quarantine **all** versions of conflicting IDs (`DUPLICATE_ID_CONFLICT`) | (A) First-wins or last-wins on conflict; (B) Fail entire pipeline on conflict | **Confirmed:** First-wins/last-wins causes silent data corruption; **Observed:** 0 duplicates/conflicts in V10 first run. | Guarantees every `paper_id` in `papers_clean.jsonl` is unambiguous and deterministic. | Graph Construction receives guaranteed-unique `paper_id` nodes. |
| **D8. Canonical node provenance** | Omit `source_file`/`line_number` from `papers_clean.jsonl`; require them in `quarantine/*` | Include `source_file` and `line_number` on every record in `papers_clean.jsonl` | **Confirmed:** Adding 2 fields to 3,079,007 JSONL lines adds ~150+ MB to `papers_clean.jsonl` and Drive handoff. | `paper_id` uniquely identifies accepted records; quarantine files carry full raw line + file + line pointers. | Keeps `papers_clean.jsonl` lean (~3.49 GB) for Spark/Hadoop and Google Drive transfer. |
| **D9. Storage format** | Plain-text UTF-8 JSONL (no BOM, `\n`) | (A) Gzip-compressed JSONL; (B) Parquet | **Confirmed:** Single-stream `.jsonl.gz` is non-splittable in Hadoop/Spark; Parquet requires extra dependencies (PyArrow) in DE stage. | Splittable by HDFS/Spark out of the box, standard-library only, and human-inspectable. | Direct compatibility with Spark `spark.read.json()` and Hadoop MapReduce. |

---

## 2. Epistemic Classification

- **Confirmed Facts:**
  - `manifest.json` and `quality_summary.json` confirm 3,079,007 unique papers, 25,166,994 internal reference pairs, 0 duplicates, 0 malformed lines, and 0 unresolved references in the first full run.
  - `scripts/aminer_v10/normalizer.py` currently outputs `authors: null` for `MISSING_AUTHORS` and omits `extra_fields` when empty.
- **Observed Dataset Properties:**
  - 4 papers missing `authors`; 506,699 papers with `venue == ""`; 530,475 papers missing `abstract`; 362,865 missing `references`; 212,019 with `references == []`.
  - 99.30% of 25,166,994 internal pairs satisfy `paper_year >= ref_year`; 463,764 papers have `n_citation == 0` with non-empty `references`.
- **Unverified Assumptions / Gaps:**
  - Exact count of `abtract` vs `abstract` and `extra_fields` occurrences across all 3,079,007 records was not aggregated in `quality_summary.json` during run 1.
  - Exact `min`/`max` of `year` and `n_citation` distributions were not recorded in `quality_summary.json`.
- **Decisions Requiring Explicit Project Lead Approval:**
  - **D1** (Citation edge direction `paper_id -> reference_id` as `citing_paper_id -> cited_paper_id`).
  - **D2** (`authors` nullability `["string"] | null` vs Issue #6).
  - **D3** (`extra_fields_json` string field) and **D4** (`reference_targets_unresolved.jsonl` naming).
