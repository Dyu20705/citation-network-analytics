# Data Contract Proposal — AMiner DBLP-Citation V10 (v1.0.0)

**STATUS: SUPERSEDED** — Approved as [docs/data/data-contract-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md) (`v1.0.0`, approved by Project Lead `Dyu20705` on `2026-11-28`, `Asia/Ho_Chi_Minh`).

> [!IMPORTANT]
> This proposal is retained for historical context only. Do **not** use this draft as the canonical specification; refer to [docs/data/data-contract-v1.md](file:///d:/Src/citation-network-analytics/docs/data/data-contract-v1.md) as the single source of truth.

---

## 1. Scope & Purpose

This document proposes the canonical Data Contract (`v1.0.0`) between **Data Engineering (DE-05 / DE-06 / DE-07)** and downstream consumers (**Spark Graph Construction CG-EPIC**, **Hadoop MapReduce**, and **Ranking & Evaluation**).

- **Source Dataset:** AMiner DBLP-Citation-network V10 (`dblp-ref-0.json` .. `dblp-ref-3.json`).
- **Out of Scope:** Graph degree metrics, PageRank, HITS, ranking scores, or heuristic metadata enrichment (e.g., inferring missing abstracts or normalizing venue names).

---

## 2. Paper Identity Policy

| Property | Contract Rule |
|---|---|
| Canonical Field | `paper_id` (mapped from raw `id`) |
| Type | `string` (never coerced to integer/UUID object; preserved verbatim without trimming) |
| Validity | Must be present, non-null, `isinstance(id, str)`, and `id.strip() != ""` |
| Invalid ID Action | Hard-invalid record -> quarantined to `quarantine/records.jsonl` |
| Conflicting IDs | All occurrences of a `paper_id` with differing canonical JSON content are quarantined (`DUPLICATE_ID_CONFLICT`) and excluded from `papers_clean.jsonl` |

---

## 3. Canonical `PaperRecord` Schema (`papers_clean.jsonl`)

Every line in `papers_clean.jsonl` represents one unique, non-conflicting paper node:

```json
{
  "paper_id": "string (required, non-null)",
  "title": "string | null",
  "authors": ["string"] | null,
  "venue": "string | null",
  "year": "integer | null",
  "n_citation_source": "integer | null",
  "abstract": "string | null",
  "metadata_quality_flags": ["string (required, non-null)"],
  "extra_fields_json": "string | null"
}
```

### Field Definitions & Validation Rules

| Field | Raw Source | Nullable | Missing / Null / Empty / Invalid Policy |
|---|---|---|---|
| `paper_id` | `id` | **No** | Missing, `null`, non-string, or whitespace-only -> quarantine record. |
| `title` | `title` | Yes | Missing -> `null` (`MISSING_TITLE`); `null` -> `null` (`NULL_TITLE`); `""` -> `""` (`EMPTY_TITLE`); non-str -> `null` (`INVALID_TITLE_TYPE`). Never modified. |
| `authors` | `authors` | **Yes** | Missing -> `null` (`MISSING_AUTHORS`, observed 4x in V10); `null` -> `null` (`NULL_AUTHORS`); `[]` -> `[]` (`EMPTY_AUTHORS`); non-list or non-str element -> `null` (`INVALID_AUTHORS_TYPE`). |
| `venue` | `venue` | Yes | Missing -> `null` (`MISSING_VENUE`); `null` -> `null` (`NULL_VENUE`); `""` -> `""` (`EMPTY_VENUE`, observed 506,699x in V10); non-str -> `null` (`INVALID_VENUE_TYPE`). |
| `year` | `year` | Yes | Missing -> `null` (`MISSING_YEAR`); `null` -> `null` (`NULL_YEAR`); bool/non-int -> `null` (`INVALID_YEAR_TYPE`); int outside `[1800, 2030]` -> keep integer + flag `OUT_OF_RANGE_YEAR` (downstream year-adjusted ranking must filter on this flag). |
| `n_citation_source` | `n_citation` | Yes | Missing -> `null` (`MISSING_N_CITATION`); `null` -> `null` (`NULL_N_CITATION`); bool/non-int -> `null` (`INVALID_N_CITATION_TYPE`); `< 0` -> `null` (`NEGATIVE_N_CITATION`); `0` -> preserved as `0`. Named `n_citation_source` to distinguish AMiner's reported count from graph-computed in-degree. |
| `abstract` | `abstract` / `abtract` | Yes | See Section 4 (Abstract Alias Resolution). |
| `metadata_quality_flags` | Derived | **No** | Sorted, deduplicated `["string"]`; `[]` when no quality issues exist. |
| `extra_fields_json` | Unknown keys + `_raw_*` | Yes | `null` when no unknown/raw-error fields exist; otherwise canonical JSON-serialized string (`json.dumps(..., sort_keys=True)`) so Spark/Hadoop schemas remain statically typed. |

*Provenance trade-off:* `source_file` and `line_number` are mandatory in `quarantine/` outputs and omitted from `papers_clean.jsonl` to avoid ~150+ MB overhead on 3M+ nodes; `paper_id` uniquely identifies each record.

---

## 4. Abstract Alias Resolution (`abstract` vs `abtract`)

1. Only `abstract` present -> normalize as `abstract`.
2. Only `abtract` present -> map to `abstract` and add flag `ABSTRACT_FROM_ABTRACT_TYPO`.
3. Both `abstract` and `abtract` present:
   - Add flag `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`.
   - If identical -> use `abstract`.
   - If differing -> prefer non-empty valid string `abstract` (else `abtract`), preserve the other value inside `extra_fields_json`, and add `ABSTRACT_ABTRACT_CONFLICT` if both are non-empty and different.
4. Neither present -> `abstract: null` with flag `MISSING_ABSTRACT`.

---

## 5. Missing-Value Policy Summary

- **Missing key** -> `null` + `MISSING_<FIELD>` flag.
- **JSON `null`** -> `null` + `NULL_<FIELD>` flag.
- **Empty string `""` / empty array `[]`** -> preserved as `""` / `[]` + `EMPTY_<FIELD>` flag.
- **Numeric zero `0`** -> preserved as `0` with **no** error flag.
- **Invalid type** -> `null` + `INVALID_<FIELD>_TYPE` flag + raw value preserved in `extra_fields_json`.

---

## 6. Duplicate Policy

1. **Exact Duplicate Paper** (same `paper_id`, identical canonical JSON hash `json.dumps(obj, sort_keys=True, separators=(",", ":"))`): collapse to 1 canonical record in `papers_clean.jsonl`; increment `exact_duplicate_records`.
2. **Conflicting Duplicate Paper** (same `paper_id`, differing canonical JSON hash): **no first-wins/last-wins**. Quarantine **all** occurrences to `quarantine/records.jsonl` with `DUPLICATE_ID_CONFLICT`; exclude `paper_id` from `papers_clean.jsonl`.
3. **Duplicate Reference Within a Paper**: deduplicate to simple-graph semantics; keep first occurrence, quarantine subsequent occurrences in `quarantine/reference_entries.jsonl` with `DUPLICATE_REFERENCE`.
4. **Duplicate Directed Citation Edges**: prevented by deduplicating accepted papers (rule 1) and per-paper references (rule 3).

---

## 7. Citation Reference Semantics & Edge Direction

### Evidence Summary (AMiner DBLP V10)
- **Documentation ambiguity:** Some AMiner V10 table descriptions label `references` as `"citing papers' ID"`, whereas AMiner's V10 JSON examples and historical DBLP-Citation docs describe `references` as IDs of papers *referenced by* the current paper.
- **First-run statistical consistency (25,166,994 internal pairs):**
  - `paper_year > ref_year`: **95.91%** (`24,138,044`)
  - `paper_year == ref_year`: **3.39%** (`852,869`)
  - `paper_year < ref_year`: **0.70%** (`176,081`)
  - Combined `paper_year >= ref_year`: **99.30%** (vs only **4.09%** for the reverse interpretation).
  - `n_citation == 0` with non-empty `references`: **463,764** papers (consistent with uncited papers still having outgoing bibliographies).

### Contract Rule (Pending Project Lead Approval)
- **Recommended Convention:** `paper_id -> reference_id` maps to `citing_paper_id -> cited_paper_id`.
- **Gating Rule:** Until Project Lead formally approves this convention in DE-04, `reference_direction_status` MUST remain `"UNRESOLVED"`, only `reference_pairs_internal_unoriented.jsonl` (`{"paper_id", "reference_id"}`) may be emitted, and directed `citation_edges_internal.jsonl` generation is **BLOCKED**.

---

## 8. Internal vs Unresolved Reference Policy

- **Internal Reference:** Both `paper_id` and `reference_id` exist in the accepted canonical node set (`papers_clean.jsonl`). Emitted to `citation_edges_internal.jsonl` (when approved) or `reference_pairs_internal_unoriented.jsonl`.
- **Unresolved Reference Target:** `reference_id` is a valid non-self string ID not present in `papers_clean.jsonl` (either absent from raw dataset or quarantined due to `DUPLICATE_ID_CONFLICT`). **Never** fabricate a paper node. Emitted to `reference_targets_unresolved.jsonl` (preferred over `citation_edges_external.jsonl`, which overclaims external provenance).
- **Quarantined Reference Entries:** `INVALID_REFERENCE_ID`, `SELF_REFERENCE`, `DUPLICATE_REFERENCE`, `INVALID_REFERENCES_TYPE` -> `quarantine/reference_entries.jsonl`.

### Canonical Edge & Quarantine Schemas
- **Internal Directed Edge (`citation_edges_internal.jsonl`):** `{"citing_paper_id": "string", "cited_paper_id": "string"}`
- **Unresolved Reference (`reference_targets_unresolved.jsonl`):** `{"paper_id": "string", "reference_id": "string"}` (or `{"citing_paper_id": "string", "cited_paper_id": "string"}` when direction approved)
- **Paper Quarantine (`quarantine/records.jsonl`):** `{"reason": "string", "source_file": "string", "line_number": "integer", "paper_id": "string|null", "raw_record": "string"}`
- **Reference Quarantine (`quarantine/reference_entries.jsonl`):** `{"reason": "string", "paper_id": "string", "source_file": "string", "line_number": "integer", "reference_index": "integer|null", "raw_reference": "any"}`

---

## 9. Serialization, Quality, Manifest & Versioning

- **Format:** Plain-text UTF-8 JSONL (no BOM), `\n` line endings, 1 JSON object per physical line, splittable by Spark/Hadoop.
- **Determinism:** Input files sorted by filename; lines processed sequentially; `metadata_quality_flags` sorted; identical inputs + parser + contract version produce byte-identical data outputs.
- **Quality Summary (`reports/data_quality/quality_summary.json`):** Must include line reconciliation, reference reconciliation, field quality counts, aggregated `metadata_quality_flags` counts, `year` min/max, `n_citation` min/max/zero count, and `invariants_check`.
- **Manifest (`manifest.json`):** Must include `dataset_name`, `dataset_version`, `parser_version`, `data_contract_version`, `reference_direction_status`, `reference_direction_convention`, `input_files` (size, SHA-256, line count), `output_files` (record count, byte size, SHA-256), `processing_timestamp`, `processing_status`, and `known_warnings`.
- **Versioning:** Semantic versioning (`MAJOR.MINOR.PATCH`). Breaking schema/direction changes increment `MAJOR` and write to a new output version directory (e.g., `v2/`).
