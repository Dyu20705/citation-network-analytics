# Canonical Data Contract — AMiner DBLP-Citation V10 (v1.0.0)

**Status:** `APPROVED`  
**Contract Version:** `1.0.0` (`data_contract_version = 1.0.0`)  
**Approver:** Project Lead (`Dyu20705`)  
**Approval Date:** `2026-11-28`  
**Timezone:** `Asia/Ho_Chi_Minh` (`+07:00`)  
**Approval Scope:** DE-04 canonical data schema, normalization policies, citation semantics, duplicate policies, unresolved-reference handling, and serialization.  
**Decision Record:** [contract_decision_matrix.md](file:///d:/Src/citation-network-analytics/reports/data/contract_decision_matrix.md)

> [!NOTE]
> This document is the single authoritative source of truth for AMiner DBLP-Citation V10 canonical data exchange. Downstream compatibility alignment across Ngọc Bảo (`VuNgNgocBao04` — DE), Đức Hiếu (`DHieu2105` — Graph Construction), Tuân Ngô (`vantuann205` — MapReduce), and Hoàng Phong (`punnohoang` — Ranking, Prediction & Evolution) is tracked separately from Project Lead (`Dyu20705`) approval.

---

## 1. Scope & Purpose

This contract defines the canonical data interface (`v1.0.0`) between **Data Engineering (DE-05 / DE-06 / DE-07)** and downstream consumers (**Spark Graph Construction CG-EPIC**, **Hadoop MapReduce**, and **Ranking & Evaluation**).

- **Source Dataset:** AMiner DBLP-Citation-network V10 (`dblp-ref-0.json` .. `dblp-ref-3.json`).
- **In Scope:** Canonical paper nodes, directed internal citation edges, audit-only unresolved reference pairs, quarantine schemas, quality reporting, manifest requirements, and JSONL serialization rules.
- **Out of Scope:** Graph degree metrics (`in_degree`, `out_degree`), PageRank, HITS, ranking scores, or heuristic metadata enrichment (e.g., inferring missing abstracts or normalizing venue names).

---

## 2. Paper Identity Policy

| Property | Contract Rule |
|---|---|
| Canonical Field | `paper_id` (mapped from raw `id`) |
| Type | `string` (never coerced to integer/UUID object; preserved verbatim without trimming) |
| Validity | Must be present, non-null, `isinstance(id, str)`, and `id.strip() != ""` |
| Invalid ID Action | Hard-invalid record quarantined to `quarantine/records.jsonl` |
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

### Field-by-Field Validation Rules

| Field | Raw Source | Nullable | Validation & Normalization Policy |
|---|---|---|---|
| `paper_id` | `id` | **No** | Missing, `null`, non-string, or whitespace-only -> quarantine record to `quarantine/records.jsonl`. Preserved verbatim. |
| `title` | `title` | Yes | Missing -> `null` (`MISSING_TITLE`); `null` -> `null` (`NULL_TITLE`); `""` -> `""` (`EMPTY_TITLE`); non-string -> `null` (`INVALID_TITLE_TYPE`, raw value preserved in `extra_fields_json`). Never modified. |
| `authors` | `authors` | **Yes** | `array<string> \| null`. Missing -> `null` (`MISSING_AUTHORS`); `null` -> `null` (`NULL_AUTHORS`); `[]` -> `[]` (`EMPTY_AUTHORS`); non-list or non-string element -> `null` (`INVALID_AUTHORS_TYPE`, raw value preserved in `extra_fields_json`). Missing `authors` must remain `null`, never auto-converted to `[]`. |
| `venue` | `venue` | Yes | Missing -> `null` (`MISSING_VENUE`); `null` -> `null` (`NULL_VENUE`); `""` -> `""` (`EMPTY_VENUE`); non-string -> `null` (`INVALID_VENUE_TYPE`, raw value preserved in `extra_fields_json`). |
| `year` | `year` | Yes | Integer or `null`. Boolean values (`true`/`false`) are excluded from integer validation (`INVALID_YEAR_TYPE`). Missing -> `null` (`MISSING_YEAR`); `null` -> `null` (`NULL_YEAR`); non-integer -> `null` (`INVALID_YEAR_TYPE`, raw value preserved in `extra_fields_json`). Integers outside `[1800, 2030]` remain preserved as integers with flag `OUT_OF_RANGE_YEAR`; downstream year-adjusted ranking must exclude records carrying `OUT_OF_RANGE_YEAR`. |
| `n_citation_source` | `n_citation` | Yes | Integer or `null`. Boolean values (`true`/`false`) are excluded from integer validation (`INVALID_N_CITATION_TYPE`). Missing -> `null` (`MISSING_N_CITATION`); `null` -> `null` (`NULL_N_CITATION`); non-integer -> `null` (`INVALID_N_CITATION_TYPE`, raw value preserved in `extra_fields_json`); `< 0` -> `null` (`NEGATIVE_N_CITATION`); `0` -> preserved as `0` with no error flag. Represents AMiner source metadata, not graph-computed in-degree. |
| `abstract` | `abstract` / `abtract` | Yes | `string \| null`. Resolved per Section 5 (Abstract Alias Resolution). |
| `metadata_quality_flags` | Derived | **No** | Sorted, deduplicated `array<string>`; `[]` when no quality issues exist. |
| `extra_fields_json` | Unknown keys + raw invalid values | Yes | `string \| null`. Every canonical `PaperRecord` must include this field. `null` when no extra fields exist; otherwise deterministically serialized JSON string with sorted keys (`json.dumps(..., sort_keys=True)`). Preserves unknown source fields and raw invalid values without exposing arbitrary nested structures as dynamically inferred Spark schemas. |

### Provenance Policy (D8)

- Do **not** add `source_file` and `line_number` to every canonical `PaperRecord` in `papers_clean.jsonl` (avoids unnecessary storage overhead across more than three million canonical records).
- `paper_id` uniquely identifies each accepted record.
- Full provenance (`source_file`, `line_number`, `raw_record`) is mandatory in quarantine records (`quarantine/records.jsonl` and `quarantine/reference_entries.jsonl`).

---

## 4. Missing / Null / Empty / Invalid Policy

The canonical schema strictly preserves semantic distinctions across missingness and emptiness states:

- **Missing key** -> `null` + `MISSING_<FIELD>` flag.
- **JSON `null`** -> `null` + `NULL_<FIELD>` flag.
- **Empty string `""` / empty array `[]`** -> preserved as `""` / `[]` + `EMPTY_<FIELD>` flag.
- **Numeric zero `0`** -> preserved as `0` with **no** error flag.
- **Invalid type** -> `null` + `INVALID_<FIELD>_TYPE` flag + raw value preserved in `extra_fields_json`.

---

## 5. Abstract Alias Resolution (`abstract` vs `abtract`)

Canonical field: `abstract: string | null`. Neither source value may be silently discarded.

1. Only `abstract` exists -> preserve it as `abstract` (applying standard string/null/empty validation).
2. Only `abtract` exists -> map it to `abstract` and add flag `ABSTRACT_FROM_ABTRACT_TYPO`.
3. Both exist and match -> prefer `abstract` and add flag `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`.
4. Both exist and differ -> prefer a valid non-empty `abstract`; otherwise use `abtract`. Preserve the alternative value in `extra_fields_json`, and add flag `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`.
5. Add flag `ABSTRACT_ABTRACT_CONFLICT` when both are non-empty and differ.
6. Neither exists -> `abstract: null` with flag `MISSING_ABSTRACT`.

---

## 6. Duplicate Handling

1. **Exact Duplicate Paper:**
   - Determine equality using canonical JSON serialization and hash.
   - Keep one canonical record in `papers_clean.jsonl`.
   - Increment `exact_duplicate_records`.
2. **Conflicting Duplicate ID:**
   - Quarantine **every** occurrence of the conflicting ID to `quarantine/records.jsonl` with reason `DUPLICATE_ID_CONFLICT`.
   - Exclude the entire conflicting ID from canonical nodes (`papers_clean.jsonl`).
   - **Never** use first-wins or last-wins.
3. **Duplicate Reference Within a Paper:**
   - Keep one occurrence in the accepted edge representation.
   - Quarantine subsequent duplicate occurrences to `quarantine/reference_entries.jsonl` with reason `DUPLICATE_REFERENCE`.
   - Preserve occurrence counts in quality reports (`reports/data_quality/quality_summary.json`).
4. **Self-References & Invalid References:**
   - Self-references (`paper_id == reference_id`) and invalid references (`INVALID_REFERENCE_ID`, `INVALID_REFERENCES_TYPE`) must be excluded from edge outputs and quarantined to `quarantine/reference_entries.jsonl` with explicit reason codes and reconciliation counts.

---

## 7. Citation Direction & Empirical Evidence

### Approved Convention (D1)

```text
paper_id -> reference_id
           |
           v
citing_paper_id -> cited_paper_id
```

- **Meaning:** Paper A references Paper B means **Paper A cites Paper B**.
- **Manifest Fields:**
  ```json
  {
    "reference_direction_status": "RESOLVED",
    "reference_direction_convention": "citing_paper_id -> cited_paper_id"
  }
  ```

### Empirical Evidence Preserved in Contract

Across **25,166,994** internal reference pairs in AMiner DBLP-Citation V10:
- `paper_year > ref_year`: **95.91%** (`24,138,044`)
- `paper_year == ref_year`: **3.39%** (`852,869`)
- `paper_year < ref_year`: **0.70%** (`176,081`)
- Combined temporal consistency (`paper_year >= ref_year`): **99.30%**
- **463,764** papers have `n_citation = 0` while `references` is non-empty.

> [!IMPORTANT]
> These measurements are strong empirical support, not mathematical proof of direction. Project Lead approval (`2026-11-28`) makes `citing_paper_id -> cited_paper_id` authoritative for this project.

---

## 8. Internal & Unresolved Reference Policies

- **Internal Directed Citation Edges (`citation_edges_internal.jsonl`):**
  - Both `citing_paper_id` and `cited_paper_id` exist in the accepted canonical node set (`papers_clean.jsonl`).
  - Deduplicated to simple-graph semantics (no duplicate directed edges, no self-loops).
  - Schema:
    ```json
    {
      "citing_paper_id": "string",
      "cited_paper_id": "string"
    }
    ```
- **Unresolved References (`reference_targets_unresolved.jsonl`):**
  - Canonical filename: `reference_targets_unresolved.jsonl` (do **not** use `citation_edges_external.jsonl` as the authoritative name).
  - Rationale: A missing reference target does not prove that it is an external paper; it may simply be absent or quarantined (`DUPLICATE_ID_CONFLICT`) from the dataset.
  - Schema:
    ```json
    {
      "paper_id": "string",
      "reference_id": "string"
    }
    ```
  - **Audit-Only Rule:** This dataset is audit-only and must **never** create graph nodes or internal graph edges.

---

## 9. Quarantine Schemas

- **Paper Quarantine (`quarantine/records.jsonl`):**
  ```json
  {
    "reason": "string",
    "source_file": "string",
    "line_number": 1,
    "paper_id": "string",
    "raw_record": "string"
  }
  ```
  *(Note: `paper_id` may be `null` when missing or unparseable in malformed records; `line_number` is a 1-based integer.)*
- **Reference Quarantine (`quarantine/reference_entries.jsonl`):**
  ```json
  {
    "reason": "string",
    "paper_id": "string",
    "source_file": "string",
    "line_number": 1,
    "reference_index": 0,
    "raw_reference": "any"
  }
  ```
  *(Note: `reference_index` is an integer or `null` when `references` itself has an invalid type.)*

---

## 10. Quality Report & Manifest Requirements

### Quality Report (`reports/data_quality/quality_summary.json`)

Must include:
- Line reconciliation (`total_physical_lines = blank_lines + malformed_json_records + invalid_json_type_records + missing_or_invalid_paper_id_records + accepted_unique_papers + exact_duplicate_records + conflicting_duplicate_records`).
- Reference reconciliation (`total_reference_entries = internal_reference_pairs + unresolved_reference_pairs + invalid_reference_entries + duplicate_reference_occurrences + self_reference_occurrences`).
- Field quality counts (`valid`, `missing`, `null`, `empty`, `invalid_type`, and out-of-range/negative counts where applicable).
- Aggregated `metadata_quality_flags` counts (including `ABSTRACT_FROM_ABTRACT_TYPO`, `BOTH_ABSTRACT_AND_ABTRACT_PRESENT`, `ABSTRACT_ABTRACT_CONFLICT`, `OUT_OF_RANGE_YEAR`, `NEGATIVE_N_CITATION`, etc.).
- `year` min/max statistics and `n_citation` min/max/zero counts.
- `invariants_check` with explicit boolean pass/fail status.

### Manifest (`manifest.json`)

Must include:
- `dataset_name`, `dataset_version`, `parser_version`
- `data_contract_version`: `"1.0.0"`
- `reference_direction_status`: `"RESOLVED"`
- `reference_direction_convention`: `"citing_paper_id -> cited_paper_id"`
- `input_files` (filename, byte size, SHA-256, line count)
- `output_files` (filename, record count, byte size, SHA-256)
- `processing_timestamp`, `processing_status`, and `known_warnings`

---

## 11. JSONL Serialization Requirements (D9)

- **Format:** Plain-text UTF-8 JSONL.
- **Encoding & Line Endings:** No BOM; LF (`\n`) line endings; exactly one JSON object per physical line.
- **Splittability:** Plain text, splittable for Hadoop MapReduce and Apache Spark. Do **not** use a single monolithic gzip stream as the default Hadoop/Spark input.
- **Identifier Fidelity:** String identifiers (`paper_id`, `citing_paper_id`, `cited_paper_id`, `reference_id`) preserved verbatim.
- **Determinism:** Deterministic output given identical input, parser version, and contract version (input files sorted by filename, sequential line processing, sorted `metadata_quality_flags`, sorted keys in `extra_fields_json`).

---

## 12. Versioning Policy (D10)

- Current authoritative version: `data_contract_version = 1.0.0` (Semantic Versioning `MAJOR.MINOR.PATCH`).
- Breaking changes to schema, field types, required fields, or citation direction require a new `MAJOR` version and a new versioned output directory.
- Do **not** silently modify a published canonical contract.

---

## 13. Upstream & Downstream Ownership

| Team / Role | Responsibility |
|---|---|
| **Data Engineering (Upstream: DE-05 / DE-06 / DE-07)** | Implement streaming parser, cleaning, and quarantine rules; emit canonical `1.0.0` JSONL outputs, `quality_summary.json`, and `manifest.json` into a versioned output directory. |
| **Graph Construction (Downstream: CG-EPIC)** | Validate `manifest.json` (`1.0.0`, `RESOLVED`) in CG-01; read `papers_clean.jsonl` and `citation_edges_internal.jsonl` with explicit Spark schemas matching Section 3 and Section 8; treat `reference_targets_unresolved.jsonl` as audit-only. |
| **Hadoop MapReduce & Ranking (Downstream)** | Consume canonical nodes/edges using `citing_paper_id -> cited_paper_id`; exclude records flagged `OUT_OF_RANGE_YEAR` in year-adjusted ranking; treat `n_citation_source` as AMiner metadata rather than graph in-degree. |
