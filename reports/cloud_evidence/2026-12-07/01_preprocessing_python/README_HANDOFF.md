# Data Handoff — DBLP-Citation-network V10

- **Dataset:** `DBLP-Citation-network` (`V10`)
- **Parser Version:** `1.0.0`
- **Data Contract Version:** `1.0.0`
- **Reference Direction Status:** `RESOLVED`
- **Edge Direction Convention:** `citing_paper_id -> cited_paper_id`
- **Processing Timestamp (UTC):** `2026-12-07T04:03:36.103579+00:00`
- **Processing Status:** `SUCCESS` (`invariants_check.all_passed = true`)

---

## 1. Files, Record Counts & SHA-256 Checksums

| File | Record Count | Byte Size | SHA-256 |
|---|---:|---:|---|
| `papers_clean.jsonl` | 3,079,007 | 3,576,344,462 | `43dfa9d414c77aa7069e0a46af272cada8b76eb0b9144d25ca331e1bfb8b2e1b` |
| `citation_edges_internal.jsonl` | 25,166,994 | 2,969,705,292 | `1f3d7fe90ae5e33d802b07bf7a5071b47e7c4619015fc9e001432ee944a01d4b` |
| `reference_targets_unresolved.jsonl` | 0 | 0 | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `quarantine/records.jsonl` | 0 | 0 | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `quarantine/reference_entries.jsonl` | 0 | 0 | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `reports/data_quality/quality_summary.json` | 1 | 2,241 | `222bb6afe93a8b844d9a27037ac04c3f344f84b4cf82fc6ff1c1b92b25ab43c7` |
| `reports/reference_direction_evidence.json` | 1 | 1,881 | `80aff1a9f554c43d121bfa396c458073d9e1d536c3d397b85f0ef33ba9aa7851` |

---

## 2. Canonical Schemas (Data Contract v1.0.0)

### `papers_clean.jsonl`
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

### `citation_edges_internal.jsonl`
```json
{
  "citing_paper_id": "string",
  "cited_paper_id": "string"
}
```

### `reference_targets_unresolved.jsonl` (Audit-Only)
```json
{
  "paper_id": "string",
  "reference_id": "string"
}
```
