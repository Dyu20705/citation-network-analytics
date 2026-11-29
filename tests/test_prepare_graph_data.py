"""Unit tests with synthetic fixtures for AMiner DBLP V10 processing pipeline."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from prepare_graph_data import main as cli_main  # noqa: E402


def _write_jsonl(path: Path, lines: list[str | dict]) -> None:
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        for item in lines:
            if isinstance(item, str):
                fh.write(item + "\n")
            else:
                fh.write(json.dumps(item, ensure_ascii=False) + "\n")


def _read_jsonl(path: Path) -> list[dict]:
    with open(path, "r", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def _create_synthetic_dataset(raw_dir: Path) -> None:
    """Create a multi-file synthetic dataset covering all required edge cases."""
    raw_dir.mkdir(parents=True, exist_ok=True)

    file0 = [
        # 1. Valid paper with numeric zero n_citation and references
        {
            "id": "p1",
            "title": "Valid Paper One",
            "authors": ["Alice", "Bob"],
            "venue": "ICSE",
            "year": 2020,
            "n_citation": 0,
            "references": ["p2", "p2", "p1", "ext-1", 123, ""],
            "abstract": "Abstract one.",
        },
        # 2. Missing optional fields, missing year, abtract typo only, unexpected extra field
        {
            "id": "p2",
            "title": "Paper Two",
            "authors": [],
            "venue": "",
            "abtract": "Typo abstract only.",
            "n_citation": 5,
            "references": [],
            "custom_tag": "extra_val",
        },
        # 3. JSON null fields, both abstract and abtract (conflicting values)
        {
            "id": "p3",
            "title": None,
            "authors": None,
            "venue": None,
            "year": None,
            "n_citation": None,
            "references": None,
            "abstract": "Official abstract",
            "abtract": "Different abtract",
        },
        # 4. Blank line
        "",
        # 5. Malformed JSON
        '{"id": "bad-json", "title": "unterminated',
        # 6. Invalid JSON root type
        "[1, 2, 3]",
        # 7. Invalid IDs: missing, null, wrong type, empty
        {"title": "No ID"},
        {"id": None, "title": "Null ID"},
        {"id": 999, "title": "Int ID"},
        {"id": "   ", "title": "Blank ID"},
        # 8. Conflicting duplicate first occurrence
        {
            "id": "conflict-1",
            "title": "Version A",
            "authors": ["X"],
            "venue": "V",
            "year": 2019,
            "n_citation": 1,
        },
    ]

    file1 = [
        # 9. Exact duplicate of p1 across files (different key order, identical JSON content)
        {
            "abstract": "Abstract one.",
            "references": ["p2", "p2", "p1", "ext-1", 123, ""],
            "n_citation": 0,
            "year": 2020,
            "venue": "ICSE",
            "authors": ["Alice", "Bob"],
            "title": "Valid Paper One",
            "id": "p1",
        },
        # 10. Conflicting duplicate second occurrence across files
        {
            "id": "conflict-1",
            "title": "Version B",
            "authors": ["X"],
            "venue": "V",
            "year": 2019,
            "n_citation": 1,
        },
        # 11. Invalid types for year, n_citation, authors, references, plus reference to conflict-1
        {
            "id": "p4",
            "title": "Bad Field Types",
            "authors": "Not A List",
            "venue": "KDD",
            "year": "2021",
            "n_citation": -3,
            "references": "not-a-list",
        },
        # 12. Paper referencing p1 (newer -> older) and conflict-1 (quarantined target -> external)
        {
            "id": "p5",
            "title": "Referencing Paper",
            "authors": ["Carol"],
            "venue": "VLDB",
            "year": 2022,
            "n_citation": 1,
            "references": ["p1", "conflict-1"],
        },
    ]

    _write_jsonl(raw_dir / "dblp-ref-0.json", file0)
    _write_jsonl(raw_dir / "dblp-ref-1.json", file1)


def test_full_pipeline_synthetic_unoriented(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    out_dir = tmp_path / "out_v1"
    _create_synthetic_dataset(raw_dir)

    rc = cli_main(
        [
            "--input-dir",
            str(raw_dir),
            "--output-dir",
            str(out_dir),
            "--progress-interval",
            "5",
        ]
    )
    assert rc == 0

    # 1. Check canonical papers_clean.jsonl
    papers = {p["paper_id"]: p for p in _read_jsonl(out_dir / "papers_clean.jsonl")}
    assert set(papers.keys()) == {"p1", "p2", "p3", "p4", "p5"}
    assert "conflict-1" not in papers

    # p1: numeric zero preserved, extra_fields_json present and null
    assert papers["p1"]["n_citation_source"] == 0
    assert papers["p1"]["year"] == 2020
    assert papers["p1"]["abstract"] == "Abstract one."
    assert "extra_fields_json" in papers["p1"]
    assert papers["p1"]["extra_fields_json"] is None

    # p2: empty array, empty string, missing year, abtract typo, extra_fields_json
    assert papers["p2"]["authors"] == []
    assert "EMPTY_AUTHORS" in papers["p2"]["metadata_quality_flags"]
    assert papers["p2"]["venue"] == ""
    assert "EMPTY_VENUE" in papers["p2"]["metadata_quality_flags"]
    assert papers["p2"]["year"] is None
    assert "MISSING_YEAR" in papers["p2"]["metadata_quality_flags"]
    assert papers["p2"]["abstract"] == "Typo abstract only."
    assert "ABSTRACT_FROM_ABTRACT_TYPO" in papers["p2"]["metadata_quality_flags"]
    assert json.loads(papers["p2"]["extra_fields_json"]) == {"custom_tag": "extra_val"}
    assert "HAS_EXTRA_FIELDS" in papers["p2"]["metadata_quality_flags"]

    # p3: null vs missing, both abstract & abtract preserved in extra_fields_json
    assert papers["p3"]["title"] is None
    assert "NULL_TITLE" in papers["p3"]["metadata_quality_flags"]
    assert papers["p3"]["authors"] is None
    assert "NULL_AUTHORS" in papers["p3"]["metadata_quality_flags"]
    assert papers["p3"]["abstract"] == "Official abstract"
    assert "BOTH_ABSTRACT_AND_ABTRACT_PRESENT" in papers["p3"]["metadata_quality_flags"]
    assert "ABSTRACT_ABTRACT_CONFLICT" in papers["p3"]["metadata_quality_flags"]
    assert json.loads(papers["p3"]["extra_fields_json"]) == {"abtract": "Different abtract"}

    # p4: invalid types not coerced, raw values preserved in extra_fields_json
    assert papers["p4"]["authors"] is None
    assert "INVALID_AUTHORS_TYPE" in papers["p4"]["metadata_quality_flags"]
    assert papers["p4"]["year"] is None
    assert "INVALID_YEAR_TYPE" in papers["p4"]["metadata_quality_flags"]
    assert papers["p4"]["n_citation_source"] is None
    assert "NEGATIVE_N_CITATION" in papers["p4"]["metadata_quality_flags"]
    assert "INVALID_REFERENCES_TYPE" in papers["p4"]["metadata_quality_flags"]
    assert json.loads(papers["p4"]["extra_fields_json"]) == {
        "_raw_authors": "Not A List",
        "_raw_n_citation": -3,
        "_raw_references": "not-a-list",
        "_raw_year": "2021",
    }

    # 2. Check reference pairs (unoriented, canonical unresolved filename)
    internal_pairs = _read_jsonl(out_dir / "reference_pairs_internal_unoriented.jsonl")
    unresolved_pairs = _read_jsonl(out_dir / "reference_targets_unresolved.jsonl")
    assert internal_pairs == [
        {"paper_id": "p1", "reference_id": "p2"},
        {"paper_id": "p5", "reference_id": "p1"},
    ]
    assert unresolved_pairs == [
        {"paper_id": "p1", "reference_id": "ext-1"},
        {"paper_id": "p5", "reference_id": "conflict-1"},
    ]
    assert not (out_dir / "citation_edges_internal.jsonl").exists()
    assert not (out_dir / "citation_edges_external.jsonl").exists()
    assert not (out_dir / "reference_pairs_external_unresolved.jsonl").exists()

    # 3. Check quarantine
    q_records = _read_jsonl(out_dir / "quarantine" / "records.jsonl")
    reasons = [r["reason"] for r in q_records]
    assert "MALFORMED_JSON" in reasons
    assert "INVALID_JSON_TYPE" in reasons
    assert "MISSING_PAPER_ID" in reasons
    assert "NULL_PAPER_ID" in reasons
    assert "INVALID_PAPER_ID_TYPE" in reasons
    assert "EMPTY_PAPER_ID" in reasons
    assert reasons.count("DUPLICATE_ID_CONFLICT") == 2

    q_refs = _read_jsonl(out_dir / "quarantine" / "reference_entries.jsonl")
    ref_reasons = [r["reason"] for r in q_refs]
    assert "DUPLICATE_REFERENCE" in ref_reasons
    assert "SELF_REFERENCE" in ref_reasons
    assert ref_reasons.count("INVALID_REFERENCE_ID") == 2
    assert "INVALID_REFERENCES_TYPE" in ref_reasons

    # 4. Check quality_summary.json & invariants
    qs = json.loads((out_dir / "reports" / "data_quality" / "quality_summary.json").read_text("utf-8"))
    assert qs["invariants_check"]["all_passed"] is True
    assert qs["accepted_unique_papers"] == 5
    assert qs["exact_duplicate_records"] == 1
    assert qs["conflicting_duplicate_ids"] == 1
    assert qs["conflicting_duplicate_records"] == 2
    assert qs["blank_lines"] == 1
    assert qs["malformed_json_records"] == 1
    assert qs["invalid_json_type_records"] == 1
    assert qs["metadata_quality_flags_counts"]["ABSTRACT_FROM_ABTRACT_TYPO"] == 1
    assert qs["metadata_quality_flags_counts"]["ABSTRACT_ABTRACT_CONFLICT"] == 1
    assert qs["year_stats"] == {"min": 2020, "max": 2022}
    assert qs["n_citation_stats"] == {"min": 0, "max": 5, "zero_count": 1}
    assert (out_dir / "logs" / "processing.log").is_file()

    # 5. Check reference_direction_evidence.json & manifest.json
    ev = json.loads((out_dir / "reports" / "reference_direction_evidence.json").read_text("utf-8"))
    assert ev["reference_direction_status"] == "UNRESOLVED"
    assert ev["n_citation_vs_len_references"]["n_citation_zero_with_nonempty_references_count"] == 1
    assert ev["year_ordering_internal_pairs"]["paper_year_gt_ref_year_count"] == 1

    mf = json.loads((out_dir / "manifest.json").read_text("utf-8"))
    assert mf["reference_direction_status"] == "UNRESOLVED"
    assert mf["processing_status"] == "SUCCESS"
    assert len(mf["input_files"]) == 2


def test_approved_contract_direction_locked_paper_to_ref(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    _write_jsonl(
        raw_dir / "dblp-ref-0.json",
        [
            {"id": "p1", "title": "A", "year": 2021, "references": ["p2", "ext"]},
            {"id": "p2", "title": "B", "year": 2019, "references": []},
        ],
    )
    out_dir = tmp_path / "out"
    rc = cli_main(
        [
            "--input-dir",
            str(raw_dir),
            "--output-dir",
            str(out_dir),
            "--contract-direction",
            "paper_to_ref",
            "--data-contract-version",
            "1.0.0",
        ]
    )
    assert rc == 0
    assert _read_jsonl(out_dir / "citation_edges_internal.jsonl") == [
        {"citing_paper_id": "p1", "cited_paper_id": "p2"}
    ]
    assert _read_jsonl(out_dir / "reference_targets_unresolved.jsonl") == [
        {"paper_id": "p1", "reference_id": "ext"}
    ]
    assert not (out_dir / "reference_pairs_internal_unoriented.jsonl").exists()
    assert not (out_dir / "citation_edges_external.jsonl").exists()
    assert (out_dir / "README_HANDOFF.md").is_file()
    mf = json.loads((out_dir / "manifest.json").read_text("utf-8"))
    assert mf["reference_direction_status"] == "RESOLVED"
    assert mf["reference_direction_convention"] == "citing_paper_id -> cited_paper_id"
    assert mf["data_contract_version"] == "1.0.0"

    # ref_to_paper must be rejected by CLI parser
    with pytest.raises(SystemExit) as exc_info:
        cli_main(
            [
                "--input-dir",
                str(raw_dir),
                "--output-dir",
                str(tmp_path / "out_rejected"),
                "--contract-direction",
                "ref_to_paper",
            ]
        )
    assert exc_info.value.code != 0


def test_deterministic_output_and_overwrite_protection(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    _create_synthetic_dataset(raw_dir)
    out1 = tmp_path / "out1"
    out2 = tmp_path / "out2"

    assert cli_main(["--input-dir", str(raw_dir), "--output-dir", str(out1)]) == 0
    # Without --overwrite, running again on out1 must fail cleanly (exit code 1)
    assert cli_main(["--input-dir", str(raw_dir), "--output-dir", str(out1)]) == 1
    assert cli_main(["--input-dir", str(raw_dir), "--output-dir", str(out2)]) == 0

    for rel in [
        "papers_clean.jsonl",
        "reference_pairs_internal_unoriented.jsonl",
        "reference_targets_unresolved.jsonl",
        "quarantine/records.jsonl",
        "quarantine/reference_entries.jsonl",
        "reports/data_quality/quality_summary.json",
        "reports/reference_direction_evidence.json",
    ]:
        assert (out1 / rel).read_bytes() == (out2 / rel).read_bytes()


def test_quarantine_traceability_and_no_node_provenance_bloat(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    _write_jsonl(
        raw_dir / "dblp-ref-0.json",
        [
            {"id": "p1", "title": "Valid Paper", "year": 2021, "references": []},
            '{"id": "broken"',
            {"title": "Missing ID"},
        ],
    )
    out_dir = tmp_path / "out"
    assert cli_main(["--input-dir", str(raw_dir), "--output-dir", str(out_dir)]) == 0

    clean_records = _read_jsonl(out_dir / "papers_clean.jsonl")
    assert len(clean_records) == 1
    assert "source_file" not in clean_records[0]
    assert "line_number" not in clean_records[0]

    quarantine_records = _read_jsonl(out_dir / "quarantine" / "records.jsonl")
    assert len(quarantine_records) == 2
    for rec in quarantine_records:
        assert rec["source_file"] == "dblp-ref-0.json"
        assert isinstance(rec["line_number"], int) and rec["line_number"] >= 2
        assert "raw_record" in rec


def test_failure_leaves_no_partial_published_output(tmp_path: Path) -> None:
    missing_dir = tmp_path / "does_not_exist"
    out_dir = tmp_path / "out_failed"

    rc = cli_main(["--input-dir", str(missing_dir), "--output-dir", str(out_dir)])
    assert rc != 0
    assert not (out_dir / "manifest.json").exists()
    assert not (out_dir / "papers_clean.jsonl").exists()

