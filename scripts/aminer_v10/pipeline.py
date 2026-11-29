"""Streaming multi-pass processing pipeline for AMiner DBLP V10."""

from __future__ import annotations

import collections
import hashlib
import json
import logging
import shutil
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import PARSER_VERSION
from .normalizer import (
    canonical_record_hash,
    extract_valid_year,
    is_valid_int,
    normalize_paper_record,
    validate_paper_id,
)
from .sqlite_index import PaperIndex

LOGGER = logging.getLogger("aminer_v10")


@dataclass(frozen=True)
class PipelineConfig:
    """Configuration for a streaming processing run."""

    input_files: list[Path]
    output_dir: Path
    overwrite: bool = False
    progress_interval: int = 100_000
    contract_direction: str | None = None  # None | 'paper_to_ref'
    data_contract_version: str | None = None
    temp_dir: Path | None = None


def discover_input_files(
    input_dir: Path | None,
    input_files: list[Path] | None,
) -> list[Path]:
    """Discover and validate raw dblp-ref-*.json input files deterministically."""
    candidates: list[Path] = []
    if input_files:
        candidates = [Path(p) for p in input_files]
    elif input_dir is not None:
        dir_path = Path(input_dir)
        if not dir_path.exists() or not dir_path.is_dir():
            raise FileNotFoundError(f"Input directory does not exist: {dir_path}")
        candidates = sorted(dir_path.glob("dblp-ref-*.json"), key=lambda p: p.name)
    else:
        raise ValueError("Either --input-dir or --input-files must be provided.")

    if not candidates:
        raise FileNotFoundError("No input files found matching criteria.")

    resolved = sorted(candidates, key=lambda p: p.name)
    for p in resolved:
        if not p.exists() or not p.is_file():
            raise FileNotFoundError(f"Input file does not exist or is not a file: {p}")
    return resolved


def compute_file_sha256(path: Path) -> str:
    """Compute SHA-256 hex digest of a file in streaming mode."""
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _write_jsonl_line(fh: Any, obj: dict[str, Any]) -> None:
    fh.write(json.dumps(obj, ensure_ascii=False) + "\n")


def _new_field_stats() -> dict[str, dict[str, int]]:
    return {
        "title": {"valid": 0, "missing": 0, "null": 0, "empty": 0, "invalid_type": 0},
        "authors": {"valid": 0, "missing": 0, "null": 0, "empty": 0, "invalid_type": 0},
        "venue": {"valid": 0, "missing": 0, "null": 0, "empty": 0, "invalid_type": 0},
        "year": {"valid": 0, "missing": 0, "null": 0, "invalid_type": 0, "out_of_range": 0},
        "n_citation": {"valid": 0, "missing": 0, "null": 0, "invalid_type": 0, "negative": 0},
        "abstract": {"valid": 0, "missing": 0, "null": 0, "empty": 0, "invalid_type": 0},
        "references": {"valid": 0, "missing": 0, "null": 0, "empty": 0, "invalid_type": 0},
    }


def _decode_physical_line(raw_bytes: bytes, line_no: int) -> tuple[str | None, bool]:
    """Decode a physical line as UTF-8, stripping optional BOM on line 1.

    Returns (decoded_str_or_None, bom_stripped).
    """
    bom_stripped = False
    if line_no == 1 and raw_bytes.startswith(b"\xef\xbb\xbf"):
        raw_bytes = raw_bytes[3:]
        bom_stripped = True
    stripped = raw_bytes.rstrip(b"\r\n")
    try:
        return stripped.decode("utf-8", errors="strict"), bom_stripped
    except UnicodeDecodeError:
        return None, bom_stripped


def _write_handoff_readme(staging_dir: Path, manifest: dict[str, Any]) -> None:
    """Write a canonical README_HANDOFF.md summarizing artifacts, checksums, and schemas."""
    rows = [
        f"| `{entry['filename']}` | {entry['record_count']:,} | {entry['byte_size']:,} | `{entry['sha256']}` |"
        for entry in manifest["output_files"]
    ]
    table_body = "\n".join(rows)
    content = (
        f"# Data Handoff — {manifest['dataset_name']} {manifest['dataset_version']}\n\n"
        f"- **Dataset:** `{manifest['dataset_name']}` (`{manifest['dataset_version']}`)\n"
        f"- **Parser Version:** `{manifest['parser_version']}`\n"
        f"- **Data Contract Version:** `{manifest['data_contract_version']}`\n"
        f"- **Reference Direction Status:** `{manifest['reference_direction_status']}`\n"
        f"- **Edge Direction Convention:** `{manifest['reference_direction_convention']}`\n"
        f"- **Processing Timestamp (UTC):** `{manifest['processing_timestamp']}`\n"
        f"- **Processing Status:** `{manifest['processing_status']}` (`invariants_check.all_passed = true`)\n\n"
        "---\n\n"
        "## 1. Files, Record Counts & SHA-256 Checksums\n\n"
        "| File | Record Count | Byte Size | SHA-256 |\n"
        "|---|---:|---:|---|\n"
        f"{table_body}\n\n"
        "---\n\n"
        "## 2. Canonical Schemas (Data Contract v1.0.0)\n\n"
        "### `papers_clean.jsonl`\n"
        "```json\n"
        "{\n"
        '  "paper_id": "string (required, non-null)",\n'
        '  "title": "string | null",\n'
        '  "authors": ["string"] | null,\n'
        '  "venue": "string | null",\n'
        '  "year": "integer | null",\n'
        '  "n_citation_source": "integer | null",\n'
        '  "abstract": "string | null",\n'
        '  "metadata_quality_flags": ["string (required, non-null)"],\n'
        '  "extra_fields_json": "string | null"\n'
        "}\n"
        "```\n\n"
        "### `citation_edges_internal.jsonl`\n"
        "```json\n"
        "{\n"
        '  "citing_paper_id": "string",\n'
        '  "cited_paper_id": "string"\n'
        "}\n"
        "```\n\n"
        "### `reference_targets_unresolved.jsonl` (Audit-Only)\n"
        "```json\n"
        "{\n"
        '  "paper_id": "string",\n'
        '  "reference_id": "string"\n'
        "}\n"
        "```\n"
    )
    with open(staging_dir / "README_HANDOFF.md", "w", encoding="utf-8", newline="\n") as fh:
        fh.write(content)


def run_pipeline(config: PipelineConfig) -> dict[str, Any]:
    """Execute the full streaming pipeline using staging and atomic publish."""
    if config.contract_direction not in (None, "paper_to_ref"):
        raise ValueError(
            f"Invalid contract_direction: {config.contract_direction!r}. "
            "Data Contract v1.0.0 locks contract_direction to 'paper_to_ref' (or None for unoriented)."
        )

    output_dir = config.output_dir.resolve()
    if output_dir.exists():
        has_content = any(output_dir.iterdir()) if output_dir.is_dir() else True
        if has_content and not config.overwrite:
            raise FileExistsError(
                f"Output directory already exists and is non-empty: {output_dir}. "
                "Pass --overwrite to replace it."
            )

    output_dir.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = output_dir.parent / f".{output_dir.name}.staging_{uuid.uuid4().hex[:8]}"
    staging_dir.mkdir(parents=True, exist_ok=False)

    quarantine_dir = staging_dir / "quarantine"
    reports_dir = staging_dir / "reports"
    dq_reports_dir = reports_dir / "data_quality"
    logs_dir = staging_dir / "logs"
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    dq_reports_dir.mkdir(parents=True, exist_ok=True)
    logs_dir.mkdir(parents=True, exist_ok=True)

    log_file_path = logs_dir / "processing.log"
    file_handler = logging.FileHandler(log_file_path, encoding="utf-8")
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    )
    LOGGER.addHandler(file_handler)

    db_dir = config.temp_dir.resolve() if config.temp_dir else staging_dir
    db_dir.mkdir(parents=True, exist_ok=True)
    db_path = db_dir / f"paper_index_{uuid.uuid4().hex[:8]}.sqlite"

    index: PaperIndex | None = None
    try:
        index = PaperIndex(db_path=db_path)

        # Collect input metadata (size & SHA-256) via streaming digest.
        input_metadata: list[dict[str, Any]] = []
        for path in config.input_files:
            LOGGER.info("Hashing input file: %s", path)
            input_metadata.append(
                {
                    "filename": path.name,
                    "path": str(path),
                    "size_bytes": path.stat().st_size,
                    "sha256": compute_file_sha256(path),
                    "physical_line_count": 0,
                }
            )

        counters: dict[str, int] = {
            "total_physical_lines": 0,
            "blank_lines": 0,
            "valid_json_records": 0,
            "malformed_json_records": 0,
            "invalid_json_type_records": 0,
            "missing_or_invalid_paper_id_records": 0,
            "exact_duplicate_records": 0,
        }
        id_error_breakdown: collections.Counter[str] = collections.Counter()
        known_warnings: list[str] = []
        bom_files: list[str] = []

        quarantine_records_path = quarantine_dir / "records.jsonl"

        # ------------------------------------------------------------------
        # PASS 1: Stream all files, validate JSON & ID, index in SQLite
        # ------------------------------------------------------------------
        LOGGER.info("Starting Pass 1: indexing papers and detecting duplicates/conflicts...")
        with open(quarantine_records_path, "w", encoding="utf-8", newline="\n") as q_rec_fh:
            for file_idx, path in enumerate(config.input_files):
                file_lines = 0
                with open(path, "rb") as f:
                    for line_no, raw_bytes in enumerate(f, start=1):
                        file_lines += 1
                        counters["total_physical_lines"] += 1

                        if (
                            config.progress_interval > 0
                            and counters["total_physical_lines"] % config.progress_interval == 0
                        ):
                            LOGGER.info(
                                "Pass 1 progress: %d physical lines processed (current: %s:%d)",
                                counters["total_physical_lines"],
                                path.name,
                                line_no,
                            )

                        line_str, bom_stripped = _decode_physical_line(raw_bytes, line_no)
                        if bom_stripped:
                            bom_files.append(path.name)
                        if line_str is None:
                            counters["malformed_json_records"] += 1
                            _write_jsonl_line(
                                q_rec_fh,
                                {
                                    "reason": "INVALID_UTF8",
                                    "source_file": path.name,
                                    "line_number": line_no,
                                    "paper_id": None,
                                    "raw_record": raw_bytes.rstrip(b"\r\n").decode(
                                        "utf-8", errors="replace"
                                    ),
                                },
                            )
                            continue

                        if line_str.strip() == "":
                            counters["blank_lines"] += 1
                            continue

                        try:
                            obj = json.loads(line_str)
                        except json.JSONDecodeError as exc:
                            counters["malformed_json_records"] += 1
                            _write_jsonl_line(
                                q_rec_fh,
                                {
                                    "reason": "MALFORMED_JSON",
                                    "detail": str(exc),
                                    "source_file": path.name,
                                    "line_number": line_no,
                                    "paper_id": None,
                                    "raw_record": line_str,
                                },
                            )
                            continue

                        if not isinstance(obj, dict):
                            counters["invalid_json_type_records"] += 1
                            _write_jsonl_line(
                                q_rec_fh,
                                {
                                    "reason": "INVALID_JSON_TYPE",
                                    "detail": f"Expected JSON object, got {type(obj).__name__}",
                                    "source_file": path.name,
                                    "line_number": line_no,
                                    "paper_id": None,
                                    "raw_record": line_str,
                                },
                            )
                            continue

                        counters["valid_json_records"] += 1

                        id_check = validate_paper_id(obj)
                        if id_check.error_reason is not None or id_check.paper_id is None:
                            counters["missing_or_invalid_paper_id_records"] += 1
                            reason = id_check.error_reason or "INVALID_PAPER_ID_TYPE"
                            id_error_breakdown[reason] += 1
                            _write_jsonl_line(
                                q_rec_fh,
                                {
                                    "reason": reason,
                                    "source_file": path.name,
                                    "line_number": line_no,
                                    "paper_id": None,
                                    "raw_record": line_str,
                                },
                            )
                            continue

                        paper_id = id_check.paper_id
                        content_hash = canonical_record_hash(obj)
                        year_val = extract_valid_year(obj)
                        outcome = index.register_paper(
                            paper_id=paper_id,
                            content_hash=content_hash,
                            year=year_val,
                            source_file=path.name,
                            line_number=line_no,
                        )
                        if outcome == "exact_duplicate":
                            counters["exact_duplicate_records"] += 1

                input_metadata[file_idx]["physical_line_count"] = file_lines

        index.flush()
        accepted_unique_papers = index.count_accepted_papers()
        conflicting_ids, conflicting_records = index.count_conflict_stats()

        if bom_files:
            known_warnings.append(f"UTF-8 BOM detected and stripped in files: {bom_files}")

        LOGGER.info(
            "Pass 1 complete: %d lines, %d accepted unique papers, %d exact dups, %d conflicting IDs (%d records).",
            counters["total_physical_lines"],
            accepted_unique_papers,
            counters["exact_duplicate_records"],
            conflicting_ids,
            conflicting_records,
        )

        # ------------------------------------------------------------------
        # PASS 2: Emit canonical nodes, quarantine conflicts, classify refs
        # ------------------------------------------------------------------
        LOGGER.info("Starting Pass 2: normalizing papers and classifying references...")
        papers_clean_path = staging_dir / "papers_clean.jsonl"
        ref_internal_path = staging_dir / "reference_pairs_internal_unoriented.jsonl"
        ref_unresolved_path = staging_dir / "reference_targets_unresolved.jsonl"
        q_refs_path = quarantine_dir / "reference_entries.jsonl"

        directed_internal_path = staging_dir / "citation_edges_internal.jsonl"

        field_stats = _new_field_stats()
        flag_counts: collections.Counter[str] = collections.Counter()
        year_min: int | None = None
        year_max: int | None = None
        ncit_min: int | None = None
        ncit_max: int | None = None
        ncit_zero_count = 0

        ref_counts: dict[str, int] = {
            "total_reference_entries": 0,
            "internal_reference_pairs": 0,
            "unresolved_reference_pairs": 0,
            "invalid_reference_entries": 0,
            "duplicate_reference_occurrences": 0,
            "self_reference_occurrences": 0,
        }

        # Direction evidence accumulators
        evidence_ncit: dict[str, Any] = {
            "comparable_records_count": 0,
            "exact_match_count": 0,
            "len_refs_gt_ncit_count": 0,
            "len_refs_lt_ncit_count": 0,
            "n_citation_zero_with_nonempty_references_count": 0,
            "n_citation_positive_with_empty_or_missing_references_count": 0,
            "diff_buckets": collections.Counter(),
            "sample_ncit_zero_nonempty_refs_paper_ids": [],
        }
        evidence_years: dict[str, int] = {
            "total_internal_pairs": 0,
            "pairs_with_both_years": 0,
            "pairs_missing_year": 0,
            "paper_year_gt_ref_year": 0,
            "paper_year_eq_ref_year": 0,
            "paper_year_lt_ref_year": 0,
        }

        emitted_papers = 0
        pass2_lines = 0

        internal_out_fh = (
            open(directed_internal_path, "w", encoding="utf-8", newline="\n")
            if config.contract_direction == "paper_to_ref"
            else open(ref_internal_path, "w", encoding="utf-8", newline="\n")
        )

        try:
            with (
                open(papers_clean_path, "w", encoding="utf-8", newline="\n") as papers_fh,
                open(ref_unresolved_path, "w", encoding="utf-8", newline="\n") as ref_unres_fh,
                open(quarantine_records_path, "a", encoding="utf-8", newline="\n") as q_rec_fh,
                open(q_refs_path, "w", encoding="utf-8", newline="\n") as q_ref_fh,
            ):
                for path in config.input_files:
                    with open(path, "rb") as f:
                        for line_no, raw_bytes in enumerate(f, start=1):
                            pass2_lines += 1
                            if (
                                config.progress_interval > 0
                                and pass2_lines % config.progress_interval == 0
                            ):
                                LOGGER.info(
                                    "Pass 2 progress: %d physical lines processed (current: %s:%d)",
                                    pass2_lines,
                                    path.name,
                                    line_no,
                                )

                            line_str, _ = _decode_physical_line(raw_bytes, line_no)
                            if line_str is None or line_str.strip() == "":
                                continue
                            try:
                                obj = json.loads(line_str)
                            except json.JSONDecodeError:
                                continue
                            if not isinstance(obj, dict):
                                continue
                            id_check = validate_paper_id(obj)
                            if id_check.paper_id is None:
                                continue

                            paper_id = id_check.paper_id
                            info = index.get_paper_info(paper_id)
                            if info is None:
                                raise RuntimeError(f"Index inconsistency for paper_id={paper_id}")
                            status, _, first_file, first_line = info

                            if status == "conflict":
                                _write_jsonl_line(
                                    q_rec_fh,
                                    {
                                        "reason": "DUPLICATE_ID_CONFLICT",
                                        "source_file": path.name,
                                        "line_number": line_no,
                                        "paper_id": paper_id,
                                        "raw_record": line_str,
                                    },
                                )
                                continue

                            # status == 'accepted': only emit canonical first occurrence.
                            if (path.name, line_no) != (first_file, first_line):
                                continue

                            normalized = normalize_paper_record(obj, paper_id, field_stats)
                            _write_jsonl_line(papers_fh, normalized)
                            emitted_papers += 1
                            flag_counts.update(normalized["metadata_quality_flags"])

                            paper_year_stat = normalized["year"]
                            if paper_year_stat is not None:
                                if year_min is None or paper_year_stat < year_min:
                                    year_min = paper_year_stat
                                if year_max is None or paper_year_stat > year_max:
                                    year_max = paper_year_stat

                            raw_refs = obj.get("references")
                            ncit = normalized["n_citation_source"]
                            if ncit is not None:
                                if ncit_min is None or ncit < ncit_min:
                                    ncit_min = ncit
                                if ncit_max is None or ncit > ncit_max:
                                    ncit_max = ncit
                                if ncit == 0:
                                    ncit_zero_count += 1

                            # Update n_citation vs references evidence
                            if ncit is not None and isinstance(raw_refs, list):
                                evidence_ncit["comparable_records_count"] += 1
                                diff = len(raw_refs) - ncit
                                if diff == 0:
                                    evidence_ncit["exact_match_count"] += 1
                                    evidence_ncit["diff_buckets"]["zero"] += 1
                                elif diff > 0:
                                    evidence_ncit["len_refs_gt_ncit_count"] += 1
                                    evidence_ncit["diff_buckets"]["positive"] += 1
                                else:
                                    evidence_ncit["len_refs_lt_ncit_count"] += 1
                                    evidence_ncit["diff_buckets"]["negative"] += 1

                                if ncit == 0 and len(raw_refs) > 0:
                                    evidence_ncit[
                                        "n_citation_zero_with_nonempty_references_count"
                                    ] += 1
                                    if (
                                        len(
                                            evidence_ncit[
                                                "sample_ncit_zero_nonempty_refs_paper_ids"
                                            ]
                                        )
                                        < 10
                                    ):
                                        evidence_ncit[
                                            "sample_ncit_zero_nonempty_refs_paper_ids"
                                        ].append(paper_id)
                            if ncit is not None and ncit > 0 and (
                                not isinstance(raw_refs, list) or len(raw_refs) == 0
                            ):
                                evidence_ncit[
                                    "n_citation_positive_with_empty_or_missing_references_count"
                                ] += 1

                            if not isinstance(raw_refs, list):
                                if "references" in obj and obj["references"] is not None:
                                    _write_jsonl_line(
                                        q_ref_fh,
                                        {
                                            "reason": "INVALID_REFERENCES_TYPE",
                                            "paper_id": paper_id,
                                            "source_file": path.name,
                                            "line_number": line_no,
                                            "reference_index": None,
                                            "raw_reference": obj["references"],
                                        },
                                    )
                                continue

                            seen_refs: set[str] = set()
                            ordered_unique_refs: list[str] = []
                            paper_year = normalized["year"]

                            for ref_idx, ref_entry in enumerate(raw_refs):
                                ref_counts["total_reference_entries"] += 1
                                if not isinstance(ref_entry, str) or ref_entry.strip() == "":
                                    ref_counts["invalid_reference_entries"] += 1
                                    _write_jsonl_line(
                                        q_ref_fh,
                                        {
                                            "reason": "INVALID_REFERENCE_ID",
                                            "paper_id": paper_id,
                                            "source_file": path.name,
                                            "line_number": line_no,
                                            "reference_index": ref_idx,
                                            "raw_reference": ref_entry,
                                        },
                                    )
                                    continue

                                ref_id = ref_entry
                                if ref_id == paper_id:
                                    ref_counts["self_reference_occurrences"] += 1
                                    _write_jsonl_line(
                                        q_ref_fh,
                                        {
                                            "reason": "SELF_REFERENCE",
                                            "paper_id": paper_id,
                                            "source_file": path.name,
                                            "line_number": line_no,
                                            "reference_index": ref_idx,
                                            "raw_reference": ref_id,
                                        },
                                    )
                                    continue

                                if ref_id in seen_refs:
                                    ref_counts["duplicate_reference_occurrences"] += 1
                                    _write_jsonl_line(
                                        q_ref_fh,
                                        {
                                            "reason": "DUPLICATE_REFERENCE",
                                            "paper_id": paper_id,
                                            "source_file": path.name,
                                            "line_number": line_no,
                                            "reference_index": ref_idx,
                                            "raw_reference": ref_id,
                                        },
                                    )
                                    continue

                                seen_refs.add(ref_id)
                                ordered_unique_refs.append(ref_id)

                            ref_targets = index.get_papers_status_year_batch(ordered_unique_refs)
                            for ref_id in ordered_unique_refs:
                                target_info = ref_targets.get(ref_id)
                                if target_info is not None and target_info[0] == "accepted":
                                    ref_counts["internal_reference_pairs"] += 1
                                    if config.contract_direction == "paper_to_ref":
                                        _write_jsonl_line(
                                            internal_out_fh,
                                            {
                                                "citing_paper_id": paper_id,
                                                "cited_paper_id": ref_id,
                                            },
                                        )
                                    else:
                                        _write_jsonl_line(
                                            internal_out_fh,
                                            {"paper_id": paper_id, "reference_id": ref_id},
                                        )

                                    evidence_years["total_internal_pairs"] += 1
                                    ref_year = target_info[1]
                                    if paper_year is not None and ref_year is not None:
                                        evidence_years["pairs_with_both_years"] += 1
                                        if paper_year > ref_year:
                                            evidence_years["paper_year_gt_ref_year"] += 1
                                        elif paper_year == ref_year:
                                            evidence_years["paper_year_eq_ref_year"] += 1
                                        else:
                                            evidence_years["paper_year_lt_ref_year"] += 1
                                    else:
                                        evidence_years["pairs_missing_year"] += 1
                                else:
                                    ref_counts["unresolved_reference_pairs"] += 1
                                    _write_jsonl_line(
                                        ref_unres_fh,
                                        {"paper_id": paper_id, "reference_id": ref_id},
                                    )
        finally:
            internal_out_fh.close()

        # ------------------------------------------------------------------
        # Invariant Verification
        # ------------------------------------------------------------------
        line_reconciliation_ok = counters["total_physical_lines"] == (
            counters["blank_lines"]
            + counters["malformed_json_records"]
            + counters["invalid_json_type_records"]
            + counters["missing_or_invalid_paper_id_records"]
            + accepted_unique_papers
            + counters["exact_duplicate_records"]
            + conflicting_records
        )
        valid_json_reconciliation_ok = counters["valid_json_records"] == (
            counters["missing_or_invalid_paper_id_records"]
            + accepted_unique_papers
            + counters["exact_duplicate_records"]
            + conflicting_records
        )
        ref_reconciliation_ok = ref_counts["total_reference_entries"] == (
            ref_counts["internal_reference_pairs"]
            + ref_counts["unresolved_reference_pairs"]
            + ref_counts["invalid_reference_entries"]
            + ref_counts["duplicate_reference_occurrences"]
            + ref_counts["self_reference_occurrences"]
        )
        emitted_count_ok = emitted_papers == accepted_unique_papers

        invariants = {
            "line_reconciliation_ok": line_reconciliation_ok,
            "valid_json_reconciliation_ok": valid_json_reconciliation_ok,
            "reference_reconciliation_ok": ref_reconciliation_ok,
            "emitted_papers_match_index_ok": emitted_count_ok,
            "all_passed": (
                line_reconciliation_ok
                and valid_json_reconciliation_ok
                and ref_reconciliation_ok
                and emitted_count_ok
            ),
        }
        if not invariants["all_passed"]:
            raise RuntimeError(f"Data quality invariant check failed: {invariants}")

        # ------------------------------------------------------------------
        # Write Reports
        # ------------------------------------------------------------------
        quality_summary = {
            "total_physical_lines": counters["total_physical_lines"],
            "blank_lines": counters["blank_lines"],
            "valid_json_records": counters["valid_json_records"],
            "malformed_json_records": counters["malformed_json_records"],
            "invalid_json_type_records": counters["invalid_json_type_records"],
            "accepted_unique_papers": accepted_unique_papers,
            "exact_duplicate_records": counters["exact_duplicate_records"],
            "conflicting_duplicate_ids": conflicting_ids,
            "conflicting_duplicate_records": conflicting_records,
            "missing_or_invalid_paper_ids": {
                "total": counters["missing_or_invalid_paper_id_records"],
                "breakdown": dict(sorted(id_error_breakdown.items())),
            },
            "field_quality_counts": field_stats,
            "metadata_quality_flags_counts": dict(sorted(flag_counts.items())),
            "year_stats": {
                "min": year_min,
                "max": year_max,
            },
            "n_citation_stats": {
                "min": ncit_min,
                "max": ncit_max,
                "zero_count": ncit_zero_count,
            },
            "invalid_year_count": (
                field_stats["year"]["invalid_type"] + field_stats["year"]["out_of_range"]
            ),
            "invalid_n_citation_count": (
                field_stats["n_citation"]["invalid_type"]
                + field_stats["n_citation"]["negative"]
            ),
            "invalid_references_field_count": field_stats["references"]["invalid_type"],
            "reference_entry_counts": ref_counts,
            "invariants_check": invariants,
        }
        with open(
            dq_reports_dir / "quality_summary.json", "w", encoding="utf-8", newline="\n"
        ) as fh:
            json.dump(quality_summary, fh, indent=2, ensure_ascii=False)
            fh.write("\n")

        comp = evidence_ncit["comparable_records_count"]
        both_yrs = evidence_years["pairs_with_both_years"]
        direction_status = (
            "RESOLVED" if config.contract_direction is not None else "UNRESOLVED"
        )
        if direction_status == "UNRESOLVED":
            known_warnings.append(
                "Citation edge direction is UNRESOLVED; only unoriented reference pairs were emitted."
            )

        direction_evidence = {
            "reference_direction_status": direction_status,
            "n_citation_vs_len_references": {
                "comparable_records_count": comp,
                "exact_match_count": evidence_ncit["exact_match_count"],
                "exact_match_rate": (
                    round(evidence_ncit["exact_match_count"] / comp, 6) if comp > 0 else None
                ),
                "len_refs_gt_ncit_count": evidence_ncit["len_refs_gt_ncit_count"],
                "len_refs_lt_ncit_count": evidence_ncit["len_refs_lt_ncit_count"],
                "diff_distribution_len_refs_minus_ncit": dict(
                    evidence_ncit["diff_buckets"]
                ),
                "n_citation_zero_with_nonempty_references_count": evidence_ncit[
                    "n_citation_zero_with_nonempty_references_count"
                ],
                "n_citation_positive_with_empty_or_missing_references_count": evidence_ncit[
                    "n_citation_positive_with_empty_or_missing_references_count"
                ],
                "sample_ncit_zero_nonempty_refs_paper_ids": evidence_ncit[
                    "sample_ncit_zero_nonempty_refs_paper_ids"
                ],
            },
            "year_ordering_internal_pairs": {
                "total_internal_pairs": evidence_years["total_internal_pairs"],
                "pairs_with_both_years": both_yrs,
                "pairs_missing_year": evidence_years["pairs_missing_year"],
                "paper_year_gt_ref_year_count": evidence_years["paper_year_gt_ref_year"],
                "paper_year_eq_ref_year_count": evidence_years["paper_year_eq_ref_year"],
                "paper_year_lt_ref_year_count": evidence_years["paper_year_lt_ref_year"],
                "rate_supporting_paper_cites_ref_gt_or_eq": (
                    round(
                        (
                            evidence_years["paper_year_gt_ref_year"]
                            + evidence_years["paper_year_eq_ref_year"]
                        )
                        / both_yrs,
                        6,
                    )
                    if both_yrs > 0
                    else None
                ),
                "rate_supporting_ref_cites_paper_lt_or_eq": (
                    round(
                        (
                            evidence_years["paper_year_lt_ref_year"]
                            + evidence_years["paper_year_eq_ref_year"]
                        )
                        / both_yrs,
                        6,
                    )
                    if both_yrs > 0
                    else None
                ),
            },
            "limitations": [
                "n_citation in AMiner often reflects global citation counts across AMiner's full corpus rather than internal V10 reference counts.",
                "Publication year ordering can be noisy due to same-year citations, preprints, errata, or metadata errors.",
                "Statistical evidence alone does not establish an approved Data Contract; human approval in DE-04 is required before emitting canonical directed edges.",
            ],
        }
        with open(
            reports_dir / "reference_direction_evidence.json",
            "w",
            encoding="utf-8",
            newline="\n",
        ) as fh:
            json.dump(direction_evidence, fh, indent=2, ensure_ascii=False)
            fh.write("\n")

        # Close and remove temporary SQLite index before manifest & publish.
        index.close()
        index = None
        if db_path.exists():
            db_path.unlink()

        # ------------------------------------------------------------------
        # Write Manifest & Handoff README
        # ------------------------------------------------------------------
        internal_filename = (
            "citation_edges_internal.jsonl"
            if config.contract_direction == "paper_to_ref"
            else "reference_pairs_internal_unoriented.jsonl"
        )
        output_file_specs: list[tuple[str, int]] = [
            ("papers_clean.jsonl", accepted_unique_papers),
            (internal_filename, ref_counts["internal_reference_pairs"]),
            ("reference_targets_unresolved.jsonl", ref_counts["unresolved_reference_pairs"]),
            (
                "quarantine/records.jsonl",
                counters["malformed_json_records"]
                + counters["invalid_json_type_records"]
                + counters["missing_or_invalid_paper_id_records"]
                + conflicting_records,
            ),
            (
                "quarantine/reference_entries.jsonl",
                ref_counts["invalid_reference_entries"]
                + ref_counts["duplicate_reference_occurrences"]
                + ref_counts["self_reference_occurrences"]
                + field_stats["references"]["invalid_type"],
            ),
            ("reports/data_quality/quality_summary.json", 1),
            ("reports/reference_direction_evidence.json", 1),
        ]

        output_files_manifest: list[dict[str, Any]] = []
        for rel_name, rec_count in output_file_specs:
            p = staging_dir / rel_name
            output_files_manifest.append(
                {
                    "filename": rel_name,
                    "record_count": rec_count,
                    "byte_size": p.stat().st_size,
                    "sha256": compute_file_sha256(p),
                }
            )

        processing_ts = datetime.now(timezone.utc).isoformat()
        manifest = {
            "dataset_name": "DBLP-Citation-network",
            "dataset_version": "V10",
            "parser_version": PARSER_VERSION,
            "data_contract_version": config.data_contract_version,
            "reference_direction_status": direction_status,
            "reference_direction_convention": (
                "citing_paper_id -> cited_paper_id"
                if config.contract_direction == "paper_to_ref"
                else None
            ),
            "input_files": input_metadata,
            "output_files": output_files_manifest,
            "processing_timestamp": processing_ts,
            "processing_status": "SUCCESS",
            "known_warnings": known_warnings,
        }
        with open(staging_dir / "manifest.json", "w", encoding="utf-8", newline="\n") as fh:
            json.dump(manifest, fh, indent=2, ensure_ascii=False)
            fh.write("\n")

        if config.contract_direction == "paper_to_ref":
            _write_handoff_readme(staging_dir, manifest)

        # Close file logger before atomic rename on Windows.
        LOGGER.info("Finalizing staged outputs for %s", output_dir)
        LOGGER.removeHandler(file_handler)
        file_handler.close()

        # ------------------------------------------------------------------
        # Atomic Publish from Staging -> Output Directory
        # ------------------------------------------------------------------
        if output_dir.exists():
            shutil.rmtree(output_dir)
        staging_dir.rename(output_dir)
        LOGGER.info("Successfully published canonical outputs to %s", output_dir)

        return {
            "manifest": manifest,
            "quality_summary": quality_summary,
            "direction_evidence": direction_evidence,
        }
    except Exception:
        LOGGER.removeHandler(file_handler)
        try:
            file_handler.close()
        except Exception:
            pass
        if index is not None:
            try:
                index.close()
            except Exception:
                pass
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        if db_path.exists():
            try:
                db_path.unlink()
            except OSError:
                pass
        raise
