#!/usr/bin/env python3
"""Điểm vào CLI cho pipeline xử lý streaming dữ liệu AMiner DBLP V10 phục vụ Graph Handoff."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

# Đưa thư mục scripts/ vào sys.path để lệnh `python scripts/prepare_graph_data.py` import được gói aminer_v10.
SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from aminer_v10.pipeline import PipelineConfig, discover_input_files, run_pipeline  # noqa: E402


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Stream-process AMiner DBLP-Citation-network V10 JSONL files into "
            "canonical paper nodes, unoriented/directed reference pairs, "
            "quarantine logs, quality reports, and manifest.json."
        )
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=None,
        help="Directory containing dblp-ref-*.json files.",
    )
    parser.add_argument(
        "--input-files",
        type=Path,
        nargs="+",
        default=None,
        help="Explicit list of input JSONL files (overrides --input-dir).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="Target output directory (e.g. data/processed/aminer_dblp_v10/v1).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow overwriting an existing non-empty output directory.",
    )
    parser.add_argument(
        "--progress-interval",
        type=int,
        default=100_000,
        help="Log progress every N physical lines (default: 100000; 0 disables).",
    )
    parser.add_argument(
        "--contract-direction",
        choices=["paper_to_ref"],
        default=None,
        help=(
            "Approved citation direction from DE-04 Data Contract v1.0.0 "
            "(locked to 'paper_to_ref' for citing_paper_id -> cited_paper_id). "
            "Omit to keep reference_direction_status=UNRESOLVED."
        ),
    )
    parser.add_argument(
        "--data-contract-version",
        type=str,
        default=None,
        help="Approved Data Contract version string (e.g. 1.0.0).",
    )
    parser.add_argument(
        "--temp-dir",
        type=Path,
        default=None,
        help="Optional directory for temporary SQLite index.",
    )
    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Logging verbosity (default: INFO).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    logger = logging.getLogger("aminer_v10.cli")

    try:
        input_files = discover_input_files(args.input_dir, args.input_files)
        logger.info("Discovered %d input file(s): %s", len(input_files), [p.name for p in input_files])

        config = PipelineConfig(
            input_files=input_files,
            output_dir=args.output_dir,
            overwrite=args.overwrite,
            progress_interval=args.progress_interval,
            contract_direction=args.contract_direction,
            data_contract_version=args.data_contract_version,
            temp_dir=args.temp_dir,
        )
        result = run_pipeline(config)
        qs = result["quality_summary"]
        mf = result["manifest"]

        logger.info("=== Processing Summary ===")
        logger.info("Status: %s", mf["processing_status"])
        logger.info("Reference direction status: %s", mf["reference_direction_status"])
        logger.info("Total physical lines: %d", qs["total_physical_lines"])
        logger.info("Accepted unique papers: %d", qs["accepted_unique_papers"])
        logger.info("Exact duplicate records collapsed: %d", qs["exact_duplicate_records"])
        logger.info(
            "Conflicting duplicate IDs quarantined: %d (%d records)",
            qs["conflicting_duplicate_ids"],
            qs["conflicting_duplicate_records"],
        )
        logger.info(
            "Internal reference pairs: %d",
            qs["reference_entry_counts"]["internal_reference_pairs"],
        )
        logger.info(
            "Unresolved reference pairs: %d",
            qs["reference_entry_counts"]["unresolved_reference_pairs"],
        )
        logger.info("Invariants all passed: %s", qs["invariants_check"]["all_passed"])
        return 0
    except Exception as exc:
        logger.error("Pipeline failed: %s", exc, exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
