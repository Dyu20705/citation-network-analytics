"""Run repository redaction scanning without requiring completed cloud lineage."""
from __future__ import annotations

import sys
from pathlib import Path

from scripts.release.check_closure_readiness import (
    _check_sensitive_patterns,
    _collect_redaction_targets,
    find_latest_lineage_file,
)

def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    lineage = find_latest_lineage_file(repo_root)
    targets = _collect_redaction_targets(repo_root, lineage)
    result = _check_sensitive_patterns(targets)
    status = "PASS" if result.passed else "BLOCK"
    print(f"[{status}] {result.message}")
    return 0 if result.passed else 2

if __name__ == "__main__":
    sys.exit(main())
