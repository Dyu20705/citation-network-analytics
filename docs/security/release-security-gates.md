# Release Security Gates

[Documentation Hub](../README.md) · [Security Policy](../../SECURITY.md) · [Project Closure Runbook](../release/project-closure-and-evidence-guide.md)

## 1. Airflow execution trust boundary

The DAG executes code only from /opt/cna/releases/app/citation-network-analytics. app_dir is not a user-overridable DAG parameter. Runtime preflight rejects root execution, path redirection, symlinks and writable deployment ancestors or executable code paths. The airflow service account must not be able to modify deployed code.

RAW_DIR is constrained beneath /opt/cna/shared/data/raw; symlink escapes are rejected. SHARED_ROOT is pinned to /opt/cna/shared. Numeric DAG parameters have bounded schemas; pagerank_tol must be finite and in (0, 1].

Deployment requirements:
- Deploy source through a controlled owner/root process, not a member workspace.
- Keep the release directory and executable source read-only to the airflow account and shared developer groups.
- Keep generated data, logs, reports and Spark outputs outside the source tree.

## 2. Release provenance

Before a non-dry-run release:
- A tag push must use the exact refs/tags/<tag> event ref, the tag must dereference to GITHUB_SHA, and that commit must be reachable from origin/main.
- A manual release must run from refs/heads/main at the current origin/main SHA.
- Manual release refuses an already existing Git tag. A tag push refuses to publish if its tag does not identify the checked-out commit.
- Tags are restricted to vMAJOR.MINOR.PATCH[-prerelease] or project-final.
- GitHub Release is created once with an explicit --target GITHUB_SHA; existing releases are never edited or overwritten.

Workflow inputs are passed through environment variables. A lineage override is restricted to results/cloud_snapshot_YYYYMMDD/cloud_run_lineage.json.

## 3. Fail-closed artifact redaction

Run:
~~~bash
sudo apt-get install tesseract-ocr
python -m scripts.release.scan_security_artifacts
~~~

The scan covers documentation, evidence, deployment configuration, workflow files, release scripts and source files (excluding test fixtures and raw datasets). It inspects:
- Text/config/source files and release evidence, including JSONL and checksums.
- All XML and relationship parts in DOCX files, including headers, footers and comments.
- Embedded DOCX images and standalone PNG/JPEG/WebP images through Tesseract OCR.
- AWS access/secret-key patterns, EC2 identifiers, private hostnames, private IPv4 ranges, AWS account ARNs, private-key blocks, GitHub/Slack/Bearer tokens and credential-bearing URLs.

Any unreadable file, malformed Office archive, unsupported embedded DOCX media, missing OCR engine, OCR timeout or OCR failure blocks the scan. Release workflow installs Tesseract before the closure gate.

## 4. CI enforcement

The security-scan job runs for pull requests and pushes to main. The release workflow repeats redaction in the closure gate before building the evidence bundle. Unit tests stub OCR for deterministic tests; CI runs the real OCR engine against repository assets.

## 5. Limits and manual review

Pattern scanning and OCR reduce accidental disclosure but cannot prove an artifact is safe. OCR can miss small, blurred, rotated, low-contrast or non-Latin text; custom secrets may not match known patterns; binary formats outside the allowlist are not inspected. A human reviewer must inspect every screenshot and binary artifact in the PR, and any new artifact type must be added to the scanner before release.

This is not a historical Git secret scan and does not revoke credentials. If a real credential was committed, rotate/revoke it and investigate history; deleting the current file is insufficient.

## 6. Stage D evidence/source compatibility

The Stage D run identifier must embed one full 40-character Git revision. That revision must exist in repository history, be an ancestor of the release commit, and have no subsequent changes in `scripts/evolution/`, `scripts/graph/run_manager.py` or `scripts/graph/schemas.py`. A mismatch blocks release; rerun Stage D against the current source and capture a new lineage snapshot. The current `cloud_snapshot_20261212` records revision `243269c4f3e97578e70930e95a3adf26d6c4cad3`, which predates the evolution pipeline changes merged after that run, so it is not yet valid release evidence for the current code.
