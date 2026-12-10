# AGENTS.md — Repository Collaboration & AI Agent Guide

Operational baseline for human contributors and AI coding agents working on `citation-network-analytics`.

## 1. Project Context

- **Purpose:** Distributed citation network analytics on AMiner DBLP-Citation-network V10 (`~3.08M` papers, `~25.17M` internal citation edges) to prepare canonical graph data and evaluate emerging technology trends.
- **Implemented Stack:**
  - **Data Engineering (`scripts/aminer_v10/`, `scripts/prepare_graph_data.py`):** Python 3.11+ standard-library streaming JSONL pipeline with SQLite disk-backed indexing.
  - **Graph Construction (`scripts/graph/`):** PySpark + Hadoop FileSystem integration (`LocalFileSystem` / `HadoopFileSystem`), explicit Spark schemas, preflight validation, and atomic run publishing (`_staging/` -> `runs/` or `failed/`).
  - **Tests (`tests/`):** `pytest` unit tests (synthetic fixtures), PySpark graph validation tests, and local Spark integration tests.
- **Retired / Out-of-Scope Stack ([ADR-0001](docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md)):**
  - Pure Java Hadoop MapReduce (`pom.xml`, `src/`) is retired; the Hadoop ecosystem layer standardizes on **HDFS + YARN + Apache Spark** (`scripts/graph/`, `scripts/analytics/`, `scripts/evolution/`).
- **Key Directories:**
  - `scripts/aminer_v10/` & `scripts/prepare_graph_data.py` — DE streaming parser, normalizer, and handoff producer.
  - `scripts/graph/` — PySpark graph validation, statistics, preview, and run manager.
  - `docs/data/` & `docs/graph/` — Approved contracts, usage guides, and storage layout.
  - `reports/data/` — Decision matrix and run readiness/audit reports.
  - `data/manifests/` — Tracked dataset manifest and SHA-256 checksums.
  - `tests/` — Unit, validation, and local Spark integration tests using `tests/fixtures/`.

## 2. Source of Truth

1. **Assigned Work & Acceptance Criteria:** GitHub Issues define task scope and acceptance gates.
2. **Canonical Data Contract:** [docs/data/data-contract-v1.md](docs/data/data-contract-v1.md) (`v1.0.0`, `APPROVED`) is authoritative for `PaperRecord`, missing/null/empty semantics, quarantine rules, and citation direction (`citing_paper_id -> cited_paper_id`).
3. **Graph Contract & Layout:** [docs/graph/graph_data_contract.md](docs/graph/graph_data_contract.md) and [docs/graph/graph_storage_layout.md](docs/graph/graph_storage_layout.md) govern graph schemas, invariants, and HDFS/local run layout.
4. **Decision Record:** [reports/data/contract_decision_matrix.md](reports/data/contract_decision_matrix.md).
5. **Do not** infer requirements from old chat logs or superseded drafts (`docs/data/data-contract-proposal-v1.md`).

## 3. Development Workflow

1. Read the assigned GitHub Issue and relevant contracts before editing.
2. Inspect target modules and existing tests first.
3. Work on a dedicated branch (e.g. `feat/issue-<id>-<slug>`, `fix/...`, `docs/...`, `chore/...`). Never push or commit directly to `main`.
4. Set up or verify the local test environment:
   ```bash
   python scripts/setup_env.py          # lightweight Python tests
   python scripts/setup_env.py --check  # inspect Python, Java, PySpark status
   ```
5. Make small, reviewable changes and run relevant tests locally:
   ```bash
   python -m pytest -v tests/test_prepare_graph_data.py tests/graph/test_run_manager.py tests/graph/test_preview.py
   ```
   With PySpark + Java 17 installed, also run:
   ```bash
   python -m pytest -v tests/graph/test_validation.py tests/graph/test_stats.py tests/graph/test_pipeline_integration.py
   ```
6. Open a Pull Request using `.github/pull_request_template.md` with exact commands run and observed results.

## 4. Engineering Rules

- **No unnecessary dependencies:** Keep `scripts/aminer_v10/` standard-library-only unless approved.
- **Streaming only:** Never load the full multi-GB dataset or full graph into driver/process memory.
- **Preserve provenance & reproducibility:** Never silently drop malformed records, duplicate conflicts, or unresolved references; follow quarantine/blocking rules.
- **Respect schema & citation semantics:** Keep `paper_id` as string, preserve `extra_fields_json`, and never reverse `citing_paper_id -> cited_paper_id`.
- **Keep raw data & generated artifacts out of Git:** Never commit `data/raw/`, `data/interim/`, `data/processed/`, credentials, `.venv/`, or `test-reports/`.
- **Honest reporting:** Never fabricate metrics, counts, checksums, or test results; state assumptions and unverified areas explicitly.

## 5. AI Coding Agent Rules

AI agents working in this repository must:
- **Inspect before editing:** Read target files, contracts, and tests before proposing or writing code.
- **Stay scoped:** Do not modify unrelated files or rewrite working modules just to match personal style.
- **Protect approved contracts:** Never silently alter `docs/data/data-contract-v1.md`, `docs/graph/graph_data_contract.md`, or citation-edge direction.
- **Verify before claiming:** Never claim tests pass unless you ran them after your final edit and observed the output; clearly distinguish passed, failed, skipped, and not executed.
- **Escalate architectural choices:** Leave major architectural or dependency decisions (such as adding a new compute framework or reversing [ADR-0001](docs/adr/0001-standardize-on-hdfs-yarn-spark-drop-java-mapreduce.md)) to Project Lead approval.
- **Avoid bloat:** Do not generate excessive boilerplate, unused abstractions, or speculative configs.
