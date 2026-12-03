# Dashboard from committed reports

Current user scope: use only data already in Git. Ignore graph-handoff.zip and
do not run ingestion, graph construction, degree or PageRank. The default command
is now `python -m scripts.evolution.dashboard`.

## Sources observed

Source commit: `e17542aa563198b4817b24b3d56019c7d6138f80`. The server reads the four
fixed report blobs from that commit using Git, not uncommitted files or generated
fixture artifacts. A restart pins whichever HEAD is current at startup.

| Source | Used for |
|---|---|
| reports/analytics/degree_distribution.json | Global counts, exact degree histograms and reported summary quantiles |
| reports/analytics/ranking_comparison.md | Three separate top-20 lists and Pearson correlations |
| reports/analytics/analytics_execution_report.md | Historical analytics run and PageRank convergence status |
| reports/graph/graph_manifest.json | Graph run and count consistency |

Observed source values: **3,079,007 papers**, **25,166,994 internal edges**,
**353,474 isolated papers**. Each ranking list has **20 rows**. The PageRank
report says **NOT_CONVERGED**, after **10 iterations**. These are reused source
observations, not calculations performed by the dashboard.

Year/title/ID filters operate only within the selected reported top 20, retaining
its original ranks and membership. They do not change global counts or degree
distributions. Corpus publication-year and term/topic trends are not available
from these committed reports and are not displayed in this mode. The reported
titles are truncated. The original analytics code revision and exact source
graph-run linkage were not recorded; matching counts alone do not verify lineage.

## Verification performed — 2026-12-03

```bash
.venv/bin/python -m scripts.evolution.dashboard --check

.venv/bin/python -m pytest -v tests/evolution/test_repository_reports.py tests/evolution/test_dashboard.py tests/test_prepare_graph_data.py tests/graph/test_run_manager.py tests/graph/test_preview.py --junitxml=test-reports/repository-dashboard.xml

.venv/bin/python -m compileall -q scripts/evolution tests/evolution
git diff --check
```

Readiness returned exit 0 for the historical analytics run. Pytest observed
**64 passed, 12 subtests passed** in **1.43 seconds**, with no failures or skips.
HTTP tests exercised the report-mode HTML and filtered API results. JavaScript
syntax was checked using Node for both dashboard templates. Compilation and diff
checks passed. No archive was opened and no Spark job was run for this mode.
Browser visual/mobile verification is not claimed by these checks.

The optional cohort pipeline remains separate. Mock datasets, their companion
Spark checks and synthetic execution reports are kept local and excluded from
Git. This report does not claim completion of unavailable TE-01 yearly/topic
acceptance criteria.
