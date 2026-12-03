# TE-01 implementation plan — issue #32

Owner: Hoàng Phong. Internal implementation milestone: 2026-12-03; issue due:
2026-12-04; detailed evolution/mining evidence in workbook BTL row 24: 2026-12-08.
This revision addresses the review of the original Antigravity plan.

## Current dashboard scope — user correction

The requested default is now a dashboard over committed Git reports only.
Ignore graph-handoff.zip; do not extract archives or rerun upstream analytics.
Read a pinned HEAD's degree distribution, ranking comparison, execution report
and graph manifest directly. Show global graph statistics, degree histograms,
correlations and each reported top-20 list. Year/title filters operate only on
the selected ranking; unavailable corpus-year and term/topic series are omitted.
Keep historical provenance and NOT_CONVERGED visible. The cohort pipeline below
remains an explicit optional mode, not a blocker for this requested dashboard.

## Scope and inputs

- Preserve Data Contract 1.0.0 and citation direction. Use canonical metadata and
  GA-01 metrics from the same graph run. Community labels are optional P1.
- Read manifest-declared paths and formats. Validate IDs, schemas, upstream status,
  contract version and GA-01 `source_run_id` before joining. Left join from nodes;
  canonical `n_citation_source` remains authoritative. Report missing graph rows.
- Use PySpark for all paper processing; never collect the full paper/edge table.
- No forecasting, new framework, or upstream contract modification.

## Correct aggregation and filtering

- Aggregate per `(year, scope_kind, scope_value)`: all papers, one topic, or one
  retained term. Exclude null/out-of-range years; preserve null metric values.
  Every metric has its own valid count. Publish approximate-median accuracy.
- Topic and term selectors are mutually exclusive. All charts and paper rows use
  the same scope and year range. Multi-year KPIs sum counts; never average medians.
- Compute cohort percent ranks on non-null values within the complete publication
  year. Use `(rank-1)/(N-1)`, singleton 1, ties at their minimum rank.
- Store top K for each year, scope and supported metric, ordered by metric DESC,
  paper_id ASC. Range queries merge that metric's candidates. Search is explicitly
  limited to representative papers; it is not a full-corpus search.

## Reproducible text trends

- Use actual title/abstract only. Normalize to lowercase ASCII alphanumeric words,
  replace punctuation/hyphens with spaces, drop numeric-only/short tokens and a
  versioned stop list. Include an inspectable technology-phrase/topic lexicon.
- Count each term/topic once per paper. Select vocabulary by minimum corpus
  support, minimum active years, then document support DESC / term ASC, capped by
  `max_terms`. Record this selection policy and omitted-candidate count.
- Denominator is all valid-year papers with usable text in that year, even when a
  topic/term is selected. Zero-fill absent terms in years with text; a year with
  no usable text has null relative frequency.
- Compare pooled early/late document frequencies and fit a slope over the complete
  series. Emerging requires zero early occurrences and sufficient late support;
  otherwise rising/declining require ratio and slope agreement. Labels describe
  the entire run period and do not change when a dashboard year filter changes.

## Outputs and dashboard

- Version evolution schema independently as 1.0.0. Write distributed yearly,
  term/topic and representative-paper tables; coverage; exclusions; a bounded JSON
  bundle; and a manifest recording parameters, sources, warnings and checksums.
- Enforce total row and serialized-byte bounds before collecting any bundle data.
  Exceeding a bound fails with diagnostics rather than silently truncating data.
- Publish immutable `_staging/<run_id>` to `runs/<run_id>` atomically; replace the
  production latest pointer last. Preserve failure diagnostics. Synthetic runs
  have an isolated local root and never update the production latest pointer.
- Serve local/synced or HDFS data through Python stdlib HTTP + HTML/CSS/JS/SVG.
  Provide year/topic/term filters, volume, citation/influence, trends, paper table,
  coverage and provenance. Do not replace null with zero.
- Airflow contract is already established on origin/feat/airflow-orchestration:
  pipeline stdout is only the published manifest path; logs go to stderr; readiness
  check returns nonzero on invalid input. No new Airflow implementation is needed.

## Verification and handoff

- Pure-Python tests: loader/readiness, HTTP filters, invalid combinations, nulls,
  representative search and source traceability.
- Spark fixtures: count reconciliation, null/out-of-range years, unmatched metrics,
  cohort ranks/ties, term denominators/zero years, per-topic top K, run mismatch,
  bounds and immutable publication/failure behavior.
- Run local fixture smoke test and capture real dashboard evidence where browser
  infrastructure permits. Record commands and observed results, never demo values
  as real-dataset measurements.
- Deliver schema/run guide, methodology, coverage, limitations and execution
  report. Full V2/HDFS/YARN execution requires mounted upstream data and a working
  cluster. If unavailable, record exact missing inputs/environment as blockers;
  local tests do not certify this acceptance gate.
