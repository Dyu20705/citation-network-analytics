# Evolution output schema 1.0.0

Owner: Hoàng Phong. TE-01 / issue #32. This is a downstream schema; it does not
change Data Contract 1.0.0 or the graph contracts.

## Default repository-report view

With no explicit `--manifest`/`--latest`, the dashboard serves committed reports
directly and creates no evolution dataset. `/api/meta` declares
`data_mode=repository_reports`, the pinned source commit, report SHA-256 values,
historical graph/analytics IDs and preserved convergence status.
`/api/overview?degree_metric=in_degree|out_degree|total_degree` returns unfiltered
global counts, reported quantiles, correlations and inclusive degree-bin counts.
`/api/papers?sort_by=pagerank|in_degree|n_citation_source&year_min=&year_max=&query=`
filters only the selected reported top K and retains `rank_in_report`. Unsupported
corpus-year/topic filters are rejected. The table schemas and publication layout
below apply to the optional explicit evolution-manifest mode only.

## Inputs

Production requires a graph manifest with `data_contract_version=1.0.0`, a
publishable validation status, `run_id`, `counts.node_count` and
`outputs.nodes_path`, plus the GA-01 `latest.json` handoff. The latter must declare
`run_id`, matching `source_run_id`, publishable status, `output_format`,
`paper_metrics_path` and `pagerank_convergence_status`. Paths and formats come from
these documents. Relative graph paths resolve from the graph run/handoff root;
the portable `manifest/graph_manifest.json` layout is supported. Analytics paths
resolve relative to the analytics pointer. Both documents are read once and their
SHA-256 digests are recorded, pinning the mutable pointer for this execution.

Metric columns used are string `paper_id`, long `in_degree`/`out_degree`, double
`pagerank`. Non-null graph metrics must be nonnegative and finite; duplicate IDs,
unexpected paper IDs and invalid schemas block publication. Missing metric rows
are counted and preserved through a metadata-left join. Optional communities use
string `paper_id`/`community_id`; they are never required.

## Layout and publication

```text
<output-root>/
  _staging/<run_id>/
  runs/<run_id>/
    yearly_metrics/
    term_yearly_trends/
    topic_yearly_trends/
    term_summary/
    top_papers/
    data_coverage.json
    excluded_summary.json
    dashboard_bundle.json
    evolution_manifest.json
  failed/<run_id>/failure.json
  latest.json
```

Tables use the explicitly selected Parquet or Spark JSON format. The manifest
contains each table's complete Spark schema, row count and final path. JSON scalar
artifacts are UTF-8. Immutable runs publish by same-filesystem rename; an existing
run/staging/failed ID is rejected. Production `latest.json` is replaced atomically
after publication. Synthetic runs use an isolated local root, write reports there,
and never create a latest pointer. A failure before publication retains diagnostics
under `failed/`. A failure replacing latest retains the already complete run.

## Tables

`yearly_metrics` key: `(year: int, scope_kind: string, scope_value: string)`.
Scope is `all`/empty string, `topic`/lexicon name, or `term`/retained term.
Paper memberships are unique within each scope. Counts are longs:

- `paper_count`, `text_paper_count`, `title_present_count`,
  `abstract_present_count`, `missing_metric_count`, `isolated_count`,
  `null_citation_count`.
- For each of `n_citation_source`, `in_degree`, `out_degree`, `pagerank`:
  `<metric>_valid_count`, `_sum`, `_mean`, `_median`, `_p90`, `_max`.
- `isolated_ratio` is isolated count / graph-metric valid count. Null if none.

Sums, means, quantiles and maxima are nullable when no metric is available. Metric
valid counts are zero in that case. Median/p90 use `percentile_approx` with the
manifest-declared accuracy. Absent scope/year rows mean no papers in that scope;
the API returns zero paper counts and missing metric values for those years.

`term_yearly_trends` / `topic_yearly_trends` key:
`(year, scope_kind, scope_value)`. Columns: long `paper_freq`, long
`year_text_paper_count`, nullable double `relative_freq`, nullable graph
`mean_in_degree`, `total_in_degree`, `mean_pagerank`. There is one row per retained
term/observed topic and each integer year between the minimum and maximum valid
publication years. Absent occurrences have count zero. A zero text denominator
has null relative frequency.

`term_summary` key `term`: corpus and early/late document counts; early/late text
denominators; nullable pooled relative frequencies; `first_observed_year`;
`observed_text_years`; nullable `slope` and `late_early_ratio`; `trend_group` in
`emerging`, `rising`, `declining`, `stable_mixed`, `insufficient_data`.

`top_papers` key `(year, scope_kind, scope_value, ranking_metric, rank_in_scope)`:
canonical string `paper_id`, nullable `title`/`venue`, source citation and graph
metrics, nullable `community_id`, and `year_in_degree_pct`, `year_pagerank_pct`,
`year_n_citation_source_pct`. Ranking values are within the full valid publication
year, not recomputed inside a topic. Supported ranking metrics: `pagerank`,
`in_degree`, `n_citation_source`, `year_in_degree_pct`. Null ranking scores do not
enter that metric's top K. Tie order is `paper_id ASC`.

Coverage contains canonical total, valid/null/out-of-range year counts, missing
graph-row count, null/empty/present text field counts and each metric's valid
count. Per-year coverage is in `yearly_metrics` for scope `all`; graph coverage is
independent of source citation coverage. Exclusion buckets for years are disjoint;
metric absence can overlap either year bucket and must not be added to year
exclusions when reconciling paper counts.

## Manifest and dashboard contract

The manifest records evolution/data versions, run ID, Git revision, dirty-tree
status and SHA-256 of evolution source files; input manifests/digests and dataset
paths; graph/analytics run IDs; PageRank convergence; optional community usage;
parameters, thresholds, vocabulary/lexicon version; schemas, counts, exclusions,
warnings and bundle SHA-256/byte size. `latest.json` contains `schema_version`,
`status`, `run_id`, `manifest_path`.

The bundle repeats the five bounded tables and coverage. Distributed JSON byte
lengths and row counts are measured before collection; exceeding either explicit
limit fails. The final encoded payload is checked again. The dashboard checks
artifact presence, schema version, row counts, canonical count reconciliation and
bundle checksum. Empty term/topic tables are valid when support thresholds yield
no terms; zero valid-year papers block the pipeline.

API: `/api/meta`, `/api/overview`, `/api/papers`. Year/topic/term filters apply to
cohort charts and papers. Topic and term cannot be combined. Trend-group filtering
affects term views, not paper counts. No combined-period median is derived from
yearly medians. Paper requests allow `limit <= top_k_papers`; representative search
is explicitly not complete corpus search.

Airflow: pipeline stdout is only the final manifest path; diagnostics go to
stderr. `dashboard --check` validates readiness and returns 0 or a nonzero error.
XCom should carry the manifest path only. Configure these owner-provided commands
in Duy's DAG; this module does not implement or change Airflow tasks.
