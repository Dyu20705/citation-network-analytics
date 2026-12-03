# TE-01 limitations and verification boundary

The current default dashboard uses committed Git reports only; see
[repository dashboard evidence](repository_dashboard.md). It shows global
statistics, histograms, correlations and reported top-20 lists. It does not need
the ZIP, HDFS or a full metrics dataset. The corpus-year/term limitations below
describe the separate optional cohort pipeline, not a reason to block that view.

- Citation and PageRank are snapshots grouped by publication year. Older papers
  have had more opportunity to accumulate citations; percentile ranking does not
  eliminate selection bias. No historical citation-activity or forecasting claim
  is supported by this module.
- Graph degree counts only accepted internal references. Unresolved targets are
  audit-only and never added as nodes/edges; missing targets and quarantine can
  affect observed influence. Do not assume their count from a different run.
- Null/out-of-range year papers cannot enter yearly series. Missing citation or
  graph rows use separate denominators; absent metrics are never inferred as zero.
- Title/abstract coverage, ASCII normalization, language, stop words and phrase
  variants affect term recall. No abstracts are fabricated. The deterministic
  lexicon and capped vocabulary are transparent heuristics with no semantic
  accuracy evaluation. Topics overlap and their counts are not additive.
- Relative frequencies and thresholds describe this corpus. No uncertainty or
  causal inference is supplied; newly observed terms need not be new technologies.
- Topic categories expose frequency series only. Rising/declining/emerging
  classification is currently term-only; overlapping curated topics are not
  assigned trend labels in schema 1.0.0.
- Representative top K supports metric/year/scope filtering. Search covers only
  representatives, not every paper. Topic and term intersections are not supported.
- Upstream NOT_CONVERGED PageRank is accepted only with an explicit warning;
  downstream ranking does not establish convergence. Optional community labels
  are displayed only when supplied and never required.
- Bundle row/byte bounds fail closed. High vocabulary/top-K settings can exceed
  browser/driver limits; tune explicit parameters and retain the manifest. Spark
  quantiles are approximate and their accuracy is recorded.
- Full V2 and GA-01 artifacts were not found at the inspected local handoff/default
  paths during implementation; the `hdfs` command was unavailable in this session.
  Cluster endpoints/configuration were not supplied. Local synthetic tests do not
  verify real HDFS/YARN execution, runtime, scalability or full-dataset findings.
  These remain explicit acceptance gates pending upstream/cluster access.
