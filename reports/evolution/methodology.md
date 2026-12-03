# TE-01 methodology

## Committed-report dashboard (default)

The default dashboard reads four report blobs from a pinned Git HEAD, as listed
in the dashboard guide. It reuses the reported global counts, degree histograms,
summary quantiles, Pearson correlations and three independent top-20 lists. It
does not read ZIP files or launch Spark. Histogram buckets combine exact counts
into inclusive [0], [1], [2–3], [4–7], ... ranges without changing the total.
Reported quantiles are displayed directly. Optional log(1+n) scaling preserves
the zero-degree bucket.

Ranking filters are restricted to the selected reported list; original ranks,
nulls, zero values and truncated titles are preserved. Year-filtered top-20 rows
are not a publication-year cohort analysis. No yearly corpus/term metrics are
inferred from aggregate or top-20 reports. PageRank nonconvergence and unavailable
original analytics revision are retained. Matching graph counts alone do not
verify graph/analytics run linkage. The remaining sections describe the separate
optional cohort-generation mode, not calculations performed by the default UI.

## Cohorts and metric sources

Canonical metadata owns paper counts and `n_citation_source`; GA-01 supplies
internal graph degree and PageRank from a pinned, matching graph run. A metadata
left join preserves papers without graph metrics. Yearly analysis excludes null
year, `OUT_OF_RANGE_YEAR`, and integers outside [1800, 2030]. Missing graph rows
affect only graph-metric denominators. Null citation is not zero. Each metric
exports a valid count; means divide its sum by that count.

All metrics are current dataset/graph snapshots grouped by publication year.
Neither citation count nor PageRank is a time-stamped citation event series.
Median and p90 are Spark empirical approximate quantiles with configurable
accuracy (default 10000, relative rank error at most approximately 1/accuracy),
not interpolation/averaging of two central observations. Null-only cohorts have
null summaries. Never average yearly medians into a combined-period median.

Within-year metric percent rank uses `(rank - 1)/(N - 1)` on non-null values.
Singleton rank is explicitly 1. Ties receive their minimum rank: an all-equal
multi-paper cohort has percentile 0, and tied maxima need not reach 1. This is
an ordering statistic, not proof of equal influence across paper ages.

Top K is selected per year, scope and metric, ordered score DESC / paper_id ASC.
Taking the same ordered top K from their union gives the exact top K for a year
range, absent additional search filtering. Search is only over those selected
representatives and cannot guarantee full-corpus query recall.

## Text and vocabulary

Lexicon/tokenizer version 1.0.0 is defined in `scripts/evolution/trends.py` and
recorded with the complete stop list and topic map in each manifest. Concatenate
actual title/abstract, lowercase, replace non-ASCII-alphanumeric runs (including
hyphens) with spaces, split whitespace. Unigrams need at least two characters,
one ASCII letter and must not be in the fixed English/academic stop list. Exact
word-boundary matches add curated phrases such as neural network, machine
learning and cloud computing. No stemming, translation, invented abstracts or
learned topic model is used.

`array_distinct` counts each term/topic once per paper, including when repeated
across title and abstract. Topic membership is an inspectable OR of lexicon
matches; topics can overlap, so their counts must not be summed as a partition of
the corpus. Topic labels are heuristic and have no evaluated semantic accuracy.

Retain terms meeting minimum corpus document support and minimum active years,
sort support DESC / term ASC, then retain at most `max_terms` (default 100).
This deliberately bounded vocabulary applies to distributed trend outputs and
dashboard alike; supported/retained counts and thresholds are recorded. It can
omit rare technologies. Topic lexicon matches are independent of this term cap.

For each year, `relative_freq = paper_freq / year_text_paper_count`, where the
denominator is all valid-year papers with non-empty normalized title/abstract,
including texts whose tokens are all removed by stop words. The denominator is
the full year's text corpus, including when a topic/term is selected. ASCII
normalization can make a non-empty original field unusable for this denominator.

## Classification

Create every integer year between valid-year minimum and maximum. A missing term
has zero occurrences in years with text; a year without text has null relative
frequency and is excluded from regression. The default split is integer midpoint
of the year bounds; `year <= split` is early and the rest late. A custom split is
recorded in the manifest.

Early/late frequency is pooled document support divided by pooled yearly text
counts, not a mean of annual frequencies. Slope is population covariance of year
and relative frequency divided by population variance of usable years.

Apply labels in this order:

1. `insufficient_data`: either window has no text or fewer than two usable years.
2. `emerging`: zero early occurrences and late support at least `min_late_papers`
   (default 20). The first observed year is retained from the complete series.
3. `rising`: positive slope and late/early pooled frequency >= 1.5 by default.
4. `declining`: negative slope and ratio <= 2/3 by default.
5. `stable_mixed`: remaining retained terms.

When early frequency is zero the ratio remains null; no division-by-zero or
unreported smoothing is used. Thresholds are exploratory choices, not significance
tests. Labels describe the entire run period and do not change with year filters.
“Emerging” means newly observed in this dataset/vocabulary, not a real invention
date. Representative papers provide a way to inspect matches.

Topic memberships currently expose yearly absolute/relative frequency and topic
filters, but do not receive rising/declining/emerging labels. Classification is
term-only in schema 1.0.0; topic-level classification is deferred until a
separate methodology and evaluation justify labels for the overlapping curated
topic lexicon. Do not infer topic trend classes from term labels.

## Dashboard and reproducibility

Precompute each year for all papers, each topic, and each retained term. Topic OR
term can be selected at one time. Counts and citation/influence charts use the
same selected scope as the paper table. Trend group affects term panels only.
Source graph/analytics IDs, coverage, exclusions and convergence warnings remain
visible. Data generation uses Spark; the server reads only a size-bounded bundle.

Manifests record versions, thresholds, source hashes, revision, dirty-tree status
and evolution-source digest. Dirty-tree fixtures are development evidence, not
proof of a committed/released production run. Verify count reconciliation,
hand-calculated fixtures and filter behavior before interpreting full-data results.
