# Graph Analytics Execution Report

> Historical Local Spark baseline captured on 2026-12-01. The original run did not record a verifiable Git revision. This report is not evidence that the current PR head ran on YARN or HDFS.

- **Run ID:** `20261201T153107Z-unknown-103542e0-cb26-4124-bd7a-9eb01263e851`
- **Execution mode:** Local Spark (application ID `local-1796139072072`)
- **Code Revision:** unavailable in the original run metadata
- **Runtime:** Spark `3.5.10` | Python `3.11.18` | Hadoop client `3.3.4`
- **Input:** validated local graph handoff snapshot (`SUCCESS`)
- **Output:** local Parquet dataset, `3,079,007` paper-metric rows
- **Scope:** local full-dataset computation only; no HDFS/YARN execution was verified by this run

## Degree Invariants & Summary

- Nodes: **3,079,007**
- Internal edges: **25,166,994**
- `sum(in_degree)`: **25,166,994** (matches `|E|`)
- `sum(out_degree)`: **25,166,994** (matches `|E|`)
- Isolated nodes (`in=0, out=0`): **353,474** (**11.4801%**)
- Degree step elapsed: **502.941s**

## PageRank Configuration & Convergence

- Implementation: `spark_dataframe_iterative`
- Parameters: `damping=0.85`, `max_iter=10`, `tol=1e-6`
- Dangling nodes: **574,884** (uniform redistribution)
- Iterations: **10**
- Convergence: **NOT_CONVERGED**
- Final L1 difference: `5.252544e-03`
- Rank sum: `1.00000000`
- PageRank step elapsed: **646.246s**

The Spark job completed, but its PageRank result was not convergence-confirmed. Do not interpret the historical job-level `SUCCESS` label as algorithm convergence.

## Comparison & Runtime

- Pearson correlation (`n_citation_source`, `in_degree`): **0.8692**
- Pearson correlation (`in_degree`, `pagerank`): **0.5211**
- Pearson correlation (`n_citation_source`, `pagerank`): **0.4952**
- Influence comparison elapsed: **882.949s**
- Total recorded elapsed time: **2,217.841s**

Re-run the current pipeline to produce a revision-bound execution report. Use the YARN runbook above for cluster evidence.
