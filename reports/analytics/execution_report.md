# Graph Analytics Execution Report

> Verified AWS EC2 / Spark-on-YARN / HDFS Stage C execution snapshot captured on `2026-12-10` (synced from `results/cloud_snapshot_20261210/stage_c_analytics_execution_report.md`). Public cloud identifiers are redacted.

- **Run ID:** `20261210T061206Z-bac12cc9ec48-4728fa80-bb7a-493b-a6d4-8ed88761ad5e`
- **Status:** `SUCCESS`
- **Code Revision:** `bac12cc9ec48a8afde5ea86bb4d84674fc2e701d`
- **Spark Version:** `3.5.10` | **Python:** `3.11.18` | **Hadoop reported by this execution report:** `3.3.4`
- **Version caveat:** the host-level infrastructure snapshot reports Hadoop `3.5.0`. The captured files do not resolve whether `3.3.4` is the Spark-side Hadoop client/runtime or a different distribution; do not treat the two values as interchangeable or as independent compatibility proof.
- **Application ID:** `application_1796733313458_0004`
- **Execution mode:** `configured Spark master` (YARN on shared AWS EC2)
- **Manifest:** `hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd/manifest/graph_manifest.json` (source run `20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd`, validation `SUCCESS`)
- **Nodes Input:** `hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd/nodes` (**3,079,007** papers)
- **Edges Input:** `hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd/edges/internal` (**25,166,994** internal edges)
- **Published Output (`paper_metrics`):** `hdfs://localhost:9000/cna/analytics/runs/20261210T061206Z-bac12cc9ec48-4728fa80-bb7a-493b-a6d4-8ed88761ad5e/paper_metrics` (`parquet`, **3,079,007** rows)
- **Latest Pointer:** `hdfs://localhost:9000/cna/analytics/latest.json`

## Degree Invariants & Summary

- Nodes: **3,079,007**
- Internal edges: **25,166,994**
- `sum(in_degree)`: **25,166,994** (matches `|E|`: `True`)
- `sum(out_degree)`: **25,166,994** (matches `|E|`: `True`)
- Isolated nodes (`in=0, out=0`): **353,474** (**11.4801%**)
- Degree step elapsed: **117.422s**

## PageRank Configuration & Convergence

- Implementation: `spark_dataframe_iterative` (GraphFrames used: `False` — No GraphFrames dependency in pinned PySpark 3.5 runtime)
- Parameters: `damping=0.85`, `reset_probability=0.15`, `max_iter=100`, `tol=1e-06`
- Dangling nodes: **574,884** (mass redistributed uniformly across all N nodes)
- Iterations: **50**
- Convergence: **CONVERGED** (`converged=True`, `--strict-convergence` enforced)
- Final L1 difference: `8.840672e-07`
- Rank sum: `1.00000000` (min `9.334472e-08`, max `1.289300e-03`)
- PageRank step elapsed: **1,325.642s**

## Comparison & P1 Community Detection

- Pearson correlation (`n_citation_source`, `in_degree`): **0.8692**
- Pearson correlation (`in_degree`, `pagerank`): **0.5055**
- Pearson correlation (`n_citation_source`, `pagerank`): **0.4802**
- Influence comparison elapsed: **54.732s**
- P1 Label Propagation: `{"executed": false, "status": "SKIPPED", "reason": "Not requested (--run-p1-lpa not set)"}`
- **Elapsed before final publication:** **1,619.189s**
