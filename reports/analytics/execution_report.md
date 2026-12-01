# Graph Analytics Execution Report

- **Run ID:** `20261201T153107Z-unknown-103542e0-cb26-4124-bd7a-9eb01263e851`
- **Status:** `SUCCESS`
- **Code Revision:** `unknown`
- **Spark Version:** `3.5.10` | **Python:** `3.11.18` | **Hadoop:** `3.3.4`
- **Application ID:** `local-1796139072072`
- **Manifest:** `/mnt/c/Users/NGO VAN TUAN/Downloads/graph-handoff/graph-handoff/manifest/graph_manifest.json` (source run `20261129T094258Z-8e0193953857efe371c17579be41b69d3715a7d4-a54d2b76-3116-42f2-a96d-f1ccfbfe3461`, validation `SUCCESS`)
- **Nodes Input:** `/mnt/c/Users/NGO VAN TUAN/Downloads/graph-handoff/graph-handoff/nodes` (**3,079,007** papers)
- **Edges Input:** `/mnt/c/Users/NGO VAN TUAN/Downloads/graph-handoff/graph-handoff/edges/internal` (**25,166,994** internal edges)
- **Output (`paper_metrics`):** `/mnt/f/citation-network-analytics/gold/graph_metrics/paper_metrics` (`parquet`, **3,079,007** rows)

## Degree Invariants & Summary

- `sum(in_degree)`: **25,166,994** (matches `|E|`: `True`)
- `sum(out_degree)`: **25,166,994** (matches `|E|`: `True`)
- Isolated nodes (`in=0, out=0`): **353,474** (11.4801%)
- Degree step elapsed: **502.941s**

## PageRank Configuration & Convergence

- Implementation: `spark_dataframe_iterative` (GraphFrames used: `False` — No GraphFrames dependency in pinned PySpark 3.5 runtime)
- Parameters: `damping=0.85`, `reset_probability=0.15`, `max_iter=10`, `tol=1e-06`
- Dangling nodes: **574,884** (mass redistributed uniformly across all N nodes)
- Iterations run: **10**, converged: `False`, final L1 diff: `5.252544e-03`
- Rank sum: `1.00000000` (min `9.345470e-08`, max `9.025887e-04`)
- PageRank step elapsed: **646.246s**

## Comparison & P1 Community Detection

- Influence comparison elapsed: **882.949s**
- P1 Label Propagation: `{"executed": false, "status": "SKIPPED", "reason": "Not requested (--run-p1-lpa not set)"}`
- **Total Pipeline Elapsed:** **2217.841s**
