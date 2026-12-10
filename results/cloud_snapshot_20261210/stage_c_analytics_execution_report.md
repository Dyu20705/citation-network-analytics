# Graph Analytics Execution Report

- **Run ID:** `20261209T043911Z-bac12cc9ec48-2d4244f9-269d-495a-ac86-c23683f0d01d`
- **Status:** `SUCCESS_WITH_WARNINGS`
- **Code Revision:** `bac12cc9ec48a8afde5ea86bb4d84674fc2e701d`
- **Spark Version:** `3.5.10` | **Python:** `3.11.18` | **Hadoop reported by this execution report:** `3.3.4`
- **Version caveat:** the host-level infrastructure snapshot reports Hadoop `3.5.0`. The captured files do not resolve whether `3.3.4` is the Spark-side Hadoop client/runtime or a different distribution; do not treat the two values as interchangeable or as independent compatibility proof.
- **Application ID:** `application_1796733313458_0002`
- **Execution mode:** `configured Spark master`
- **Manifest:** `hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd/manifest/graph_manifest.json` (source run `20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd`, validation `SUCCESS`)
- **Nodes Input:** `hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd/nodes` (**3,079,007** papers)
- **Edges Input:** `hdfs://localhost:9000/cna/graph/v1/runs/run_id=20261207T064038Z-bac12cc9ec48a8afde5ea86bb4d84674fc2e701d-3d4043bb-4a01-4c39-9ac7-0182f2f00cfd/edges/internal` (**25,166,994** internal edges)
- **Published Output (`paper_metrics`):** `hdfs://localhost:9000/cna/analytics/runs/20261209T043911Z-bac12cc9ec48-2d4244f9-269d-495a-ac86-c23683f0d01d/paper_metrics` (`parquet`, **3,079,007** rows)
- **Latest Pointer:** `hdfs://localhost:9000/cna/analytics/latest.json`

## Warnings

- ⚠️ PageRank did not converge within max_iter=20 (final_l1_diff=1.291350e-04, tol=1e-06). Results are NOT convergence-confirmed.

## Degree Invariants & Summary

- `sum(in_degree)`: **25,166,994** (matches `|E|`: `True`)
- `sum(out_degree)`: **25,166,994** (matches `|E|`: `True`)
- Isolated nodes (`in=0, out=0`): **353,474** (11.4801%)
- Degree step elapsed: **123.026s**

## PageRank Configuration & Convergence

- Implementation: `spark_dataframe_iterative` (GraphFrames used: `False` — No GraphFrames dependency in pinned PySpark 3.5 runtime)
- Parameters: `damping=0.85`, `reset_probability=0.15`, `max_iter=20`, `tol=1e-06`
- Dangling nodes: **574,884** (mass redistributed uniformly across all N nodes)
- Iterations run: **20**, convergence status: `NOT_CONVERGED` (`converged=False`), final L1 diff: `1.291350e-04`
- Rank sum: `1.00000000` (min `9.336357e-08`, max `1.200843e-03`)
- PageRank step elapsed: **2173.42s**

## Comparison & P1 Community Detection

- Influence comparison elapsed: **172.926s**
- P1 Label Propagation: `{"executed": false, "status": "SKIPPED", "reason": "Not requested (--run-p1-lpa not set)"}`
- **Elapsed before final publication:** **2727.148s**
