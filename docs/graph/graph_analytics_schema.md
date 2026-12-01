# Graph Analytics Output Schema & Runbook (GA-01)

**Owner:** Tuân Ngô (`@vantuann205`)  
**Upstream Contract:** Data Contract `1.0.0` (`paper_id` string key, `citing_paper_id -> cited_paper_id`)

## 1. Output Dataset: `gold/graph_metrics/paper_metrics`

| Column | Type | Nullable | Description |
|---|---|---|---|
| `paper_id` | `string` | `false` | Canonical paper identifier (1 row per valid graph node, including isolated nodes). |
| `in_degree` | `long` | `false` | Count of internal edges where `cited_paper_id == paper_id`. |
| `out_degree` | `long` | `false` | Count of internal edges where `citing_paper_id == paper_id`. |
| `total_degree` | `long` | `false` | `in_degree + out_degree`. |
| `is_isolated` | `boolean` | `false` | `true` iff `in_degree == 0` and `out_degree == 0`. |
| `pagerank` | `double` | `false` | Iterative directed PageRank (`damping=0.85`, uniform initialization `1/N`, uniform dangling-mass redistribution). |
| `n_citation_source` | `long` | `true` | Raw upstream AMiner citation count preserved from canonical node metadata (distinct from `in_degree`). |

### Optional P1 Output: `gold/graph_metrics/communities`

When `--run-p1-lpa` is enabled and succeeds, stores `paper_id` (`string`) and `community_id` (`string`) separately so P0 consumers never depend on P1.

## 2. How to Run / Rerun

Local handoff snapshot:

```bash
python -m scripts.analytics.pipeline \
  --manifest "<handoff_dir>/manifest/graph_manifest.json" \
  --output-root gold/graph_metrics \
  --reports-dir reports/analytics \
  --output-format parquet
```

HDFS cluster / pseudo-distributed HDFS:

```bash
python -m scripts.analytics.pipeline \
  --manifest "hdfs://<namenode>:9000/project/citation-network/v10/graph/v1/runs/<run_id>/manifest/graph_manifest.json" \
  --output-root "hdfs://<namenode>:9000/project/citation-network/v10/gold/graph_metrics" \
  --reports-dir reports/analytics \
  --output-format parquet
```

Generated reports:
- `reports/analytics/degree_distribution.json`
- `reports/analytics/ranking_comparison.md` (also mirrored to `reports/analytics/influence_analysis.md`)
- `reports/analytics/analytics_execution_report.md` (also mirrored to `reports/analytics/execution_report.md`)
