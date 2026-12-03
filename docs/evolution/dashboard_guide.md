# Running TE-01 evolution and dashboard

The default dashboard reads only reports already committed in this Git checkout.
It needs Python 3.11+ and Git; no Spark, HDFS or archive extraction is involved.
Dashboard serving uses the Python standard library. Activate `.venv` or use
`.venv/bin/python` in the commands.

## Default dashboard: committed report data

```bash
python -m scripts.evolution.dashboard --check
python -m scripts.evolution.dashboard
```

Open `http://127.0.0.1:8080`. If the earlier fixture dashboard is still running,
stop it and restart with this command without `--manifest`/`--latest`.

The server pins `HEAD` at startup and reads these Git blobs directly:

- `reports/analytics/degree_distribution.json`: graph counts, degree histograms,
  means and reported quantiles.
- `reports/analytics/ranking_comparison.md`: the three separate top-20 lists and
  Pearson correlations.
- `reports/analytics/analytics_execution_report.md`: original analytics run and
  PageRank convergence status.
- `reports/graph/graph_manifest.json`: graph run and shared count reconciliation.

The dashboard displays real reported statistics, degree distributions and top
papers. Switch in/out/total degree, use linear or log(1+n) paper counts, and select
the existing ranking by citation, in-degree or PageRank. Year/title/ID filters
apply only to the selected reported top 20, retaining the original ranks. Corpus
summary cards do not change with those paper filters. Titles are the truncated
strings supplied by the report. Degree buckets are [0], [1], [2–3], [4–7], etc.;
their counts sum to the reported number of papers. Quantiles come from the source
summary, not from rebinned chart data.

The source commit and report SHA-256 hashes are available in the provenance panel.
This commit identifies the saved reports, not the original analytics code: that
historical revision was not recorded. PageRank remains visibly `NOT_CONVERGED`.
Matching graph counts do not prove exact graph/analytics run linkage.

No `graph-handoff.zip`, local datasets, generated fixture output or uncommitted
report edits are read in this mode. No degree/PageRank computation is launched.
Yearly corpus influence and term/topic charts are omitted because the committed
reports do not contain those series. Use `--repo-root <checkout>` to select another
Git repository containing the same report layout.

The following generation pipeline is optional and requires explicit arguments;
it is not a prerequisite for the report dashboard. PySpark 3.5 and Java 17 are
needed only for that separate pipeline. Mock datasets, their companion Spark
checks and generated demo reports stay local and are excluded from Git.

## Real local or HDFS data

Obtain Hiếu's pinned graph manifest and Tuân's current GA-01 handoff. Confirm
the GA-01 pointer refers to the same graph `run_id`. Do not substitute the archive
manifest in `data/manifests/` or historical report paths for live input handoffs.

```bash
python -m scripts.evolution.pipeline \
  --graph-manifest '<actual-graph-manifest-path-or-hdfs-uri>' \
  --analytics-latest '<actual-GA01-latest-json-path-or-hdfs-uri>' \
  --output-root '<actual-output-root-or-hdfs-uri>' \
  --reports-dir reports/evolution \
  --master yarn

python -m scripts.evolution.dashboard --check --latest '<output-root>/latest.json'
python -m scripts.evolution.dashboard --latest '<output-root>/latest.json'
```

`--master yarn` needs the cluster's Hadoop/YARN client configuration and working
HDFS permissions. For a real local handoff use `--master 'local[4]'`. Paths above
are placeholders, not discovered cluster addresses. The default vocabulary
requires 20 papers; adjust explicit thresholds for the corpus and retain them in
the manifest. `--split-year`, `--rising-ratio`, `--declining-ratio`,
`--min-active-years`, `--max-terms` control trend selection/classification.

For HDFS dashboard loading, the server machine needs the `hdfs` CLI, Hadoop
configuration and read permissions; serving does not start Spark. Alternatively
copy an entire immutable run locally and rewrite a local copy of the manifest's
output paths to the copied artifacts, keeping original input lineage unchanged.
Bundle checksum must still match. Keep the original manifest for audit.

Pin `--manifest` for reproducible demos; `--latest` is read only at server startup.
The default bind address is local. Use an SSH tunnel to access a remote dashboard;
the HTTP server is intended for local/trusted demo use, not public hosting.

## Handoff and failure inspection

Set `CNA_EVOLUTION_COMMAND` to the pipeline command using upstream XCom paths;
set `CNA_DASHBOARD_DATA_CHECK_COMMAND` to the readiness check using the evolution
manifest XCom. Spark logs are on stderr; stdout contains one manifest path.
The current GA-01 CLI prints a JSON count summary, so Tuân/Duy must configure its
Airflow command/wrapper to return the actual GA-01 handoff path. A count summary
is not an analytics manifest. This module does not guess paths from that summary.
Failures return nonzero; check `<output-root>/failed/<run_id>/failure.json`.
Never modify published tables or overwrite a successful run.

If bundle bounds are exceeded, reduce `--max-terms`/`--top-k-papers`, or deliberately
raise limits after checking driver/browser capacity. Dashboard loading currently
limits each bundle to 16 MiB. No partial bundle is silently published.

Run tests:

```bash
python -m pytest -v tests/evolution/test_dashboard.py
python -m pytest -v tests/evolution/test_repository_reports.py
```

HDFS/YARN acceptance still requires a real cluster run, manifest, table counts and
logs; passing the report-dashboard tests alone is insufficient.
