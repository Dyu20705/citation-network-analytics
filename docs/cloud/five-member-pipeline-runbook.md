# Five-Member End-to-End Pipeline Runbook on Shared EC2

> **Scope:** Run the currently implemented Citation Network Analytics stages on the shared single-node EC2 development environment. This is a sample-scale development workflow, not a production or highly available deployment.

**Related guides:** [Shared EC2 environment](shared-ec2-development-environment.md) · [EC2 operations](ec2-operations-runbook.md) · [Capacity report](resource-capacity-report.md) · [Data processing usage](../data/processing_usage.md) · [Graph pipeline](../graph/graph_pipeline_runbook.md) · [Graph analytics](../graph/graph_analytics_schema.md) · [Evolution and dashboard](../evolution/dashboard_guide.md)

## 1. Readiness and limitations

PR #48 verifies the shared platform and developer Linux accounts, but the following gates remain:

| Gate | Current evidence | Operational consequence |
|---|---|---|
| Human IAM/SSM onboarding | **Blocked:** the 2026-12-03 audit found zero MFA devices enrolled for all five IAM users | Each developer must enroll their own MFA device and verify an interactive SSM Run As session |
| Platform services | **Verified:** nine required systemd services recovered after reboot; the host healthcheck passed | HDFS, YARN, Spark History Server, PostgreSQL and Airflow are installed and managed by systemd |
| Five Linux accounts | **Verified:** account, workspace, HDFS, Spark and Airflow checks passed | Linux identities exist; this does not prove that human IAM login or concurrent human SSM sessions work |
| Full AMiner V10 on current EBS | **Blocked:** 30 GiB root volume, approximately 21 GiB free; full extraction/processing was not run | Do not upload, extract or process the full archive on this volume |
| Application-level Airflow DAG | **Not implemented in the repository** | The current platform smoke DAG is not the research pipeline. Run the application stages sequentially using the CLIs below until a reviewed project DAG is implemented |

The capacity report estimates that the archive, extracted JSONL, canonical outputs, HDFS copies and Spark working data exceed the current root-volume budget. The HDFS DataNode stores data on this EC2 host, so copying a local handoff to HDFS also consumes the same EBS capacity. The report recommends keeping the combined local/HDFS development sample workload below roughly 1–2 GiB. Start with a small, measured sample (for example, 10k–100k papers); do not assume that this record count guarantees a particular byte size.

**Current objective:** complete a reproducible sample run through every implemented application stage and capture its manifests and validation evidence. A full-dataset cloud run requires a separate, explicitly approved storage plan and a fresh capacity assessment.

## 2. Pipeline architecture and storage locations

The implemented application flow is:

~~~text
AMiner raw JSONL
    |
    v
Bảo: Python streaming processor + SQLite reference index
    |
    v
Canonical local handoff + manifest.json
    |
    | Copy the complete handoff directory, preserving filenames and manifest
    v
HDFS /cna/processed/<handoff-id>/
    |
    v
Hiếu: PySpark graph validation + materialization on YARN
    |
    v
HDFS /cna/graph/v1/runs/run_id=<graph-run-id>/
    |   manifest/graph_manifest.json
    v
Tuân: Degree + PageRank + influence comparison on YARN
    |
    v
HDFS /cna/analytics/ (including latest.json)
    |
    v
Phong: Yearly evolution + term/topic trends on YARN
    |
    v
HDFS /cna/evolution/ (including latest.json)
    |
    v
Dashboard readiness check + private UI on port 8090
~~~

Use these paths for this EC2 environment:

| Purpose | Path |
|---|---|
| Shared raw sample input | /opt/cna/shared/data/raw/<dataset-id>/ |
| Local canonical handoff | /opt/cna/shared/data/processed/<handoff-id>/ |
| HDFS canonical handoff | /cna/processed/<handoff-id>/ |
| Published graph runs | /cna/graph/v1/runs/run_id=<graph-run-id>/ |
| Graph analytics output | /cna/analytics/ |
| Evolution output | /cna/evolution/ |
| Shared local execution reports | /opt/cna/shared/reports/<stage>/<run-id>/ |

The graph storage design document contains /project/citation-network/v10/... as an earlier illustrative root. For this EC2 environment, pass /cna/graph/v1 explicitly with --output-root; do not rely on the graph CLI's older default.

### Manifest handoff chain

Each stage consumes a different manifest. Passing the wrong manifest is a pipeline error.

| Producer | Consumer input | Required relationship |
|---|---|---|
| Bảo / data processor | manifest.json | Data Contract 1.0.0, processing SUCCESS, resolved direction citing_paper_id -> cited_paper_id |
| Hiếu / graph pipeline | manifest/graph_manifest.json | Graph validation SUCCESS or PASS_WITH_WARNINGS; pins the data handoff and graph run |
| Tuân / analytics | latest.json | source_run_id must equal the graph manifest run_id; declares paper_metrics_path, output_format and PageRank convergence |
| Phong / evolution | latest.json plus evolution_manifest.json | Evolution manifest pins the same graph run and analytics run |

The archive checksum manifest under data/manifests/ is not the processed DE handoff. The graph stage consumes the processor-generated manifest.json.

## 3. Team responsibilities and handoff ownership

| Member | Responsibility in this cloud workflow | Required handoff |
|---|---|---|
| **Duy** | Project lead, EC2/Airflow operations, run coordination, reviewed deployment and end-to-end acceptance | One reviewed Git revision, run IDs and manifest paths, controlled DAG deployment and final run record |
| **Bảo** | Raw-data provenance/inventory, quality review, canonical processing and DE handoff | Immutable canonical handoff on HDFS, manifest.json, quality summary, counts and checksums |
| **Hiếu** | Graph construction, source preflight, graph validation and HDFS graph publication | Pinned graph_manifest.json, validation report and graph statistics |
| **Tuân** | P0 graph metrics: in-degree, out-degree, total degree, isolated nodes, PageRank and ranking comparison | Analytics latest.json, paper_metrics path, degree/ranking reports and convergence status |
| **Phong** | Publication-year evolution, term/topic trends, yearly-normalized ranking and dashboard | Evolution latest.json, evolution_manifest.json, coverage and dashboard-check evidence |

**Handoff rule:** the producer publishes an immutable run and gives the next owner its exact manifest path, run ID and validation evidence. The consumer verifies the handoff before starting. “The job finished” without a manifest and run ID is not a valid handoff. Do not use a mutable latest pointer as the only record of a demo; capture its contents and referenced run ID.

An older graph-storage note describes a MapReduce ownership plan for Tuân. For this shared-EC2 workflow, use the role mapping above: Tuân owns graph metrics/PageRank, while Phong owns evolution/dashboard. This operational assignment does not change any approved data or graph semantics.

## 4. One-time developer onboarding

Complete [Shared EC2 Development Environment](shared-ec2-development-environment.md) first.

1. Each developer enrolls their own MFA device. The PR #48 audit found 0/5 enrolled; this remains a human action.
2. Each developer authenticates the AWS CLI with MFA on their workstation and verifies the caller identity.
3. Start an interactive Run As SSM session from the developer workstation:

~~~bash
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8
~~~

4. In the EC2 shell, verify the account and shared platform:

~~~bash
whoami
id
umask
/opt/cna/scripts/cna-healthcheck
~~~

5. Clone the private repository into the developer's own workspace using personal GitHub credentials. Do not place SSH keys, PATs or passwords under /opt/cna/shared.

For a reproducible team run, all five members must use the same reviewed Git commit. From the selected checkout, record:

~~~bash
git rev-parse HEAD
git status --short
~~~

The worktree must be clean. Do not run different stages from different unreviewed revisions. The login profile supplies the shared Python 3.11 environment, Java, Hadoop and Spark settings. Do not create another virtual environment, install another Spark distribution or manually start Hadoop/Airflow services.

## 5. Run the application pipeline sequentially

Run these stages from the repository root in a developer workspace on the agreed reviewed revision. Before every Spark stage, inspect active YARN applications. The EC2 instance has 2 vCPU and is deliberately configured for at most one active Spark application. Do not run graph, analytics and evolution jobs concurrently.

### Stage A — Bảo: prepare canonical data

The current processor reads local input files and publishes a local output directory; it does not write directly to HDFS. Copy the complete handoff directory to HDFS after reviewing it.

This PR does not provision a dedicated S3 bucket or a separate bulk-upload service. Confirm that the agreed sample files have already been staged under the shared raw-data path before running the processor.

**Kafka note:** Kafka is not part of the current EC2 platform baseline. The direct file/micro-batch-to-HDFS replay remains the P0 path. Bảo's optional Kafka-backed producer/consumer and HDFS sink are tracked separately in [ING-02 #49](https://github.com/Dyu20705/citation-network-analytics/issues/49). Do not install or run a broker on the shared host until the resource budget and Duy's approval gate in #49 are satisfied. Kafka is not a prerequisite for the pipeline runbook below.

~~~bash
RAW_DIR="/opt/cna/shared/data/raw/aminer-v10-sample"
HANDOFF_ID="aminer-v10-sample-20261203-01"
LOCAL_HANDOFF="/opt/cna/shared/data/processed/$HANDOFF_ID"

test -d "$RAW_DIR"
test ! -e "$LOCAL_HANDOFF"
mkdir -p /opt/cna/shared/data/processed

python scripts/prepare_graph_data.py \
  --input-dir "$RAW_DIR" \
  --output-dir "$LOCAL_HANDOFF" \
  --contract-direction paper_to_ref \
  --data-contract-version 1.0.0 \
  --progress-interval 10000
~~~

Use a new HANDOFF_ID and output directory for every attempt. Do not use --overwrite for a canonical handoff.

Inspect the manifest and quality report:

~~~bash
python -m json.tool "$LOCAL_HANDOFF/manifest.json" | less
python -m json.tool \
  "$LOCAL_HANDOFF/reports/data_quality/quality_summary.json" | less
ls -lh "$LOCAL_HANDOFF"
~~~

Bảo must confirm:

- processing_status is SUCCESS.
- data_contract_version is 1.0.0.
- reference_direction_status is RESOLVED.
- reference_direction_convention is citing_paper_id -> cited_paper_id.
- The manifest declares papers_clean.jsonl, citation_edges_internal.jsonl and reference_targets_unresolved.jsonl, with record counts, byte sizes and SHA-256 values.
- The quality summary and quarantine counts have been reviewed. Do not silently discard malformed records or convert unresolved references into internal graph edges.

Publish the complete output directory without renaming files or editing its manifest:

~~~bash
HANDOFF_PARENT="/cna/processed"

hdfs dfs -mkdir -p "$HANDOFF_PARENT"
if hdfs dfs -test -e "$HANDOFF_PARENT/$HANDOFF_ID"; then
  echo "HDFS handoff already exists; choose a new HANDOFF_ID." >&2
  exit 1
fi

hdfs dfs -put -p "$LOCAL_HANDOFF" "$HANDOFF_PARENT/"
hdfs dfs -ls "$HANDOFF_PARENT/$HANDOFF_ID"
hdfs dfs -cat "$HANDOFF_PARENT/$HANDOFF_ID/manifest.json"
~~~

The graph validator resolves canonical filenames relative to the HDFS manifest directory and verifies content checksums, byte sizes and record counts. Preserve the whole directory structure so those relative paths remain valid.

**Bảo → Hiếu handoff:** provide this exact manifest path:

~~~text
hdfs://localhost:9000/cna/processed/<handoff-id>/manifest.json
~~~

Also provide HANDOFF_ID, Data Contract version, paper/edge counts, quality summary and known warnings.

### Stage B — Hiếu: validate and publish the citation graph

Resolve the source manifest from Bảo's HDFS handoff. The output root below matches the namespace provisioned on EC2.

~~~bash
HDFS_URI="$(hdfs getconf -confKey fs.defaultFS)"
HANDOFF_ID="aminer-v10-sample-20261203-01"
HANDOFF_MANIFEST="$HDFS_URI/cna/processed/$HANDOFF_ID/manifest.json"
GRAPH_ROOT="$HDFS_URI/cna/graph/v1"
GRAPH_RUN_ID="$(python -c 'from scripts.graph.run_manager import new_run_id; print(new_run_id())')"

mkdir -p /opt/cna/shared/reports/graph
set -o pipefail

python -m scripts.graph.pipeline \
  --source-manifest "$HANDOFF_MANIFEST" \
  --output-root "$GRAPH_ROOT" \
  --run-id "$GRAPH_RUN_ID" \
  --data-contract-version 1.0.0 \
  --target-part-mib 128 \
  2>&1 | tee "/opt/cna/shared/reports/graph/$GRAPH_RUN_ID.log"
~~~

After exit code 0, inspect the published graph run:

~~~bash
GRAPH_MANIFEST="$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/manifest/graph_manifest.json"

hdfs dfs -test -e "$GRAPH_MANIFEST"
hdfs dfs -cat "$GRAPH_MANIFEST"
hdfs dfs -cat "$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/reports/graph_validation.json"
hdfs dfs -cat "$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/reports/graph_stats.json"
~~~

Hiếu must confirm:

- Graph validation is SUCCESS or PASS_WITH_WARNINGS.
- Data Contract 1.0.0 and citation direction citing_paper_id -> cited_paper_id are preserved.
- Graph node/edge counts reconcile with the source handoff and validation report.
- The published graph manifest path and GRAPH_RUN_ID are recorded and handed to Tuân.

A graph process exit code of 1 indicates an execution error, 2 indicates failed validation, and 3 indicates a blocker or run-ID conflict. Inspect the corresponding failed/run_id=.../failure.json and reports. Do not reuse a failed run ID or overwrite a successful run.

### Stage C — Tuân: compute graph metrics and PageRank

Run P0 first: degree metrics, isolated-node detection, PageRank and comparison of source citation count, in-degree and PageRank. Label Propagation is optional P1 and must not block P0.

~~~bash
HDFS_URI="$(hdfs getconf -confKey fs.defaultFS)"
GRAPH_ROOT="$HDFS_URI/cna/graph/v1"
GRAPH_RUN_ID="<graph-run-id-from-stage-B>"
GRAPH_MANIFEST="$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/manifest/graph_manifest.json"
ANALYTICS_ROOT="$HDFS_URI/cna/analytics"
ANALYTICS_REPORTS="/opt/cna/shared/reports/analytics/$GRAPH_RUN_ID"

mkdir -p "$ANALYTICS_REPORTS"

python -m scripts.analytics.pipeline \
  --master yarn \
  --manifest "$GRAPH_MANIFEST" \
  --output-root "$ANALYTICS_ROOT" \
  --reports-dir "$ANALYTICS_REPORTS" \
  --output-format parquet \
  --driver-memory 1g \
  --shuffle-partitions 4
~~~

The 1 GiB driver and four shuffle partitions are conservative **pilot settings**, not a benchmarked full-dataset configuration. Validate them on the agreed sample before considering a larger workload. Do not add --run-p1-lpa until P0 completes and resource headroom is confirmed.

Inspect the analytics pointer and reports:

~~~bash
ANALYTICS_LATEST="$ANALYTICS_ROOT/latest.json"

hdfs dfs -cat "$ANALYTICS_LATEST"
cat "$ANALYTICS_REPORTS/degree_distribution.json"
less "$ANALYTICS_REPORTS/ranking_comparison.md"
less "$ANALYTICS_REPORTS/analytics_execution_report.md"
~~~

Tuân must confirm:

- paper_metrics has one row per graph node; its row count equals the graph manifest node count.
- Degree invariants pass: sum(in_degree) and sum(out_degree) each reconcile to the valid directed edge count.
- n_citation_source is kept distinct from computed in-degree.
- PageRank convergence status is explicitly recorded. NOT_CONVERGED is a warning, not convergence-confirmed evidence; do not describe those scores as fully converged.
- The analytics pointer's source_run_id equals GRAPH_RUN_ID.

**Tuân → Phong handoff:** provide the exact graph manifest path, analytics latest pointer path, analytics run ID, paper_metrics path/format, convergence status and reports. The latest pointer is mutable; capture its current JSON contents and run ID for the demo.

### Stage D — Phong: produce evolution outputs and dashboard

Evolution requires both the pinned graph manifest and Tuân's analytics pointer. The implementation checks that the analytics pointer references the same graph run.

~~~bash
HDFS_URI="$(hdfs getconf -confKey fs.defaultFS)"
GRAPH_ROOT="$HDFS_URI/cna/graph/v1"
GRAPH_RUN_ID="<graph-run-id-from-stage-B>"
GRAPH_MANIFEST="$GRAPH_ROOT/runs/run_id=$GRAPH_RUN_ID/manifest/graph_manifest.json"
ANALYTICS_ROOT="$HDFS_URI/cna/analytics"
ANALYTICS_LATEST="$ANALYTICS_ROOT/latest.json"
EVOLUTION_ROOT="$HDFS_URI/cna/evolution"
EVOLUTION_REPORTS="/opt/cna/shared/reports/evolution/$GRAPH_RUN_ID"

mkdir -p "$EVOLUTION_REPORTS"

EVOLUTION_MANIFEST="$(
  python -m scripts.evolution.pipeline \
    --graph-manifest "$GRAPH_MANIFEST" \
    --analytics-latest "$ANALYTICS_LATEST" \
    --output-root "$EVOLUTION_ROOT" \
    --reports-dir "$EVOLUTION_REPORTS" \
    --output-format parquet \
    --master yarn \
    --driver-memory 1g \
    --shuffle-partitions 4 \
    2> "$EVOLUTION_REPORTS/evolution.log"
)"

printf 'Evolution manifest: %s\n' "$EVOLUTION_MANIFEST"
hdfs dfs -test -e "$EVOLUTION_MANIFEST"
hdfs dfs -cat "$EVOLUTION_ROOT/latest.json"
cat "$EVOLUTION_REPORTS/data_coverage.md"
cat "$EVOLUTION_REPORTS/execution_report.md"
~~~

Expected outputs include yearly metrics, term/topic yearly trends, term summaries, top papers and a bounded dashboard bundle. Phong must record the evolution manifest path, graph/analytics run IDs, selected thresholds and data coverage. Interpret yearly-normalized ranking fields using the [Evolution schema](../evolution/evolution_schema.md); do not claim predictive accuracy from descriptive trend groups.

Check the exact evolution run:

~~~bash
python -m scripts.evolution.dashboard \
  --check \
  --manifest "$EVOLUTION_MANIFEST"
~~~

Run the dashboard on port **8090**. Airflow already uses port 8080 on this host.

~~~bash
python -m scripts.evolution.dashboard \
  --manifest "$EVOLUTION_MANIFEST" \
  --port 8090
~~~

From the developer workstation, open a second terminal and forward the private EC2 port through SSM:

~~~bash
aws ssm start-session \
  --region ap-southeast-1 \
  --target i-0af4810ea7adb57f8 \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8090"],"localPortNumber":["8090"]}'
~~~

Open http://127.0.0.1:8090 on the workstation. Keep the dashboard process and SSM tunnel running during the demo. Use --manifest to pin the selected evolution run; do not rely only on a mutable latest.json pointer when presenting reproducible results.

The dashboard invoked without --manifest or --latest reads committed repository reports. That is a different data mode and does not demonstrate the live HDFS evolution run.

## 6. Airflow: current capability versus target orchestration

**Current capability:** PR #48 reports a successful cna_platform_smoke_test DAG that checks a platform path (Python → HDFS → Spark-on-YARN → HDFS verification). The repository README states that no project application DAG is committed. Therefore, Section 5 is the current application runbook. Do not claim that Airflow already orchestrates the complete scholarly pipeline.

**Target project DAG owned by Duy:** after the sequential sample run is reproducible, implement and review a project DAG with these dependencies:

~~~text
preflight
   |
   v
prepare_canonical_data (Bảo's tested CLI/wrapper)
   |
   v
verify_and_publish_data_handoff
   |
   v
build_and_validate_graph (Hiếu's tested CLI)
   |
   v
compute_graph_metrics (Tuân's tested CLI)
   |
   v
build_evolution_outputs (Phong's tested CLI)
   |
   v
dashboard_readiness_check
~~~

DAG design constraints:

- Orchestration passes paths, run IDs and small status metadata; it must not duplicate transformation logic inside DAG Python.
- Pass the exact upstream manifest path to each downstream stage. Use XCom for small handoff metadata only, never dataset contents.
- Use the existing one-slot spark_pool and keep DAG/run concurrency aligned with the single-node resource policy.
- A failed or blocked stage stops downstream tasks. Preserve failed-run diagnostics and never overwrite immutable published runs.
- Keep secrets out of DAG source, XCom, logs and Git. Use the existing service-managed credential configuration.
- Deploy DAG files only through a reviewed PR and the controlled release procedure in [EC2 operations](ec2-operations-runbook.md).

Do not deploy the full project DAG until the manual sample workflow passes end-to-end. This separates application defects from orchestration defects and gives each task a known CLI interface.

**Optional forecasting:** AI/ML forecasting of future concept signals is a separate P2 experiment in [AI-01 #50](https://github.com/Dyu20705/citation-network-analytics/issues/50). It starts only after Tuân's GA-01 and Phong's TE-01 detection/ranking/evaluation pass; it must not block the core dashboard or presentation.

## 7. End-to-end acceptance checklist

Accept a run only when every applicable row has evidence:

| Stage | Required evidence | Owner |
|---|---|---|
| Access | Each person can start an SSM Run As session; whoami maps to the intended Linux user | Each member / Duy |
| Platform | cna-healthcheck exits 0; root disk remains below the 80% warning threshold | Duy |
| Data | Processor manifest, quality summary, checksums, record counts and resolved citation direction reviewed | Bảo |
| HDFS data handoff | Complete canonical output folder exists under /cna/processed/<handoff-id> without filename changes | Bảo |
| Graph | Published graph manifest is SUCCESS or PASS_WITH_WARNINGS; node/edge counts and validation reports reconcile | Hiếu |
| Analytics | One metrics row per graph node; degree invariants pass; convergence state and source graph run are recorded | Tuân |
| Evolution | Evolution manifest is publishable and pins the same graph/analytics run IDs; coverage and thresholds are recorded | Phong |
| Dashboard | dashboard --check exits 0 against the exact evolution manifest; the dashboard is serving the selected live HDFS run on port 8090 | Phong |
| Orchestration | A reviewed DAG runs the same stages and preserves handoff lineage; otherwise record the execution as manual | Duy |

For every demo run, record the reviewed Git SHA, HANDOFF_ID, GRAPH_RUN_ID, analytics run ID, evolution run ID, manifest paths, counts, warnings, execution reports and healthcheck evidence. Final report, slides, demo script, annotated Git tag and the BigData_NhomXX submission folder are tracked in [REL-01 #51](https://github.com/Dyu20705/citation-network-analytics/issues/51).

## 8. Failure handling and operating rules

| Symptom | First check | Response |
|---|---|---|
| SSM access denied | IAM MFA enrollment and authenticated AWS CLI identity | Complete the developer's own MFA enrollment; do not share IAM credentials |
| Root disk approaches 80% | df -h /, du -sh /opt/cna/shared/*, HDFS report | Stop new data jobs; clean only disposable staging/logs under the retention policy; never delete a published run without owner approval |
| HDFS permission denied | Current Linux identity and target path | Write under /cna/... or /user/<username>; do not attempt to write to HDFS root |
| Graph run is BLOCKED/FAILED | failed/run_id=.../failure.json and input-validation report | Fix the source handoff or runtime issue; allocate a new run ID |
| Spark remains ACCEPTED | yarn application -list -appStates ACCEPTED,RUNNING | Another Spark application owns the single active slot; wait for it to finish |
| PageRank is NOT_CONVERGED | Analytics execution report and recorded iteration/tolerance values | Treat scores as unconfirmed; evaluate more iterations/tolerance on a controlled sample before final reporting |
| Evolution rejects inputs | Graph manifest, analytics latest pointer and source_run_id | Confirm that the pointer references the same graph run; do not substitute historical reports or the archive manifest |
| Dashboard shows committed reports rather than live data | Dashboard invocation arguments | Start it with the exact evolution --manifest or --latest path |

Operational invariants:

- Never run hdfs namenode -format on the initialized HDFS namespace.
- Never use --overwrite against canonical data or reuse a published run ID.
- Do not delete _staging, failed or published data indiscriminately; inspect the owning run first.
- Do not run multiple Spark workloads in parallel. Stop EC2 only after confirming there are no active YARN applications or Airflow DAG runs.
- Do not commit raw data, processed data, credentials, local logs or generated runtime artifacts to Git.

## 9. Full-dataset readiness gate

The current 30 GiB root EBS volume is not approved for a full AMiner V10 workload. The capacity report records approximately 21 GiB free after platform installation and estimates that raw extraction, canonical processing, HDFS materialization and Spark spill exceed the available budget.

Before a full-data run, Duy must obtain explicit approval for a storage plan (for example, a dedicated attached EBS data volume or a designed S3 staging path), then update the capacity report and verify the mount, permissions, HDFS storage placement, free-space reserve, backup/recovery and cleanup policy. Do not assume that S3, a separate data volume or the matching IAM role already exists.

Until this gate is approved, use controlled sample data and describe results as sample-scale cloud validation, not a full AMiner V10 cloud execution.
