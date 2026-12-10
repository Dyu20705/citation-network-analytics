# ADR-0001: Standardize on HDFS + YARN + Apache Spark and Retire Java MapReduce (`pom.xml`, `src/`)

- **Status:** `ACCEPTED`
- **Date:** `2026-12-10`
- **Decision Maker:** Project Lead (`Dyu20705`)
- **Affected Paths:** `pom.xml` (removed), `src/` (removed), `README.md`, `docs/README.md`, `AGENTS.md`, `results/`

## Context

The final objective of **Citation Network Analytics** is an end-to-end, reproducible pipeline over **AMiner DBLP-Citation-network V10** (`3,079,007` papers, `25,166,994` internal directed citation edges) that produces canonical citation data, constructs and validates the directed citation graph, ranks paper influence, and surfaces emerging technology trends over publication years in an interactive dashboard.

Early planning artifacts—notably Issue #7's proposed **Java + Jackson parser for a Hadoop MapReduce mapper** and `docs/graph/graph_handoff_to_mapreduce.md`'s downstream-consumer instructions—assumed MapReduce as a future consumer. At the time of this decision, `pom.xml` and `src/` were placeholders; the repository did not contain a production Java MapReduce implementation.

During implementation and live deployment on the shared AWS EC2 development host (`Ubuntu 24.04.5 LTS`, `7.6 GiB` RAM, host-level `Apache Hadoop 3.5.0`, `Apache Spark 3.5.10`, `Python 3.11.18`, and `Airflow 3.4.0`):

1. **Stage A (Data Engineering)** was implemented as a zero-dependency Python 3.11 streaming pipeline with SQLite disk-backed indexing (`scripts/aminer_v10/`), completing full V10 canonicalization in ~9m 30s (`aminer-dblp-v10-v1.0.0-20261207`).
2. **Stage B (Graph Construction)** was implemented in PySpark over HDFS/YARN (`scripts/graph/`), materializing `3,079,007` nodes (`27` parts) and `25,166,994` edges (`23` parts) (`application_1796603992104_0007`).
3. **Stage C (Graph Analytics — Issue #31 / PR #39)** was implemented end-to-end in PySpark over HDFS/YARN (`scripts/analytics/`), covering exact degree metrics, iterative directed PageRank (`20` iterations), ranking comparisons, and optional label propagation (`application_1796733313458_0002`).
4. **Stage D (Evolution & Dashboard — Issue #32 / PR #42)** has an implementation in `scripts/evolution/` that consumes the graph manifest and analytics output. However, the cloud snapshot records Stage D as `NOT_YET_RUN`; this ADR does not claim full-data EC2 verification of that stage.

The Stage C cloud run completed with `SUCCESS_WITH_WARNINGS`: degree invariants passed, but PageRank did **not** converge within 20 iterations (`final_l1_diff=1.291350e-04`, `tol=1e-06`). Its PageRank values must not be described as convergence-confirmed. Airflow `3.4.0` was installed on the host, but no Airflow DAG is committed in this repository; orchestration is therefore not a verified end-to-end stage.

The implemented graph and analytics stages already cover the currently assigned distributed-compute responsibilities. Java MapReduce has no remaining unique responsibility in the approved implementation scope.

### Empirical Benchmark Evidence on Live EC2 (`2026-12-10`)

Before retiring Java MapReduce, one recorded benchmark run (`job_1796733313458_0003`, Java 17 + Jackson 2.18.6 + Hadoop 3.5.0 MapReduce with combiner and 4 reducers) was executed on the live EC2 YARN cluster against the same published graph (`3,079,007` nodes, `25,166,994` internal edges). This is a single-run observation, not a repeated or statistically controlled performance study:

| Metric | PySpark Analytics (`application_1796733313458_0002`) | Java Hadoop MapReduce Spike (`job_1796733313458_0003`) |
|---|---:|---:|
| Nodes / Papers | `3,079,007` | `3,079,007` (exact match) |
| Edges (`sum(in) == sum(out)`) | `25,166,994` | `25,166,994` (exact match) |
| Isolated papers (`in=0, out=0`) | `353,474` | `353,474` (exact match) |
| Dangling-out papers (`out=0`) | `574,884` | `574,884` (exact match) |
| Top-20 `in_degree` ranking | 20 reference papers | **20/20 identical** `paper_id` & `in_degree` |
| Degree wall-clock runtime | **`123.0s`** | **`430.7s`** (~3.5× slower) |

On this recorded run, the two implementations agreed on the listed graph counts, isolated/dangling-node counts, and all 20 top-ranked `paper_id`/`in_degree` pairs. The observed degree-stage times were 123.0s for PySpark and 430.7s for the MapReduce spike (about 3.5× in this run only). These figures are not a general performance claim: the repository does not include the benchmark harness or raw YARN logs, and the spike did not compare PageRank or end-to-end pipeline runtime. The MapReduce iteration model would also require a separate design and benchmark for iterative PageRank; no empirical comparison for that workload is claimed here.

## Decision

1. **Standardize the Hadoop ecosystem layer on `HDFS + YARN + Apache Spark`.**
   - **HDFS** provides immutable distributed storage across `/cna/{raw,processed,graph,analytics,evolution,staging}`.
   - **YARN** manages cluster resources on the shared EC2 node.
   - **Apache Spark (PySpark)** is the single distributed compute engine for graph construction, graph analytics (degree, PageRank, community detection), and temporal evolution aggregation.
2. **Retire pure Java Hadoop MapReduce** and **permanently remove** the empty `pom.xml` file and `src/` placeholder directory from the repository.
3. **Preserve `results/`** as the curated home for provenance-tracked cloud execution snapshots and runtime evidence (`results/generated/` remains gitignored for transient local outputs).
4. **Retain `docs/graph/graph_handoff_to_mapreduce.md`** as historical documentation of the JSONL graph interchange contract without implying active Java MapReduce source code.

## Consequences

- **Positive:**
  - The implemented stages have distinct responsibilities (`Python/SQLite` → `HDFS/YARN` → `PySpark` → evolution outputs/dashboard). Airflow is installed in the shared host environment, but repository-level DAG orchestration remains unimplemented.
  - Eliminates unused Maven/Java placeholders (`pom.xml`, `src/`), avoiding confusion for contributors and CI/EC2 maintenance.
  - Reduces operational surface on the constrained 7.6 GiB EC2 host (no Maven toolchain or duplicate MapReduce HDFS outputs required; temporary `/cna/mapreduce` test data removed).
- **Trade-offs & Reversibility:**
  - If a future requirement explicitly demands a JVM-only Hadoop MapReduce job that cannot be served by Spark, a new ADR must be approved before re-introducing `pom.xml` and `src/`.
