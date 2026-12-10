# Citation Graph Explorer — Architecture & Design Specification

**Module:** `scripts/graph/explorer_index.py` (offline builder + read-only query engine), `scripts/evolution/dashboard.py` (HTTP API routes), `scripts/evolution/static/graph-explorer.js` (interactive client renderer).  
**Upstream Contract:** Graph Contract `v1.0.0`, Data Contract `v1.0.0` (`paper_id` string key, directed edges `citing_paper_id -> cited_paper_id`).

---

## 1. Objectives & Constraints

The Citation Graph Explorer exposes the real directed citation graph constructed by the Spark Graph Construction pipeline (`scripts/graph/pipeline.py`) without ever transmitting the full ~3.08M-node / ~25.17M-edge graph to the browser or running Spark jobs inside HTTP request handlers.

Two complementary levels are supported:

1. **Global Graph Overview (`Citation Flow Across Publication Periods`):** Aggregates 100% of published nodes and internal directed edges across the 11 canonical publication periods (`<=1969`, `1970–79`, ..., `>=2020`, `Unknown year`) defined in `scripts/graph/overview.py`, reconciled against `graph_manifest.json`.
2. **Interactive Paper Neighborhood Explorer:** Lets researchers search papers, inspect complete canonical metadata and joined analytics metrics, and interactively explore bounded 1-hop and 2-hop directed ego-networks (`citing_paper_id -> cited_paper_id`) with pan/zoom, role highlighting, truncation accounting, and navigation history.

---

## 2. Provenance & Validation Gate (Fail-Closed)

Both the offline index builder and the runtime read-only query store enforce strict publishability rules:

- Only published graph runs with `validation_status` in `{"SUCCESS", "PASS_WITH_WARNINGS"}` are accepted.
- Runs inside `_staging/` or `failed/`, or manifests with `FAILED` / `BLOCKED` / missing status, are rejected immediately.
- Required manifest checks:
  - `graph_contract_version == "1.0.0"` and `data_contract_version == "1.0.0"`
  - `reference_direction_status == "RESOLVED"` and `reference_direction_convention == "citing_paper_id -> cited_paper_id"`
  - Non-empty `run_id`, `counts.node_count`, `counts.published_edge_count`, `outputs.nodes_path`, `outputs.edges_path`
- **Reconciliation during index build:**
  - Actual ingested node count must equal `manifest["counts"]["node_count"]`.
  - Actual ingested directed edge count must equal `manifest["counts"]["published_edge_count"]`.
  - `sum(in_degree) == sum(out_degree) == published_edge_count`.
  - `sum(period_counts) == node_count` and `sum(period_flows) == published_edge_count`.
  - Duplicate edges, self-loops, or dangling edge endpoints fail the build rather than being silently dropped.
- **Optional Analytics Join (`--analytics-latest` / `--paper-metrics`):**
  - When linked, verifies `source_run_id == graph_run_id` and records `analytics_run_id`, `pagerank_convergence_status`, and optional `communities_included`.
  - Missing `pagerank`, `community_id`, or `n_citation_source` remain `null` and are never replaced with `0`.
  - `n_citation_source` (AMiner source snapshot) is always stored and displayed separately from internal `in_degree`.

---

## 3. Query Strategy & Scalability Evaluation

### 3.1 Architecture Choice: Offline SQLite Adjacency + Period-Flow Index

Because `scripts/aminer_v10/sqlite_index.py` already establishes Python standard-library `sqlite3` as an approved, zero-dependency, disk-backed indexing pattern in this repository, we build an immutable, run-pinned SQLite database (`explorer_index.sqlite`) offline from a published graph run and serve it read-only (`mode=ro`) in `scripts/evolution/dashboard.py`.

| Criterion | Offline SQLite Index (Selected) | Per-Request JSONL / HDFS Scan | External Graph DB (Neo4j / Memgraph) | Precomputed Top-K JSON Only |
|---|---|---|---|---|
| Build time (3.08M nodes, 25.17M edges) | Single streaming pass (~2–5 min local SSD) | N/A | Minutes + cluster setup | Fast (~1–2 min) |
| Storage overhead | ~2.5–3.5 GB local file (excluded from Git) | 0 | Multi-GB JVM heap + store | ~5–20 MB |
| Lookup latency (1-hop / 2-hop) | `< 10 ms` indexed B-tree | Tens of seconds (unacceptable) | `< 10 ms` | `< 5 ms` (seed only) |
| Server RAM usage | `< 64 MB` (SQLite page cache) | Unbounded if loaded | `>= 4 GB` JVM | `< 32 MB` |
| HDFS compatibility | Reads `hdfs://` or local `part-*.json` via streaming `part_records` during offline build | Slow per request | Requires ETL connector | Requires ETL |
| Operational complexity | Single file, Python stdlib only | None, unusable latency | Separate daemon + credentials | Minimal, severely limited |
| Arbitrary paper exploration | Full 3.08M paper search & expansion | Impractical | Full | No (dead-ends after seed) |

### 3.2 SQLite Schema

```sql
CREATE TABLE meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE papers (
    paper_id TEXT PRIMARY KEY,
    title TEXT,
    title_lower TEXT,
    year INTEGER,
    venue TEXT,
    authors_json TEXT,
    n_citation_source INTEGER,
    in_degree INTEGER NOT NULL DEFAULT 0,
    out_degree INTEGER NOT NULL DEFAULT 0,
    pagerank REAL,
    community_id TEXT
);

CREATE TABLE edges (
    citing_paper_id TEXT NOT NULL,
    cited_paper_id TEXT NOT NULL,
    PRIMARY KEY (citing_paper_id, cited_paper_id)
) WITHOUT ROWID;

CREATE INDEX idx_edges_cited ON edges (cited_paper_id, citing_paper_id);
CREATE INDEX idx_papers_in_degree ON papers (in_degree DESC, paper_id ASC);
CREATE INDEX idx_papers_title_lower ON papers (title_lower);

CREATE VIRTUAL TABLE papers_fts USING fts5(
    paper_id UNINDEXED,
    title,
    content='papers',
    content_rowid='rowid'
);

CREATE TABLE period_counts (
    period_idx INTEGER PRIMARY KEY,
    label TEXT NOT NULL,
    paper_count INTEGER NOT NULL
);

CREATE TABLE period_flows (
    source_idx INTEGER NOT NULL,
    target_idx INTEGER NOT NULL,
    edge_count INTEGER NOT NULL,
    PRIMARY KEY (source_idx, target_idx)
);
```

- **Outgoing citations (`selected → cited`):** Uses the clustered `PRIMARY KEY (citing_paper_id, cited_paper_id)` index directly.
- **Incoming citations (`citing → selected`):** Uses `idx_edges_cited (cited_paper_id, citing_paper_id)` directly.
- **Deterministic neighbor prioritization:** Neighbors are ordered by `(in_degree DESC, paper_id ASC)` so that when a high-degree hub (e.g., `in_degree = 16,229`) is truncated to `max_nodes`, the most cited neighbors appear predictably and reproducibly, with explicit truncation counters reported to the user.

---

## 4. Resource Limits & Truncation Contract

All limits are enforced server-side and echoed in every response:

| Parameter | Default | Minimum | Maximum | Notes |
|---|---:|---:|---:|---|
| `depth` | `1` | `1` | `2` | Hops from `selected_paper_id` |
| `max_nodes` | `50` | `1` | `100` | Includes `selected_paper_id` |
| `max_edges` | `100` | `1` | `200` | Directed edges between returned nodes |
| `search.limit` | `20` | `1` | `50` | Search results per query |
| Response payload ceiling | — | — | `512 KiB` | Fail-closed safety cap |

When a paper has more incoming or outgoing neighbors than allowed by `max_nodes` / `max_edges`, the response sets:
- `truncated: true`
- `total_incoming_neighbors` / `total_outgoing_neighbors` (exact full-graph degrees of the selected paper)
- `loaded_incoming_neighbors` / `loaded_outgoing_neighbors` (actually included in the current subgraph)

---

## 5. HTTP API Contract

All endpoints are additive to the existing `/api/meta`, `/api/overview`, and `/api/papers` routes:

| Endpoint | Query Parameters | Purpose |
|---|---|---|
| `GET /api/graph/meta` | — | Returns `available` (`true`/`false`), pinned `graph_run_id`, `validation_status`, dataset identity, `node_count`, `edge_count`, `isolated_count`, optional `analytics_run_id`, `pagerank_convergence_status`, `communities_included`, `search_scope`, `limits`, and `warnings`. |
| `GET /api/graph/overview` | `period` (optional int `0..10`) | Returns pinned global publication-period paper counts and directed citation flows (`source` → `target`, `edge_count`), plus outgoing/incoming breakdowns. |
| `GET /api/graph/search` | `query` (optional), `limit` (`1..50`, default `20`) | Searches by exact/prefix `paper_id` or title (FTS5 with substring fallback). When `query` is blank, returns top representative papers by `in_degree` as exploration seeds. |
| `GET /api/graph/paper` | `paper_id` (required) | Returns complete canonical metadata and joined analytics metrics for one paper, plus provenance (`graph_run_id`, `analytics_run_id`). Returns `404` when not found. |
| `GET /api/graph/neighborhood` | `paper_id` (required), `depth` (`1..2`), `direction` (`both\|incoming\|outgoing`), `max_nodes` (`1..100`), `max_edges` (`1..200`) | Returns bounded directed ego-network (`nodes` with role + metadata, `edges` as `{citing_paper_id, cited_paper_id}`, truncation metadata, and provenance). |

When the dashboard runs without `--graph-index`:
- `GET /api/graph/meta` returns `200` with `available: false`, committed `graph_run_id` and counts (when in `repository_reports` mode), and actionable setup instructions.
- Data query routes (`/api/graph/overview`, `/api/graph/search`, `/api/graph/paper`, `/api/graph/neighborhood`) return `503` with a structured JSON error explaining that no Graph Explorer index is attached.

---

## 6. Frontend Visualization Technology Decision

| Option | License / Size | Pros | Cons | Decision |
|---|---|---|---|---|
| **Native Modular SVG + Vanilla JS** (served from `scripts/evolution/static/`) | Project license / `~18 KB` | Zero external dependencies; 100% offline/local; crisp vector arrowheads & typography at every DPI; native ARIA accessibility; effortless pan/zoom (`viewBox`), hover cross-highlighting, and node dragging for `<= 100` nodes / `<= 200` edges; matches stdlib-only architecture. | Custom layout logic required (deterministic layered/radial ego layout + gentle collision separation). | **Selected** |
| Cytoscape.js (vendored) | MIT / `~320 KB` | Built-in layout suite and canvas renderer. | Large third-party bundle committed to Git; unnecessary overhead for bounded `<= 100`-node subgraphs. | Not selected |
| D3.js (CDN or vendored) | ISC / `~280 KB` | Rich force/Sankey primitives. | External CDN breaks offline deployment; vendoring adds maintenance overhead for 2 focused charts. | Not selected |

### Visual Encoding Rules
- **Edge Direction:** Curved directed SVG paths with crisp arrowheads strictly pointing from `citing_paper_id → cited_paper_id`.
- **Color Encoding (Single-Purpose Selector):**
  - Default mode: **Citation Role** relative to selected paper (`Selected` `#0E5A6D`, `Citing →` `#C26D1F`, `→ Cited` `#2B5C8F`, `Mutual` `#6B4C9A`, `2nd Hop` `#7A8699`, `Isolated` `#94A3B8`).
  - Optional toggle: **Publication Period** (sequential muted blue-teal scale) or **Community** (only enabled when `communities_included === true`).
- **Node Size Encoding:** Square-root scaled by `in_degree` (or `pagerank` when joined, or `uniform`), bounded to `[8px, 24px]` radius so hubs never obscure neighboring nodes.
- **No gratuitous animation:** Deterministic radial/layered positioning (citing papers arranged to the left arc, cited papers to the right arc, mutual papers at the top/bottom bridge, 2nd-hop nodes on the outer ring) so citation flow reads naturally left-to-right (`Citing → Selected → Cited`).
