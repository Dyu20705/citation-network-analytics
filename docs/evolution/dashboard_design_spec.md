# Citation Network Analytics — Dashboard Research & Design Specification

**Product Direction:** Hybrid Research Analytics Workbench  
**Scope:** Redesign and unify the repository-report dashboard (`reports.html`) and the technology-evolution dashboard (`index.html`), and integrate the real data-backed **Graph Explorer** under one coherent design system.  
**Data & Contract Guardrails:** Preserves Data Contract `v1.0.0`, Graph Contract `v1.0.0`, `citing_paper_id -> cited_paper_id` edge direction, Evolution Schema `v1.0.0`, and backward compatibility of `/api/meta`, `/api/overview`, and `/api/papers`.

---

## 1. Phase 1 — Existing Dashboard & Repository Audit

### 1.1 Active Runtime Modes

`scripts/evolution/dashboard.py` currently operates in two distinct, mutually exclusive modes:

| Mode | Trigger | Backing Store | HTML Shell | Data Scope |
|---|---|---|---|---|
| `repository_reports` (default) | `python -m scripts.evolution.dashboard [--repo-root <dir>]` | `RepositoryReportStore` (reads 4 committed Git blobs pinned at `HEAD`) | `reports.html` | Global degree counts & histograms (`3,079,007` papers, `25,166,994` edges), 3 Pearson correlations, 3 independent Top-20 ranking tables, historical execution metadata (`NOT_CONVERGED` after 10 iterations on `main`). |
| `evolution` (explicit) | `--manifest <path>` or `--latest <path>` | `EvolutionDataStore` (validates manifest + SHA-256 of `dashboard_bundle.json`) | `index.html` | Publication-year cohort metrics, term & topic yearly frequency series, term trend classifications (`rising`, `declining`, `emerging`, `stable_mixed`, `insufficient_data`), and Top-K representative papers per scope/year/metric. |

Optional **Graph Explorer Mode** (added in this redesign): `--graph-index <explorer_index.sqlite>` attaches a validated, run-pinned SQLite adjacency and period-flow index built from a published Spark graph run (`SUCCESS` or `PASS_WITH_WARNINGS`) to **either** dashboard mode without altering existing report or evolution API contracts.

### 1.2 Audit Findings

- **Information Architecture:** Previously fragmented across two visually similar but disconnected single-page views (`reports.html` and `index.html`) with no shared navigation between Overview, Influence, Network/Graph Exploration, and Evolution.
- **Visual & Layout Weaknesses:**
  - Relies on 4 equal-sized rounded KPI boxes (generic admin-template pattern) rather than editorial statistics integrated with the primary distribution visualization.
  - Inline monolithic CSS/JS inside each HTML file (`index.html` minified onto ~49 lines), making cross-view design consistency and maintenance fragile.
  - Influence comparison relies solely on 3 static correlation boxes and a single ranking table without interactive cross-metric comparison (scatter plot or Top-20 rank displacement / overlap matrix).
  - No interactive citation network exploration; `scripts/graph/preview.py` only generates a static 8-edge SVG and `scripts/graph/overview.py` only generates a static period-flow SVG offline via Spark.
- **Data & Verification Limitations Preserved Honestly:**
  - Committed `reports/analytics/analytics_execution_report.md` on `main` records PageRank `NOT_CONVERGED` after 10 iterations (`L1 = 5.252544e-03`), and `graph_link_verified: false` between `reports/graph/graph_manifest.json` and `reports/analytics/*`.
  - Committed Git reports do not include corpus-wide yearly series or term/topic trends; Evolution mode requires an explicitly generated `evolution_manifest.json`.
  - Searching in `repository_reports` mode searches only the selected Top-20 reported list (`search_scope: "selected_reported_top_k"`), never the full 3.08M corpus, unless a verified Graph Explorer index is attached.

---

## 2. Phase 2 — External Design Pattern Research

Operational scientific analytics platforms and bibliometric explorers were studied to extract transferable interaction and hierarchy principles (no proprietary code, branding, or visual assets copied):

| Product | Pattern | Strength | Limitation (Do Not Copy) | Applicability to Citation Atlas | Implementation Cost |
|---|---|---|---|---|---|
| **CitNetExplorer** (`https://citnetexplorer.nl/`) | Iterative drill-down/expand on bounded direct citation networks with a dedicated Publication Inspector sidebar and Back/Forward navigation history. | Handles millions of underlying papers by only rendering ~40–100 core/neighborhood papers at a time while preserving exact bibliographic context. | Dense Java desktop UI chrome; transitive reduction hides some direct edges if not labeled. | Core pattern for **Graph Explorer**: bounded 1–2 hop neighborhoods, paper inspector, and history breadcrumbs. | Medium |
| **VOSviewer** (`https://www.vosviewer.com/`) | Dual-zone canvas + control panel; smooth zoom/pan; color overlay encoding a single quantitative or categorical dimension (e.g., publication period or cluster). | Clear separation between single-purpose color encoding and size encoding; effortless spatial inspection of dense maps. | Multi-thousand-node hairball rendering in desktop Java; proprietary layout clustering not required for ego-networks. | Adopted in **Graph Explorer** canvas toolbar (zoom/pan/fit/reset) and single-meaning color/size selector. | Low–Medium |
| **AIDA Dashboard** (`https://aida.kmi.open.ac.uk/`) | Multi-tab research intelligence workbench (Overview, Citation Analysis, Topics, Entities) separating high-level trajectory from entity rankings. | Semantic task-oriented navigation; strong technical credibility for scholarly metrics and topic dynamics. | Heavy multi-entity ontology browser assumes corporate/patent graph dimensions not present in DBLP V10. | Directly informs our 4-task navigation: `Overview | Influence | Graph Explorer | Evolution`. | Low |
| **Our World in Data Grapher** (`https://ourworldindata.org/`) | Editorial analytical layout: insight-led titles, warm neutral paper background, serif display typography + tabular sans/mono numbers, 70/30 chart-to-annotation framing, explicit methodology/provenance footers. | Looks like a rigorous scientific publication instrument rather than a SaaS template; transparent about missing data and denominators. | Designed primarily for single-chart embeds rather than 3-pane interactive graph exploration. | Foundation of our **Design System**, **Overview** layout, and **Evolution** editorial framing. | Low |
| **Connected Papers / ResearchRabbit** (`https://www.connectedpapers.com/`) | Master–detail interactive graph canvas synchronized with a right-hand paper inspector, bi-directional hover highlighting, and "Focus / Expand around this paper" action. | Non-blocking node selection; immediate metadata inspection without losing graph context. | Similarity-based (co-citation) undirected layout rather than exact directed citation edges (`A → B`). | Adapted to **strict directed citation topology** (`citing_paper_id → cited_paper_id`) with arrowheads and incoming/outgoing neighbor tabs. | Medium |
| **Dimensions Analytics / Lens.org** (`https://www.lens.org/`) | Linked faceted filter sidebar, active filter awareness, and synchronized chart + analytical table views. | Clear EDA loop (`Filter → Chart → Table → Inspect`) with explicit scope counts. | Complex enterprise query builder and export menus exceed local dashboard scope. | Applied to **Influence** cross-filtering (scatter plot ↔ ranking table ↔ paper comparison) and **Evolution** cohort filtering. | Low |

### Patterns Explicitly Rejected
- **4-card SaaS KPI grid** with oversized rounded cards and decorative icons (reduces analytical density and obscures primary visualizations).
- **Full-graph browser rendering** (unusable and technically impossible for 3.08M nodes / 25.17M edges).
- **Glassmorphism, gradients, dark-neon themes, and gratuitous animation** (undermines scientific clarity and readability).
- **Undirected similarity edges** (violates our Data Contract `citing_paper_id -> cited_paper_id`).

---

## 3. Phase 3 — Target Design Specification

### 3.1 Information Architecture & Semantic Navigation

Unified top workbench bar shared across both `reports.html` and `index.html`:

`Overview  |  Influence  |  Graph Explorer  |  Evolution`

- **Backward Compatibility:** `/` remains the primary entry point for both `repository_reports` mode and `evolution` mode. Clean hash/path routes (`#overview`, `#influence`, `#explorer`, `#evolution`, plus `/overview`, `/influence`, `/explorer`, `/evolution`) switch views without reloading or breaking existing `/api/meta`, `/api/overview`, and `/api/papers` endpoints.
- **Cross-View State Preservation:** Selecting a paper in **Influence** or **Evolution** exposes `"Inspect in Graph Explorer →"`, navigating directly to `#explorer?paper_id=<id>` and centering the ego-network when a Graph Explorer index is attached.
- **Honest Availability Indicators:**
  - In `repository_reports` mode without `--manifest`/`--latest`, the **Evolution** tab remains navigable and explains why corpus-wide yearly/topic trends require an evolution bundle (with exact CLI instructions).
  - Without `--graph-index`, the **Graph Explorer** tab remains navigable and displays verified global graph metadata (`graph_run_id`, node/edge counts) alongside exact instructions to build/attach a local SQLite explorer index from a validated published Spark graph run—never fabricating edges.

### 3.2 Page-Level Layouts

1. **Overview — Understand the Citation Graph**
   - Compact **Editorial Metric Strip** (hairline-separated horizontal row, no oversized cards): Total Papers, Internal Directed Edges, Isolated Papers (count + %), Directed Density (`|E| / (|V|*(|V|-1))`), and Validation Status.
   - **70/30 Asymmetric Primary Composition:**
     - Left (70%): Interactive **Degree Distribution Histogram** (`in_degree` / `out_degree` / `total_degree`, `log(1+n)` vs linear scale, hover tooltips with bucket range, exact count, and corpus share).
     - Right (30%): **Quantile & Structural Summary Rail** (`Min`, `Mean`, `P50 Median`, `P90`, `P99`, `Max`, `Sum`) + invariant verification indicators (`sum(in_degree) == |E|`, `sum(out_degree) == |E|`).
   - **Compact Correlation Strip** showing Pearson `r` across the 3 metric pairs with explicit non-causation caveats and direct transitions to **Influence** and **Graph Explorer**.

2. **Influence — Understand Paper Influence**
   - Prominent **PageRank Convergence Warning Banner** whenever `pagerank_convergence_status !== "CONVERGED"`.
   - **Metric Definition Strip** explicitly distinguishing `n_citation_source` (AMiner external snapshot), `in_degree` (internal directed graph), and `pagerank` (iterative structural weight).
   - **2-Column Analytical Comparison Row** (strictly backed by `/api/influence/comparison` from the committed Top-20 tables):
     - Left: Interactive **Metric Comparison Scatter Plot** (`X` vs `Y` pair selector, linear/log axes, click-to-select paper, explicit scope caveat: *"Reported Top-20 union — not full-corpus distribution"*).
     - Right: **Top-20 Overlap Matrix** + **Selected Paper Cross-Ranking Comparison** (showing rank in all 3 lists + `"Open in Graph Explorer →"` button).
   - **Primary Analytical Ranking Table:** Ranking selector (`PageRank` / `In-Degree` / `Source Citations`), Year Min/Max & search within Top 20, tabular numerals, preserved `rank_in_report`, explicit `0` vs `Missing` rendering.

3. **Graph Explorer — Real Citation Graph Visualization**
   - Two complementary sub-views (detailed in `docs/graph/graph_explorer_design.md`):
     - **Paper Neighborhood Explorer (3-Pane Master–Detail):** Left search/filter/history rail (280px) + Center interactive SVG directed citation canvas (flex) + Right Selected-Paper Inspector (320px).
     - **Global Citation Flow Overview:** Interactive period-to-period Sankey flow diagram across all published papers and internal edges with period selection and outgoing/incoming breakdown table.

4. **Evolution — Understand Research Development**
   - Active in `--manifest` / `--latest` mode (and informative mode-boundary panel in `repository_reports` mode).
   - Shared top filter strip (`Year Min`, `Year Max`, `Topic`, `Term`, `Apply`), `SYNTHETIC` badge when applicable, and convergence status.
   - Editorial metric strip (`Papers in Scope`, `Usable Text Papers`, `Active Year Span`).
   - Main time-series visualizations: Publication Volume & Abstract Coverage (dual-axis SVG) + Metric Cohort Trajectory (`mean` / `approx median` with null gaps preserved).
   - Full-width Term & Topic Relative Frequency chart with explicit denominator note + clickable Secondary Trend Classification lists (`Rising`, `Declining`, `Newly Observed`).
   - Representative Papers table with sorting, search-within-representatives, and Graph Explorer link.

### 3.3 Design Tokens (Typography & Color)

- **Typography:**
  - Display / Headings: `'Iowan Old Style', 'Palatino Linotype', 'Book Antiqua', Georgia, serif`
  - Body / UI Controls / Tables: `system-ui, -apple-system, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif`
  - Identifiers / Tabular Numerals / Provenance: `'SFMono-Regular', Consolas, 'Liberation Mono', Menlo, monospace` + `font-variant-numeric: tabular-nums`
- **Palette (Light Scientific Editorial):**
  - Canvas: `#FAF9F6` | Surface: `#FFFFFF` | Subtle Band: `#F3F1EB` | Border: `#E2E0D8`
  - Text Primary: `#161B22` | Text Secondary: `#4A5568` | Text Muted: `#667085`
  - Primary Accent: `#0E5A6D` (hover `#0A4352`, tint `#EDF6F8`)
  - Semantic Graph Roles: Selected `#0E5A6D`, Citing (`citing → selected`) `#C26D1F`, Cited (`selected → cited`) `#2B5C8F`, Mutual `#6B4C9A`, 2nd-Hop `#7A8699`
  - Status: Converged/Verified `#115E59` on `#ECFDF5`; Warning/Not Converged `#9A3412` on `#FEF3C7`; Error `#B91C1C` on `#FEF2F2`

### 3.4 Responsive Breakpoints

- **Desktop (`>= 1280px`, tested at `1440px` & `1280px`):** Full asymmetric 70/30 splits, 3-pane Graph Explorer (`280px | 1fr | 320px`), single-row editorial metric strip, sticky top navigation bar.
- **Tablet (`768px–1279px`, tested at `768px`):** Overview & Influence secondary panels stack cleanly below primary visualizations; Graph Explorer stacks Search Rail above Canvas + Inspector (`1fr | 300px` or stacked).
- **Mobile (`<= 767px`, tested at `390px`):** Single-column layout, scrollable horizontal tab strip without clipping, compact 2-column metric grid, horizontally scrollable tables and wide charts with zero page-level horizontal overflow.

### 3.5 Component Data Sources

| Component | Endpoint | Source of Truth |
|---|---|---|
| Provenance Drawer & Header Badges | `GET /api/meta` | Git commit blobs (`RepositoryReportStore`) or pinned `evolution_manifest.json` (`EvolutionDataStore`) |
| Overview Metric Strip, Histogram, Quantiles, Correlations | `GET /api/overview` | `reports/analytics/degree_distribution.json`, `ranking_comparison.md`, `reports/graph/graph_manifest.json` |
| Influence Ranking Table | `GET /api/papers` | `reports/analytics/ranking_comparison.md` (Top-20 per metric) or `dashboard_bundle.json` (`top_papers`) |
| Influence Scatter & Overlap Matrix | `GET /api/influence/comparison` | Union of the 3 committed Top-20 tables + Pearson correlations from `ranking_comparison.md` |
| Graph Explorer Metadata & Limits | `GET /api/graph/meta` | Pinned `explorer_index.sqlite` (`meta` table) built from validated `graph_manifest.json` |
| Global Citation Flow Overview | `GET /api/graph/overview` | Pre-aggregated `period_counts` & `period_flows` reconciled against `graph_manifest.json` counts |
| Paper Search / Detail / Neighborhood | `GET /api/graph/search`, `/api/graph/paper`, `/api/graph/neighborhood` | Read-only SQLite adjacency & FTS5 title index (`explorer_index.sqlite`) |
| Evolution Time Series, Trends & Cohort Papers | `GET /api/overview`, `GET /api/papers` (evolution mode) | Validated `dashboard_bundle.json` (SHA-256 verified against `evolution_manifest.json`) |
