/* Citation Graph Explorer — Zero-Dependency Interactive SVG Engine
 * Supports:
 *   1. Global Citation Flow Overview (period-to-period directed Sankey diagram)
 *   2. Interactive Paper Neighborhood Explorer (3-pane master-detail ego-network)
 * Strict citation convention: citing_paper_id -> cited_paper_id (A -> B means A cites B).
 */
(function () {
  'use strict';

  const ROLE_COLORS = {
    selected: '#0e5a6d',
    citing: '#c26d1f',
    cited: '#2b5c8f',
    both: '#6b4c9a',
    second_hop: '#7a8699',
    isolated: '#64748b',
  };

  const PERIOD_PALETTE = [
    '#1e3a5f', '#254d75', '#2c618a', '#31769c', '#358ca8',
    '#3e9fa8', '#52ab98', '#74b386', '#9bb977', '#c2b96d', '#94a3b8',
  ];

  const ROLE_LABELS = {
    selected: 'Bài báo đang chọn',
    citing: 'Bài báo trích dẫn (→ đang chọn)',
    cited: 'Bài báo được trích dẫn (đang chọn →)',
    both: 'Hai chiều (trích dẫn & được trích dẫn)',
    second_hop: 'Lân cận bậc 2',
    isolated: 'Bài báo cô lập (bậc 0)',
  };

  const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  }[c]));

  const isNum = v => v !== null && v !== undefined && v !== '' && Number.isFinite(Number(v));
  const fmtInt = v => isNum(v) ? Number(v).toLocaleString('en-US', { maximumFractionDigits: 0 }) : 'Thiếu';
  const fmtSci = v => !isNum(v) ? 'Chưa ghép' : Number(v) === 0 ? '0' : Number(v).toExponential(3);

  function shortTitle(node, maxLen = 30) {
    const raw = (node.title || '').trim();
    if (!raw) return node.paper_id.slice(0, 10) + '…';
    return raw.length > maxLen ? raw.slice(0, maxLen - 1) + '…' : raw;
  }

  async function apiGet(url, signal) {
    const res = await fetch(url, { signal });
    const data = await res.json();
    if (!res.ok) {
      const err = new Error(data.error || `Request failed (${res.status})`);
      err.status = res.status;
      throw err;
    }
    return data;
  }

  class CitationGraphExplorerController {
    constructor(rootEl, tooltipEl) {
      this.root = rootEl;
      this.tooltip = tooltipEl;
      this.meta = null;
      this.subView = 'neighborhood'; // 'neighborhood' | 'global'
      this.overviewData = null;
      this.selectedPeriod = null;

      // Neighborhood state
      this.currentData = null;
      this.selectedPaperId = null;
      this.inspectedPaperId = null;
      this.inspectorTab = 'citing'; // 'citing' | 'cited'
      this.history = [];
      this.historyIndex = -1;
      this.searchTimer = null;
      this.searchAbort = null;
      this.graphAbort = null;

      // View/layout state
      this.depth = 1;
      this.direction = 'both';
      this.maxNodes = 50;
      this.maxEdges = 100;
      this.colorMode = 'role'; // 'role' | 'period' | 'community'
      this.sizeMode = 'in_degree'; // 'in_degree' | 'uniform' | 'pagerank'

      // SVG pan/zoom state
      this.viewBox = { x: -460, y: -300, w: 920, h: 600 };
      this.positions = new Map();
      this.initialized = false;
      this.pendingPaperId = null;
    }

    async init() {
      if (this.initialized) return this.meta;
      this.initialized = true;
      this.root.innerHTML = '<div class="empty-state">Đang kiểm tra trạng thái chỉ mục Graph Explorer…</div>';
      try {
        this.meta = await apiGet('/api/graph/meta');
      } catch (err) {
        this.root.innerHTML = `<div class="banner err"><strong>Lỗi Graph Explorer:</strong> ${esc(err.message)}</div>`;
        return null;
      }

      if (!this.meta.available) {
        this.renderUnavailableState();
        return this.meta;
      }

      this.renderShell();
      this.bindEvents();
      await this.loadSearch('');
      if (this.pendingPaperId) {
        const target = this.pendingPaperId;
        this.pendingPaperId = null;
        await this.loadNeighborhood(target, true);
      } else if (this.lastSearchPapers && this.lastSearchPapers.length > 0) {
        await this.loadNeighborhood(this.lastSearchPapers[0].paper_id, true);
      }
      return this.meta;
    }

    async openPaper(paperId) {
      if (!paperId) return;
      if (!this.initialized) {
        this.pendingPaperId = paperId;
        await this.init();
        return;
      }
      if (!this.meta || !this.meta.available) {
        this.pendingPaperId = paperId;
        this.renderUnavailableState(paperId);
        return;
      }
      this.setSubView('neighborhood');
      await this.loadNeighborhood(paperId, true);
    }

    renderUnavailableState(requestedPaperId = null) {
      const m = this.meta || {};
      const requestedNote = requestedPaperId
        ? `<div class="banner warn"><div><strong>Bài báo đã yêu cầu:</strong> <code class="mono">${esc(requestedPaperId)}</code> — không thể hiển thị các cạnh lân cận khi chưa gắn chỉ mục SQLite Graph Explorer đã kiểm định.</div></div>`
        : '';
      this.root.innerHTML = `
        ${requestedNote}
        <div class="panel">
          <div class="section-head">
            <div>
              <div class="eyebrow">Khám phá Đồ thị · Chưa gắn Chỉ mục</div>
              <h2>Kết nối Lượt chạy Đồ thị Spark đã Công bố</h2>
              <p class="subtitle">
                Phiên dashboard này đang chạy không có tham số <code class="mono">--graph-index</code>.
                Để bảo đảm mọi cạnh trích dẫn hiển thị là dữ liệu thật 100% và có thể kiểm chứng, hệ thống không dựng mạng mô phỏng hay giữ chỗ.
              </p>
            </div>
            <span class="pill warn">Chưa gắn Chỉ mục Đồ thị</span>
          </div>
          <div class="metric-strip">
            <div class="metric-cell">
              <span class="metric-label">Lượt chạy Đồ thị đã ghim</span>
              <span class="metric-value mono" style="font-size:0.9rem;word-break:break-all;">${esc(m.graph_run_id || 'Chưa có')}</span>
              <span class="metric-foot">Kiểm định: ${esc(m.validation_status || 'Chưa gắn')}</span>
            </div>
            <div class="metric-cell">
              <span class="metric-label">Số bài báo đã báo cáo</span>
              <span class="metric-value">${fmtInt(m.node_count)}</span>
              <span class="metric-foot">Nút đồ thị chuẩn</span>
            </div>
            <div class="metric-cell">
              <span class="metric-label">Cạnh Trích dẫn Nội bộ</span>
              <span class="metric-value">${fmtInt(m.edge_count)}</span>
              <span class="metric-foot">citing_paper_id → cited_paper_id</span>
            </div>
            <div class="metric-cell">
              <span class="metric-label">Phạm vi Tìm kiếm</span>
              <span class="metric-value" style="font-size:1rem;">Chưa khả dụng</span>
              <span class="metric-foot">Gắn chỉ mục để tra cứu toàn kho 3,08M bài</span>
            </div>
          </div>
          <p class="note" style="margin-bottom:10px;">
            Tạo chỉ mục SQLite chỉ đọc ngoại tuyến cho danh sách kề và dòng chảy theo giai đoạn từ một lượt chạy đồ thị CG-02 đã công bố
            (<code class="mono">SUCCESS</code> hoặc <code class="mono">PASS_WITH_WARNINGS</code>) và khởi động lại dashboard với <code class="mono">--graph-index</code>:
          </p>
          <pre class="code-block">${esc(m.setup_command || 'python -m scripts.graph.explorer_index --run-dir <run_dir> --output .tmp/explorer_index.sqlite\npython -m scripts.evolution.dashboard --graph-index .tmp/explorer_index.sqlite')}</pre>
          <p class="note">
            Xem <code class="mono">docs/graph/graph_explorer_design.md</code> để biết kiến trúc truy vấn, giới hạn chặt (tối đa 100 nút / 200 cạnh / 2 bước) và khả năng tương thích HDFS.
          </p>
        </div>
      `;
    }

    renderShell() {
      const m = this.meta;
      const warnHtml = (m.warnings && m.warnings.length)
        ? `<div class="banner warn"><div><strong>Lưu ý Chỉ mục Đồ thị:</strong> ${m.warnings.map(esc).join(' · ')}</div></div>`
        : '';
      const communityOption = m.communities_included
        ? '<option value="community">Nhãn cộng đồng</option>'
        : '';
      const prSizeOption = m.analytics_run_id
        ? '<option value="pagerank">PageRank</option>'
        : '';

      this.root.innerHTML = `
        <div class="explorer-topbar">
          <div class="segmented" role="group" aria-label="Chế độ Khám phá Đồ thị">
            <button type="button" id="geSubNeighborhood" aria-pressed="true">Lân cận Bài báo</button>
            <button type="button" id="geSubGlobal" aria-pressed="false">Dòng chảy Trích dẫn Toàn kho</button>
          </div>
          <div class="bar-meta">
            <span class="pill ok">Graph Run · ${esc(m.validation_status)}</span>
            <span class="pill mono">${fmtInt(m.node_count)} bài báo · ${fmtInt(m.edge_count)} cạnh</span>
            <span class="pill">${esc(m.edge_direction)}</span>
          </div>
        </div>
        ${warnHtml}

        <!-- Sub-view A: Interactive Paper Neighborhood Explorer -->
        <div id="geNeighborhoodView" class="explorer-grid">
          <aside class="explorer-rail" aria-label="Tìm kiếm bài báo và điều khiển đồ thị">
            <div class="eyebrow">Phạm vi Tìm kiếm</div>
            <p class="note" style="margin:0 0 10px;">
              Toàn bộ đồ thị đã lập chỉ mục (<strong class="num">${fmtInt(m.node_count)}</strong> bài báo). Tìm theo <code class="mono">paper_id</code> hoặc tiêu đề.
            </p>
            <label class="field">
              Tìm Bài báo
              <input id="geSearchInput" type="search" placeholder="Từ khóa tiêu đề hoặc paper_id…">
            </label>
            <div id="geSearchStatus" class="note" style="margin-top:6px;">Đang tải các bài báo hạt giống có bậc vào cao nhất…</div>
            <ul id="geSearchResults" class="search-results" aria-label="Kết quả tìm kiếm bài báo"></ul>

            <div class="control-group" aria-label="Giới hạn lân cận và mã hóa trực quan">
              <label class="field">
                Độ sâu (Depth)
                <select id="geDepth">
                  <option value="1" selected>1 bước (trực tiếp)</option>
                  <option value="2">2 bước (giới hạn)</option>
                </select>
              </label>
              <label class="field">
                Chiều trích dẫn
                <select id="geDirection">
                  <option value="both" selected>Cả hai chiều (vào &amp; ra)</option>
                  <option value="incoming">Trích dẫn → Đang chọn</option>
                  <option value="outgoing">Đang chọn → Được trích dẫn</option>
                </select>
              </label>
              <label class="field">
                Số nút tối đa
                <select id="geMaxNodes">
                  <option value="25">25 nút</option>
                  <option value="50" selected>50 nút</option>
                  <option value="100">100 nút (tối đa)</option>
                </select>
              </label>
              <label class="field">
                Số cạnh tối đa
                <select id="geMaxEdges">
                  <option value="50">50 cạnh</option>
                  <option value="100" selected>100 cạnh</option>
                  <option value="200">200 cạnh (tối đa)</option>
                </select>
              </label>
              <label class="field">
                Màu nút
                <select id="geColorMode">
                  <option value="role" selected>Vai trò trích dẫn</option>
                  <option value="period">Giai đoạn xuất bản</option>
                  ${communityOption}
                </select>
              </label>
              <label class="field">
                Cỡ nút
                <select id="geSizeMode">
                  <option value="in_degree" selected>Bậc vào nội bộ</option>
                  <option value="uniform">Đồng nhất</option>
                  ${prSizeOption}
                </select>
              </label>
            </div>

            <div class="history-row">
              <button type="button" id="geBackBtn" class="btn sm" disabled>← Quay lại</button>
              <button type="button" id="geFwdBtn" class="btn sm" disabled>Tiếp →</button>
            </div>
          </aside>

          <section class="explorer-canvas-panel" aria-label="Đồ thị trích dẫn có hướng tương tác">
            <div class="canvas-toolbar">
              <div class="canvas-legend" id="geLegend">
                <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.selected}"></i>Đang chọn</span>
                <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.citing}"></i>Trích dẫn →</span>
                <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.cited}"></i>→ Được trích dẫn</span>
                <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.both}"></i>Hai chiều</span>
                <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.second_hop}"></i>Bậc 2</span>
              </div>
              <div class="controls-inline">
                <button type="button" id="geZoomIn" class="btn sm" title="Phóng to">+</button>
                <button type="button" id="geZoomOut" class="btn sm" title="Thu nhỏ">−</button>
                <button type="button" id="geFit" class="btn sm">Vừa khung</button>
                <button type="button" id="geReset" class="btn sm">Đặt lại</button>
              </div>
            </div>
            <div id="geTruncationBanner" class="banner warn" style="margin:0;border-radius:0;border-left:none;border-right:none;border-top:none;" hidden></div>
            <div id="geStage" class="graph-stage">
              <div class="empty-state">Chọn một bài báo ở cột trái để xem vùng lân cận trích dẫn có hướng thực tế.</div>
            </div>
            <div class="canvas-footer">
              <span id="geCanvasMeta">Quy ước mũi tên: A → B nghĩa là bài báo A trích dẫn bài báo B.</span>
              <span class="mono" id="geRunBadge">Run: ${esc(m.graph_run_id.slice(0, 28))}…</span>
            </div>
          </section>

          <aside class="explorer-rail explorer-inspector" id="geInspector" aria-label="Chi tiết bài báo đang chọn">
            <div class="empty-state" style="padding:24px 8px;">Nhấp vào bất kỳ nút nào trên đồ thị để xem siêu dữ liệu chuẩn và các bài báo lân cận.</div>
          </aside>
        </div>

        <!-- Sub-view B: Global Citation Flow Overview -->
        <div id="geGlobalView" hidden>
          <div class="split-70-30">
            <section class="panel">
              <div class="section-head">
                <div>
                  <div class="eyebrow">Tổng quan Vĩ mô Toàn đồ thị</div>
                  <h2>Dòng chảy Trích dẫn qua Các Giai đoạn Xuất bản</h2>
                  <p class="note">
                    Tổng hợp 100% bài báo đã công bố và cạnh trích dẫn nội bộ có hướng (giai đoạn đi trích dẫn bên trái → giai đoạn được trích dẫn bên phải).
                    Di chuột vào dải nối để xem số đếm chính xác; nhấp vào thanh giai đoạn để lọc dòng chảy đi vào và đi ra.
                  </p>
                </div>
                <button type="button" id="geClearPeriod" class="btn sm" hidden>Hiện Tất cả Giai đoạn</button>
              </div>
              <div id="geSankeyWrap" class="chart-wrap"></div>
            </section>
            <aside class="panel" id="gePeriodDetail">
              <h3>Chi tiết Dòng chảy theo Giai đoạn</h3>
              <p class="note">Chọn một thanh giai đoạn xuất bản trong biểu đồ để xem chính xác các luồng trích dẫn đi ra và đi vào.</p>
            </aside>
          </div>
        </div>
      `;
    }

    bindEvents() {
      const q = id => this.root.querySelector('#' + id);

      q('geSubNeighborhood').addEventListener('click', () => this.setSubView('neighborhood'));
      q('geSubGlobal').addEventListener('click', () => this.setSubView('global'));

      q('geSearchInput').addEventListener('input', e => {
        clearTimeout(this.searchTimer);
        const val = e.target.value;
        this.searchTimer = setTimeout(() => this.loadSearch(val), 220);
      });

      const reloadParams = () => {
        this.depth = Number(q('geDepth').value);
        this.direction = q('geDirection').value;
        this.maxNodes = Number(q('geMaxNodes').value);
        this.maxEdges = Number(q('geMaxEdges').value);
        if (this.selectedPaperId) this.loadNeighborhood(this.selectedPaperId, false);
      };
      ['geDepth', 'geDirection', 'geMaxNodes', 'geMaxEdges'].forEach(id => {
        q(id).addEventListener('change', reloadParams);
      });

      q('geColorMode').addEventListener('change', e => {
        this.colorMode = e.target.value;
        this.updateLegend();
        this.renderGraphSvg();
      });
      q('geSizeMode').addEventListener('change', e => {
        this.sizeMode = e.target.value;
        this.renderGraphSvg();
      });

      q('geZoomIn').addEventListener('click', () => this.zoomBy(0.8));
      q('geZoomOut').addEventListener('click', () => this.zoomBy(1.25));
      q('geFit').addEventListener('click', () => this.fitToView());
      q('geReset').addEventListener('click', () => {
        if (this.currentData) {
          this.computeLayout(this.currentData);
          this.renderGraphSvg();
          this.fitToView();
        }
      });

      q('geBackBtn').addEventListener('click', () => {
        if (this.historyIndex > 0) {
          this.historyIndex -= 1;
          this.loadNeighborhood(this.history[this.historyIndex], false);
        }
      });
      q('geFwdBtn').addEventListener('click', () => {
        if (this.historyIndex < this.history.length - 1) {
          this.historyIndex += 1;
          this.loadNeighborhood(this.history[this.historyIndex], false);
        }
      });

      q('geClearPeriod').addEventListener('click', () => {
        this.selectedPeriod = null;
        this.renderGlobalOverview();
      });
    }

    setSubView(mode) {
      this.subView = mode;
      const q = id => this.root.querySelector('#' + id);
      if (!q('geSubNeighborhood')) return;
      q('geSubNeighborhood').setAttribute('aria-pressed', String(mode === 'neighborhood'));
      q('geSubGlobal').setAttribute('aria-pressed', String(mode === 'global'));
      q('geNeighborhoodView').hidden = mode !== 'neighborhood';
      q('geGlobalView').hidden = mode !== 'global';
      if (mode === 'global' && !this.overviewData) {
        this.loadGlobalOverview();
      }
    }

    updateHistoryButtons() {
      const back = this.root.querySelector('#geBackBtn');
      const fwd = this.root.querySelector('#geFwdBtn');
      if (back) back.disabled = this.historyIndex <= 0;
      if (fwd) fwd.disabled = this.historyIndex >= this.history.length - 1;
    }

    async loadSearch(query) {
      this.searchAbort?.abort();
      const ctrl = new AbortController();
      this.searchAbort = ctrl;
      const statusEl = this.root.querySelector('#geSearchStatus');
      const listEl = this.root.querySelector('#geSearchResults');
      if (!statusEl || !listEl) return;
      statusEl.textContent = query.trim() ? 'Searching indexed graph…' : 'Loading top in-degree papers…';
      try {
        const params = new URLSearchParams({ limit: '20' });
        if (query.trim()) params.set('query', query.trim());
        const data = await apiGet('/api/graph/search?' + params, ctrl.signal);
        this.lastSearchPapers = data.papers;
        statusEl.textContent = query.trim()
          ? `${data.papers.length} matching paper(s) (scope: full indexed graph)`
          : `Top ${data.papers.length} hubs by internal in-degree`;
        listEl.replaceChildren();
        if (!data.papers.length) {
          const li = document.createElement('li');
          li.className = 'note';
          li.style.padding = '10px 4px';
          li.textContent = 'No papers matched this query in the indexed graph.';
          listEl.append(li);
          return;
        }
        data.papers.forEach(paper => {
          const li = document.createElement('li');
          const btn = document.createElement('button');
          btn.type = 'button';
          btn.className = 'search-result-btn' + (paper.paper_id === this.selectedPaperId ? ' active' : '');
          btn.dataset.paperId = paper.paper_id;
          btn.innerHTML = `
            <span class="search-result-title">${esc(paper.title || '(Untitled paper)')}</span>
            <span class="search-result-meta">
              <span>${paper.year ?? 'Year?'} · in ${fmtInt(paper.in_degree)} · out ${fmtInt(paper.out_degree)}</span>
              <span class="mono">${esc(paper.paper_id.slice(0, 8))}</span>
            </span>
          `;
          btn.addEventListener('click', () => this.loadNeighborhood(paper.paper_id, true));
          li.append(btn);
          listEl.append(li);
        });
      } catch (err) {
        if (err.name !== 'AbortError') {
          statusEl.textContent = err.message;
        }
      }
    }

    async loadNeighborhood(paperId, pushHistory) {
      this.graphAbort?.abort();
      const ctrl = new AbortController();
      this.graphAbort = ctrl;

      const stage = this.root.querySelector('#geStage');
      const truncBanner = this.root.querySelector('#geTruncationBanner');
      if (stage) stage.innerHTML = '<div class="empty-state">Loading bounded directed neighborhood…</div>';
      if (truncBanner) truncBanner.hidden = true;

      const params = new URLSearchParams({
        paper_id: paperId,
        depth: String(this.depth),
        direction: this.direction,
        max_nodes: String(this.maxNodes),
        max_edges: String(this.maxEdges),
      });

      try {
        const data = await apiGet('/api/graph/neighborhood?' + params, ctrl.signal);
        this.currentData = data;
        this.selectedPaperId = data.selected_paper_id;
        this.inspectedPaperId = data.selected_paper_id;

        if (pushHistory) {
          if (this.history[this.historyIndex] !== paperId) {
            this.history = this.history.slice(0, this.historyIndex + 1);
            this.history.push(paperId);
            this.historyIndex = this.history.length - 1;
          }
        }
        this.updateHistoryButtons();

        // Highlight active search item if visible
        this.root.querySelectorAll('.search-result-btn').forEach(btn => {
          btn.classList.toggle('active', btn.dataset.paperId === this.selectedPaperId);
        });

        if (truncBanner) {
          if (data.truncated) {
            truncBanner.hidden = false;
            truncBanner.innerHTML = `<div><strong>Bounded neighborhood truncated:</strong> Showing <strong>${fmtInt(data.loaded_incoming_neighbors)}/${fmtInt(data.total_incoming_neighbors)}</strong> incoming (citing) and <strong>${fmtInt(data.loaded_outgoing_neighbors)}/${fmtInt(data.total_outgoing_neighbors)}</strong> outgoing (cited) neighbors (${data.nodes.length} nodes, ${data.edges.length} edges within limits max_nodes=${data.limits.max_nodes}, max_edges=${data.limits.max_edges}). Neighbors prioritized by internal in-degree.</div>`;
          } else {
            truncBanner.hidden = true;
          }
        }

        const canvasMeta = this.root.querySelector('#geCanvasMeta');
        if (canvasMeta) {
          canvasMeta.textContent = `Showing ${data.nodes.length} paper(s) · ${data.edges.length} directed edge(s) · depth ${data.depth} · A → B means A cites B`;
        }

        this.computeLayout(data);
        this.renderGraphSvg();
        this.fitToView();
        this.renderInspector(this.inspectedPaperId);
      } catch (err) {
        if (err.name === 'AbortError') return;
        if (stage) {
          stage.innerHTML = `<div class="empty-state" style="color:var(--err-ink);">${esc(err.message)}</div>`;
        }
      }
    }

    computeLayout(data) {
      this.positions.clear();
      const centerId = data.selected_paper_id;
      const citing = [];
      const cited = [];
      const mutual = [];
      const secondHop = [];

      data.nodes.forEach(n => {
        if (n.paper_id === centerId) return;
        if (n.role === 'citing') citing.push(n);
        else if (n.role === 'cited') cited.push(n);
        else if (n.role === 'both') mutual.push(n);
        else secondHop.push(n);
      });

      this.positions.set(centerId, { x: 0, y: 0 });

      const placeArc = (list, radiusStart, startAngle, endAngle, perRing = 12) => {
        if (!list.length) return;
        list.forEach((node, i) => {
          const ring = Math.floor(i / perRing);
          const inRingIdx = i % perRing;
          const inRingCount = Math.min(perRing, list.length - ring * perRing);
          const t = inRingCount === 1 ? 0.5 : inRingIdx / (inRingCount - 1);
          const angle = startAngle + t * (endAngle - startAngle);
          const r = radiusStart + ring * 110;
          this.positions.set(node.paper_id, {
            x: Math.cos(angle) * r,
            y: Math.sin(angle) * r,
          });
        });
      };

      // Citing papers on the left arc (112°..248°), Cited papers on the right arc (-68°..68°)
      // so directed citation edges flow naturally left-to-right: Citing → Selected → Cited!
      placeArc(citing, 235, (112 * Math.PI) / 180, (248 * Math.PI) / 180, 11);
      placeArc(cited, 235, (-68 * Math.PI) / 180, (68 * Math.PI) / 180, 11);

      // Mutual (both citing & cited) placed along top/bottom bridge
      mutual.forEach((node, i) => {
        const sign = i % 2 === 0 ? -1 : 1;
        const offset = Math.floor(i / 2);
        const spread = (offset - (Math.ceil(mutual.length / 2) - 1) / 2) * 115;
        this.positions.set(node.paper_id, { x: spread, y: sign * 215 });
      });

      // Second-hop papers placed on outer perimeter near their 1-hop anchor
      if (secondHop.length) {
        const neighborOf = new Map();
        data.edges.forEach(e => {
          if (this.positions.has(e.citing_paper_id) && !this.positions.has(e.cited_paper_id)) {
            neighborOf.set(e.cited_paper_id, e.citing_paper_id);
          } else if (this.positions.has(e.cited_paper_id) && !this.positions.has(e.citing_paper_id)) {
            neighborOf.set(e.citing_paper_id, e.cited_paper_id);
          }
        });
        secondHop.forEach((node, idx) => {
          const anchorId = neighborOf.get(node.paper_id);
          const anchor = anchorId ? this.positions.get(anchorId) : null;
          const baseAngle = anchor ? Math.atan2(anchor.y, anchor.x) : (idx / secondHop.length) * Math.PI * 2;
          const jitter = ((idx % 5) - 2) * 0.14;
          const r = 345 + Math.floor(idx / 20) * 75;
          this.positions.set(node.paper_id, {
            x: Math.cos(baseAngle + jitter) * r,
            y: Math.sin(baseAngle + jitter) * r,
          });
        });
      }
    }

    nodeRadius(node) {
      if (node.paper_id === this.selectedPaperId) return 19;
      if (this.sizeMode === 'uniform') return 11;
      if (this.sizeMode === 'pagerank' && isNum(node.pagerank)) {
        return Math.max(8, Math.min(20, 8 + Math.sqrt(Number(node.pagerank) * 1e5) * 1.4));
      }
      const deg = Math.max(0, Number(node.in_degree) || 0);
      return Math.max(8, Math.min(21, 7.5 + Math.log1p(deg) * 1.9));
    }

    nodeColor(node) {
      if (this.colorMode === 'period') {
        const idx = Math.max(0, Math.min(PERIOD_PALETTE.length - 1, node.period_idx ?? PERIOD_PALETTE.length - 1));
        return PERIOD_PALETTE[idx];
      }
      if (this.colorMode === 'community' && node.community_id) {
        let hash = 0;
        for (let i = 0; i < node.community_id.length; i++) {
          hash = ((hash << 5) - hash + node.community_id.charCodeAt(i)) | 0;
        }
        return PERIOD_PALETTE[Math.abs(hash) % (PERIOD_PALETTE.length - 1)];
      }
      return ROLE_COLORS[node.role] || ROLE_COLORS.second_hop;
    }

    updateLegend() {
      const legend = this.root.querySelector('#geLegend');
      if (!legend) return;
      if (this.colorMode === 'period') {
        legend.innerHTML = `
          <span class="legend-item"><i class="swatch" style="background:${PERIOD_PALETTE[0]}"></i>≤1969 (earlier)</span>
          <span class="legend-item"><i class="swatch" style="background:${PERIOD_PALETTE[5]}"></i>2000–04</span>
          <span class="legend-item"><i class="swatch" style="background:${PERIOD_PALETTE[9]}"></i>≥2020 (recent)</span>
          <span class="legend-item"><i class="swatch" style="background:${PERIOD_PALETTE[10]}"></i>Unknown year</span>
        `;
      } else if (this.colorMode === 'community') {
        legend.innerHTML = '<span class="legend-item">Color encodes optional P1 community label (hashed palette).</span>';
      } else {
        legend.innerHTML = `
          <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.selected}"></i>Selected</span>
          <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.citing}"></i>Citing →</span>
          <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.cited}"></i>→ Cited</span>
          <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.both}"></i>Mutual</span>
          <span class="legend-item"><i class="swatch" style="background:${ROLE_COLORS.second_hop}"></i>2nd Hop</span>
        `;
      }
    }

    renderGraphSvg() {
      const stage = this.root.querySelector('#geStage');
      if (!stage || !this.currentData) return;
      const data = this.currentData;
      const nodeMap = new Map(data.nodes.map(n => [n.paper_id, n]));
      const vb = this.viewBox;

      const edgeSvg = data.edges.map((edge, idx) => {
        const p1 = this.positions.get(edge.citing_paper_id);
        const p2 = this.positions.get(edge.cited_paper_id);
        const n2 = nodeMap.get(edge.cited_paper_id);
        if (!p1 || !p2 || !n2) return '';
        const dx = p2.x - p1.x;
        const dy = p2.y - p1.y;
        const dist = Math.hypot(dx, dy) || 1;
        const rStart = this.nodeRadius(nodeMap.get(edge.citing_paper_id)) + 2;
        const rEnd = this.nodeRadius(n2) + 6;
        const sx = p1.x + (dx / dist) * rStart;
        const sy = p1.y + (dy / dist) * rStart;
        const ex = p2.x - (dx / dist) * rEnd;
        const ey = p2.y - (dy / dist) * rEnd;
        // Gentle quadratic bend to keep bidirectional edges legible
        const mx = (sx + ex) / 2 - (dy / dist) * 16;
        const my = (sy + ey) / 2 + (dx / dist) * 16;
        const cls = edge.cited_paper_id === this.selectedPaperId
          ? 'edge-path incoming'
          : edge.citing_paper_id === this.selectedPaperId
            ? 'edge-path outgoing'
            : 'edge-path';
        const marker = edge.cited_paper_id === this.selectedPaperId
          ? 'url(#geArrowIn)'
          : edge.citing_paper_id === this.selectedPaperId
            ? 'url(#geArrowOut)'
            : 'url(#geArrowNeutral)';
        return `<path class="${cls}" data-edge-idx="${idx}" data-citing="${esc(edge.citing_paper_id)}" data-cited="${esc(edge.cited_paper_id)}" d="M${sx.toFixed(1)},${sy.toFixed(1)} Q${mx.toFixed(1)},${my.toFixed(1)} ${ex.toFixed(1)},${ey.toFixed(1)}" marker-end="${marker}"/>`;
      }).join('');

      const showAllLabels = data.nodes.length <= 24;
      const labelCap = data.nodes.length > 14 ? 20 : 26;
      const nodeSvg = data.nodes.map(node => {
        const pos = this.positions.get(node.paper_id) || { x: 0, y: 0 };
        const r = this.nodeRadius(node);
        const fill = this.nodeColor(node);
        const isCenter = node.paper_id === this.selectedPaperId;
        const isInspected = node.paper_id === this.inspectedPaperId;
        const stroke = isInspected ? '#161b22' : '#ffffff';
        const strokeWidth = isInspected ? 2.8 : 1.8;
        const shouldLabel = showAllLabels || isCenter || isInspected || node.role === 'both' || node.in_degree >= 500;
        const label = shouldLabel
          ? `<text class="node-label" x="0" y="${(r + 14).toFixed(1)}" text-anchor="middle" font-weight="${isCenter ? '700' : '500'}">${esc(shortTitle(node, isCenter ? 34 : labelCap))}</text>`
          : '';
        const halo = isCenter
          ? `<circle r="${r + 5}" fill="none" stroke="${ROLE_COLORS.selected}" stroke-width="1.5" stroke-dasharray="3 3" opacity="0.7"/>`
          : '';
        return `
          <g class="node-group" data-paper-id="${esc(node.paper_id)}" transform="translate(${pos.x.toFixed(1)},${pos.y.toFixed(1)})" tabindex="0" role="button" aria-label="${esc(node.title || node.paper_id)}">
            ${halo}
            <circle r="${r.toFixed(1)}" fill="${fill}" stroke="${stroke}" stroke-width="${strokeWidth}"/>
            ${label}
          </g>
        `;
      }).join('');

      stage.innerHTML = `
        <svg id="geSvg" viewBox="${vb.x} ${vb.y} ${vb.w} ${vb.h}" role="img" aria-label="Directed citation neighborhood graph">
          <defs>
            <marker id="geArrowIn" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
              <path d="M0,1.5 L9,5 L0,8.5 Z" fill="${ROLE_COLORS.citing}"/>
            </marker>
            <marker id="geArrowOut" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
              <path d="M0,1.5 L9,5 L0,8.5 Z" fill="${ROLE_COLORS.cited}"/>
            </marker>
            <marker id="geArrowNeutral" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M0,1.5 L9,5 L0,8.5 Z" fill="#9aa7b8"/>
            </marker>
          </defs>
          <g id="geEdgesLayer">${edgeSvg}</g>
          <g id="geNodesLayer">${nodeSvg}</g>
        </svg>
      `;

      this.bindSvgInteractions(nodeMap);
    }

    bindSvgInteractions(nodeMap) {
      const svg = this.root.querySelector('#geSvg');
      if (!svg) return;

      // Wheel zoom
      svg.addEventListener('wheel', e => {
        e.preventDefault();
        const factor = e.deltaY > 0 ? 1.14 : 0.88;
        this.zoomBy(factor);
      }, { passive: false });

      // Pan canvas or drag single node (capture pointer only after movement > 4px so click events fire cleanly)
      let panActive = false;
      let dragNodeId = null;
      let pointerCaptured = false;
      let startClient = null;
      let startVB = null;
      let moved = false;

      svg.addEventListener('pointerdown', e => {
        if (e.button !== 0) return;
        const nodeGroup = e.target.closest('.node-group');
        startClient = { x: e.clientX, y: e.clientY };
        moved = false;
        pointerCaptured = false;
        if (nodeGroup) {
          dragNodeId = nodeGroup.dataset.paperId;
        } else {
          panActive = true;
          startVB = { ...this.viewBox };
          svg.classList.add('panning');
          svg.setPointerCapture(e.pointerId);
          pointerCaptured = true;
        }
      });

      svg.addEventListener('pointermove', e => {
        if (!panActive && !dragNodeId) return;
        const rect = svg.getBoundingClientRect();
        if (!rect.width || !rect.height) return;
        const rawDist = Math.hypot(e.clientX - startClient.x, e.clientY - startClient.y);
        if (!moved && rawDist > 4) {
          moved = true;
          if (!pointerCaptured) {
            try { svg.setPointerCapture(e.pointerId); pointerCaptured = true; } catch (_) {}
          }
        }
        if (!moved) return;
        const dx = (e.clientX - startClient.x) * (this.viewBox.w / rect.width);
        const dy = (e.clientY - startClient.y) * (this.viewBox.h / rect.height);
        if (panActive) {
          this.viewBox.x = startVB.x - dx;
          this.viewBox.y = startVB.y - dy;
          svg.setAttribute('viewBox', `${this.viewBox.x} ${this.viewBox.y} ${this.viewBox.w} ${this.viewBox.h}`);
        } else if (dragNodeId) {
          const cur = this.positions.get(dragNodeId);
          if (cur) {
            cur.x += dx;
            cur.y += dy;
            startClient = { x: e.clientX, y: e.clientY };
            this.renderGraphSvg();
          }
        }
      });

      const endPointer = e => {
        const clickedNodeId = (!moved && dragNodeId) ? dragNodeId : null;
        if (pointerCaptured && e && e.pointerId !== undefined) {
          try { svg.releasePointerCapture(e.pointerId); } catch (_) {}
        }
        panActive = false;
        dragNodeId = null;
        pointerCaptured = false;
        svg.classList.remove('panning');
        if (clickedNodeId) {
          this.inspectedPaperId = clickedNodeId;
          this.renderGraphSvg();
          this.renderInspector(clickedNodeId);
        }
      };
      svg.addEventListener('pointerup', endPointer);
      svg.addEventListener('pointercancel', () => {
        panActive = false;
        dragNodeId = null;
        pointerCaptured = false;
        svg.classList.remove('panning');
      });

      // Node hover, keyboard activation, and double-click (expand)
      svg.querySelectorAll('.node-group').forEach(g => {
        const pid = g.dataset.paperId;
        const node = nodeMap.get(pid);
        g.addEventListener('mouseenter', e => {
          this.highlightNode(pid);
          this.showTooltip(e, `
            <strong>${esc(node.title || '(Untitled paper)')}</strong>
            <div>ID: <span class="mono">${esc(node.paper_id)}</span></div>
            <div>Year: ${node.year ?? 'Unknown'} · Role: ${esc(ROLE_LABELS[node.role] || node.role)}</div>
            <div>In-degree: ${fmtInt(node.in_degree)} · Out-degree: ${fmtInt(node.out_degree)}</div>
          `);
        });
        g.addEventListener('mousemove', e => this.moveTooltip(e));
        g.addEventListener('mouseleave', () => {
          this.clearHighlight();
          this.hideTooltip();
        });
        g.addEventListener('dblclick', () => {
          if (pid !== this.selectedPaperId) this.loadNeighborhood(pid, true);
        });
        g.addEventListener('keydown', e => {
          if (e.key === 'Enter' || e.key === ' ') {
            e.preventDefault();
            this.inspectedPaperId = pid;
            this.renderGraphSvg();
            this.renderInspector(pid);
          }
        });
      });
    }

    highlightNode(paperId) {
      const svg = this.root.querySelector('#geSvg');
      if (!svg || !this.currentData) return;
      const connected = new Set([paperId]);
      svg.querySelectorAll('.edge-path').forEach(path => {
        const hit = path.dataset.citing === paperId || path.dataset.cited === paperId;
        path.classList.toggle('highlighted', hit);
        path.classList.toggle('dimmed', !hit);
        if (hit) {
          connected.add(path.dataset.citing);
          connected.add(path.dataset.cited);
        }
      });
      svg.querySelectorAll('.node-group').forEach(g => {
        g.classList.toggle('dimmed', !connected.has(g.dataset.paperId));
      });
    }

    clearHighlight() {
      const svg = this.root.querySelector('#geSvg');
      if (!svg) return;
      svg.querySelectorAll('.edge-path').forEach(p => p.classList.remove('highlighted', 'dimmed'));
      svg.querySelectorAll('.node-group').forEach(g => g.classList.remove('dimmed'));
    }

    zoomBy(factor) {
      const svg = this.root.querySelector('#geSvg');
      if (!svg) return;
      const cx = this.viewBox.x + this.viewBox.w / 2;
      const cy = this.viewBox.y + this.viewBox.h / 2;
      this.viewBox.w = Math.max(180, Math.min(4000, this.viewBox.w * factor));
      this.viewBox.h = Math.max(120, Math.min(2800, this.viewBox.h * factor));
      this.viewBox.x = cx - this.viewBox.w / 2;
      this.viewBox.y = cy - this.viewBox.h / 2;
      svg.setAttribute('viewBox', `${this.viewBox.x} ${this.viewBox.y} ${this.viewBox.w} ${this.viewBox.h}`);
    }

    fitToView() {
      const svg = this.root.querySelector('#geSvg');
      if (!svg || !this.positions.size) return;
      let minX = Infinity, maxX = -Infinity, minY = Infinity, maxY = -Infinity;
      this.positions.forEach(p => {
        if (p.x < minX) minX = p.x;
        if (p.x > maxX) maxX = p.x;
        if (p.y < minY) minY = p.y;
        if (p.y > maxY) maxY = p.y;
      });
      const pad = 95;
      const w = Math.max(460, maxX - minX + pad * 2);
      const h = Math.max(320, maxY - minY + pad * 2);
      this.viewBox = {
        x: (minX + maxX) / 2 - w / 2,
        y: (minY + maxY) / 2 - h / 2,
        w,
        h,
      };
      svg.setAttribute('viewBox', `${this.viewBox.x} ${this.viewBox.y} ${this.viewBox.w} ${this.viewBox.h}`);
    }

    renderInspector(paperId) {
      const panel = this.root.querySelector('#geInspector');
      if (!panel || !this.currentData) return;
      const nodeMap = new Map(this.currentData.nodes.map(n => [n.paper_id, n]));
      const paper = nodeMap.get(paperId);
      if (!paper) return;

      const citingEdges = this.currentData.edges.filter(e => e.cited_paper_id === paperId);
      const citedEdges = this.currentData.edges.filter(e => e.citing_paper_id === paperId);
      const isCenter = paperId === this.selectedPaperId;
      const authors = Array.isArray(paper.authors) && paper.authors.length
        ? paper.authors.slice(0, 6).join(', ') + (paper.authors.length > 6 ? ` (+${paper.authors.length - 6} more)` : '')
        : 'Not recorded';

      const neighborItems = (this.inspectorTab === 'citing' ? citingEdges : citedEdges)
        .map(e => nodeMap.get(this.inspectorTab === 'citing' ? e.citing_paper_id : e.cited_paper_id))
        .filter(Boolean);

      const neighborListHtml = neighborItems.length
        ? neighborItems.map(nb => `
            <li>
              <button type="button" class="neighbor-btn" data-nb-id="${esc(nb.paper_id)}">
                <div style="font-weight:600;line-height:1.3;">${esc(nb.title || '(Untitled)')}</div>
                <div class="muted" style="font-size:0.74rem;margin-top:2px;">
                  ${nb.year ?? 'Year?'} · in ${fmtInt(nb.in_degree)} · <span class="mono">${esc(nb.paper_id.slice(0, 8))}</span>
                </div>
              </button>
            </li>
          `).join('')
        : `<li class="note" style="padding:8px 2px;">No ${this.inspectorTab === 'citing' ? 'citing' : 'cited'} neighbors currently loaded for this node.</li>`;

      const expandBtnHtml = isCenter
        ? `<button type="button" id="geExpandCenterBtn" class="btn sm" ${this.depth >= 2 ? 'disabled' : ''}>${this.depth >= 2 ? 'Max Depth (2 Hops)' : 'Expand to 2 Hops'}</button>`
        : `<button type="button" id="geFocusPaperBtn" class="btn primary sm">Focus &amp; Expand Neighborhood</button>`;

      panel.innerHTML = `
        <div class="eyebrow">Paper Inspector · ${esc(ROLE_LABELS[paper.role] || paper.role)}</div>
        <h3 style="margin-top:4px;line-height:1.35;">${esc(paper.title || '(Untitled paper)')}</h3>
        <div class="paper-id" style="margin-top:4px;">${esc(paper.paper_id)}</div>
        <div style="margin-top:10px;display:flex;gap:8px;flex-wrap:wrap;">
          ${expandBtnHtml}
        </div>

        <div class="inspector-section">
          <table class="stat-table">
            <tr><th>Publication Year</th><td>${paper.year ?? '<span class="missing-val">Unknown</span>'}</td></tr>
            <tr><th>Venue</th><td style="font-weight:500;max-width:170px;word-break:break-word;">${paper.venue ? esc(paper.venue) : '<span class="missing-val">Not recorded</span>'}</td></tr>
            <tr><th>Authors</th><td style="font-weight:500;max-width:170px;word-break:break-word;">${esc(authors)}</td></tr>
            <tr><th>Source Citations (AMiner)</th><td>${isNum(paper.n_citation_source) ? fmtInt(paper.n_citation_source) : '<span class="missing-val">Missing</span>'}</td></tr>
            <tr><th>Internal In-Degree</th><td>${fmtInt(paper.in_degree)}</td></tr>
            <tr><th>Internal Out-Degree</th><td>${fmtInt(paper.out_degree)}</td></tr>
            <tr><th>PageRank</th><td>${isNum(paper.pagerank) ? fmtSci(paper.pagerank) : '<span class="missing-val">Not joined</span>'}</td></tr>
            ${paper.community_id ? `<tr><th>Community</th><td class="mono">${esc(paper.community_id)}</td></tr>` : ''}
          </table>
          <p class="note" style="font-size:0.75rem;">
            Source citations (AMiner snapshot) and internal graph in-degree are distinct metrics.
          </p>
        </div>

        <div class="inspector-section">
          <div class="eyebrow">Visible Neighborhood Coverage</div>
          <table class="stat-table">
            <tr><th>Loaded Citing (→ paper)</th><td>${fmtInt(citingEdges.length)} / ${fmtInt(paper.in_degree)}</td></tr>
            <tr><th>Loaded Cited (paper →)</th><td>${fmtInt(citedEdges.length)} / ${fmtInt(paper.out_degree)}</td></tr>
            <tr><th>Subgraph Truncated</th><td>${this.currentData.truncated ? '<span style="color:var(--warn-ink);">Yes (bounded)</span>' : 'No'}</td></tr>
          </table>
        </div>

        <div class="inspector-section">
          <div class="segmented" role="group" aria-label="Loaded neighbors">
            <button type="button" id="geTabCiting" aria-pressed="${this.inspectorTab === 'citing'}">Citing (${citingEdges.length})</button>
            <button type="button" id="geTabCited" aria-pressed="${this.inspectorTab === 'cited'}">Cited (${citedEdges.length})</button>
          </div>
          <ul class="neighbor-list">${neighborListHtml}</ul>
        </div>

        <div class="inspector-section" style="font-size:0.75rem;color:var(--ink-muted);">
          <div>Graph Run: <span class="mono">${esc(this.currentData.graph_run_id)}</span></div>
          <div>Analytics Run: <span class="mono">${esc(this.currentData.analytics_run_id || 'Not joined')}</span></div>
        </div>
      `;

      const focusBtn = panel.querySelector('#geFocusPaperBtn');
      if (focusBtn) focusBtn.addEventListener('click', () => this.loadNeighborhood(paperId, true));
      const expandBtn = panel.querySelector('#geExpandCenterBtn');
      if (expandBtn) {
        expandBtn.addEventListener('click', () => {
          this.depth = 2;
          const depthSel = this.root.querySelector('#geDepth');
          if (depthSel) depthSel.value = '2';
          this.loadNeighborhood(this.selectedPaperId, false);
        });
      }

      panel.querySelector('#geTabCiting').addEventListener('click', () => {
        this.inspectorTab = 'citing';
        this.renderInspector(paperId);
      });
      panel.querySelector('#geTabCited').addEventListener('click', () => {
        this.inspectorTab = 'cited';
        this.renderInspector(paperId);
      });

      panel.querySelectorAll('.neighbor-btn').forEach(btn => {
        const nbId = btn.dataset.nbId;
        btn.addEventListener('mouseenter', () => this.highlightNode(nbId));
        btn.addEventListener('mouseleave', () => this.clearHighlight());
        btn.addEventListener('click', () => {
          this.inspectedPaperId = nbId;
          this.renderGraphSvg();
          this.renderInspector(nbId);
        });
      });
    }

    async loadGlobalOverview() {
      const wrap = this.root.querySelector('#geSankeyWrap');
      if (wrap) wrap.innerHTML = '<div class="empty-state">Loading full-graph publication-period citation flows…</div>';
      try {
        this.overviewData = await apiGet('/api/graph/overview');
        this.renderGlobalOverview();
      } catch (err) {
        if (wrap) wrap.innerHTML = `<div class="empty-state" style="color:var(--err-ink);">${esc(err.message)}</div>`;
      }
    }

    renderGlobalOverview() {
      const wrap = this.root.querySelector('#geSankeyWrap');
      const detail = this.root.querySelector('#gePeriodDetail');
      const clearBtn = this.root.querySelector('#geClearPeriod');
      if (!wrap || !this.overviewData) return;

      const data = this.overviewData;
      const periods = data.periods;
      const flows = data.flows;
      const totalEdges = Math.max(1, data.edge_count);
      if (clearBtn) clearBtn.hidden = this.selectedPeriod === null;

      if (!periods.length) {
        wrap.innerHTML = '<div class="empty-state">No period flows available.</div>';
        return;
      }

      const W = 900, H = 560, leftX = 205, rightX = 695;
      const pad = 12, gap = 7, usableH = H - 86;
      const scale = Math.max(0.000001, (usableH - pad * periods.length - gap * Math.max(periods.length - 1, 0)) / totalEdges);

      const buildSlots = key => {
        let y = 52;
        const slots = new Map();
        periods.forEach(p => {
          const h = pad + scale * p[key];
          slots.set(p.index, { top: y, h, offset: y + pad / 2, period: p });
          y += h + gap;
        });
        return slots;
      };

      const srcSlots = buildSlots('outgoing_edges');
      const dstSlots = buildSlots('incoming_edges');
      const bendL = leftX + 185, bendR = rightX - 185;

      const ribbons = flows.map((f, idx) => {
        const s = srcSlots.get(f.source);
        const t = dstSlots.get(f.target);
        if (!s || !t) return '';
        const thick = Math.max(1.2, scale * f.edge_count);
        const y1 = s.offset, y2 = t.offset;
        s.offset += scale * f.edge_count;
        t.offset += scale * f.edge_count;
        const active = this.selectedPeriod === null || f.source === this.selectedPeriod || f.target === this.selectedPeriod;
        const fill = PERIOD_PALETTE[f.source % PERIOD_PALETTE.length];
        const opacity = this.selectedPeriod === null ? 0.36 : active ? 0.72 : 0.06;
        return `<path class="sankey-ribbon" data-flow-idx="${idx}" fill="${fill}" fill-opacity="${opacity}" d="M${leftX},${y1.toFixed(2)} C${bendL},${y1.toFixed(2)} ${bendR},${y2.toFixed(2)} ${rightX},${y2.toFixed(2)} L${rightX},${(y2 + thick).toFixed(2)} C${bendR},${(y2 + thick).toFixed(2)} ${bendL},${(y1 + thick).toFixed(2)} ${leftX},${(y1 + thick).toFixed(2)} Z" style="cursor:pointer;"/>`;
      }).join('');

      const bars = periods.map(p => {
        const s = srcSlots.get(p.index);
        const t = dstSlots.get(p.index);
        const isSel = this.selectedPeriod === p.index;
        const color = PERIOD_PALETTE[p.index % PERIOD_PALETTE.length];
        return `
          <g class="sankey-period" data-period-idx="${p.index}" style="cursor:pointer;">
            <rect x="${leftX - 10}" y="${s.top.toFixed(2)}" width="10" height="${s.h.toFixed(2)}" rx="2" fill="${color}" stroke="${isSel ? '#161b22' : 'none'}" stroke-width="2"/>
            <text x="${leftX - 18}" y="${(s.top + s.h / 2 + 4).toFixed(2)}" text-anchor="end" font-size="12" font-weight="${isSel ? '700' : '550'}" fill="#161b22">${esc(p.label)} · ${fmtInt(p.paper_count)}</text>
            <rect x="${rightX}" y="${t.top.toFixed(2)}" width="10" height="${t.h.toFixed(2)}" rx="2" fill="${color}" stroke="${isSel ? '#161b22' : 'none'}" stroke-width="2"/>
            <text x="${rightX + 18}" y="${(t.top + t.h / 2 + 4).toFixed(2)}" text-anchor="start" font-size="12" font-weight="${isSel ? '700' : '550'}" fill="#161b22">${esc(p.label)}</text>
          </g>
        `;
      }).join('');

      wrap.innerHTML = `
        <svg viewBox="0 0 ${W} ${H}" style="min-width:680px;" role="img" aria-label="Full-graph citation flow across publication periods">
          <text x="${leftX - 18}" y="28" text-anchor="end" font-size="12.5" font-weight="700" fill="#0e5a6d">CITING PERIOD (PAPERS)</text>
          <text x="${(leftX + rightX) / 2}" y="28" text-anchor="middle" font-size="12" fill="#616d7e">Directed Citation Flow (citing → cited)</text>
          <text x="${rightX + 18}" y="28" text-anchor="start" font-size="12.5" font-weight="700" fill="#2b5c8f">CITED PERIOD</text>
          ${ribbons}
          ${bars}
        </svg>
      `;

      wrap.querySelectorAll('.sankey-ribbon').forEach(el => {
        const f = flows[Number(el.dataset.flowIdx)];
        el.addEventListener('mouseenter', e => {
          el.setAttribute('fill-opacity', '0.88');
          const pct = ((f.edge_count / totalEdges) * 100).toFixed(2);
          this.showTooltip(e, `
            <strong>${esc(f.source_label)} → ${esc(f.target_label)}</strong>
            <div>${fmtInt(f.edge_count)} internal citation edges (${pct}% of graph)</div>
          `);
        });
        el.addEventListener('mousemove', e => this.moveTooltip(e));
        el.addEventListener('mouseleave', () => {
          const active = this.selectedPeriod === null || f.source === this.selectedPeriod || f.target === this.selectedPeriod;
          el.setAttribute('fill-opacity', this.selectedPeriod === null ? '0.36' : active ? '0.72' : '0.06');
          this.hideTooltip();
        });
      });

      wrap.querySelectorAll('.sankey-period').forEach(el => {
        const pidx = Number(el.dataset.periodIdx);
        el.addEventListener('click', () => {
          this.selectedPeriod = this.selectedPeriod === pidx ? null : pidx;
          this.renderGlobalOverview();
        });
      });

      if (detail) {
        if (this.selectedPeriod === null) {
          detail.innerHTML = `
            <div class="eyebrow">Reconciled Totals</div>
            <h3 style="margin-top:4px;">All Publication Periods</h3>
            <table class="stat-table" style="margin-top:10px;">
              <tr><th>Total Published Papers</th><td>${fmtInt(data.node_count)}</td></tr>
              <tr><th>Total Internal Edges</th><td>${fmtInt(data.edge_count)}</td></tr>
              <tr><th>Isolated Papers</th><td>${fmtInt(data.isolated_count)}</td></tr>
              <tr><th>Active Period Pairs</th><td>${fmtInt(flows.length)}</td></tr>
            </table>
            <p class="note" style="margin-top:12px;">Click any publication period bar on the left or right to break down its outgoing citations and incoming citations.</p>
          `;
        } else {
          const p = periods.find(item => item.index === this.selectedPeriod);
          const outFlows = flows.filter(f => f.source === this.selectedPeriod).sort((a, b) => b.edge_count - a.edge_count);
          const inFlows = flows.filter(f => f.target === this.selectedPeriod).sort((a, b) => b.edge_count - a.edge_count);
          detail.innerHTML = `
            <div class="eyebrow">Selected Period</div>
            <h3 style="margin-top:4px;">${esc(p ? p.label : String(this.selectedPeriod))}</h3>
            <table class="stat-table" style="margin-top:8px;">
              <tr><th>Papers in Period</th><td>${fmtInt(p?.paper_count)}</td></tr>
              <tr><th>Outgoing Citations (citing)</th><td>${fmtInt(p?.outgoing_edges)}</td></tr>
              <tr><th>Incoming Citations (cited)</th><td>${fmtInt(p?.incoming_edges)}</td></tr>
            </table>
            <div class="inspector-section">
              <div class="eyebrow">Top Outgoing Targets (${esc(p?.label)} →)</div>
              <table class="stat-table">
                ${outFlows.slice(0, 6).map(f => `<tr><th>→ ${esc(f.target_label)}</th><td>${fmtInt(f.edge_count)}</td></tr>`).join('') || '<tr><td colspan="2" class="muted">None</td></tr>'}
              </table>
            </div>
            <div class="inspector-section">
              <div class="eyebrow">Top Incoming Sources (→ ${esc(p?.label)})</div>
              <table class="stat-table">
                ${inFlows.slice(0, 6).map(f => `<tr><th>${esc(f.source_label)} →</th><td>${fmtInt(f.edge_count)}</td></tr>`).join('') || '<tr><td colspan="2" class="muted">None</td></tr>'}
              </table>
            </div>
          `;
        }
      }
    }

    showTooltip(e, html) {
      if (!this.tooltip) return;
      this.tooltip.innerHTML = html;
      this.tooltip.hidden = false;
      this.moveTooltip(e);
    }

    moveTooltip(e) {
      if (!this.tooltip || this.tooltip.hidden) return;
      const pad = 14;
      const x = Math.min(window.innerWidth - 315, e.clientX + pad);
      const y = Math.min(window.innerHeight - 120, e.clientY + pad);
      this.tooltip.style.left = Math.max(8, x) + 'px';
      this.tooltip.style.top = Math.max(8, y) + 'px';
    }

    hideTooltip() {
      if (this.tooltip) this.tooltip.hidden = true;
    }
  }

  window.CitationGraphExplorer = {
    create(rootEl, tooltipEl) {
      const instance = new CitationGraphExplorerController(rootEl, tooltipEl);
      window.CitationGraphExplorer.active = instance;
      return instance;
    },
    active: null,
  };
})();
