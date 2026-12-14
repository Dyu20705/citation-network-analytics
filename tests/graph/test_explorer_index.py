"""Unit and HTTP integration tests for Citation Graph Explorer SQLite index and APIs."""

from __future__ import annotations

import json
import threading
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

from scripts.evolution.dashboard import make_server
from scripts.evolution.repository_reports import RepositoryReportStore
from scripts.graph.explorer_index import (
    GraphExplorerStore,
    PaperNotFoundError,
    build_explorer_index,
    main as explorer_main,
)


def _write_published_run(
    root: Path,
    *,
    run_id: str = "20261210T000000Z-" + ("a" * 40) + "-11111111-2222-4333-8444-555555555555",
    validation_status: str = "SUCCESS",
    nodes: list[dict] | None = None,
    edges: list[dict] | None = None,
    direction_convention: str = "citing_paper_id -> cited_paper_id",
    subdir: str = "runs",
) -> Path:
    run_dir = root / subdir / f"run_id={run_id}"
    nodes_dir = run_dir / "nodes"
    edges_dir = run_dir / "edges" / "internal"
    manifest_dir = run_dir / "manifest"
    nodes_dir.mkdir(parents=True, exist_ok=True)
    edges_dir.mkdir(parents=True, exist_ok=True)
    manifest_dir.mkdir(parents=True, exist_ok=True)

    if nodes is None:
        nodes = [
            {
                "paper_id": "p-center",
                "title": "Foundational Citation Graph Methods",
                "authors": ["Ada Lovelace", "Alan Turing"],
                "venue": "Journal of Scholarly Networks",
                "year": 2004,
                "n_citation_source": 420,
                "abstract": "Core methods.",
                "metadata_quality_flags": [],
                "extra_fields_json": None,
            },
            {
                "paper_id": "p-citing-1",
                "title": "Modern Deep Citation Transformers",
                "authors": ["Grace Hopper"],
                "venue": "ICML",
                "year": 2018,
                "n_citation_source": 0,
                "abstract": None,
                "metadata_quality_flags": [],
                "extra_fields_json": None,
            },
            {
                "paper_id": "p-citing-2",
                "title": "Scalable Graph Indexing on Disk",
                "authors": None,
                "venue": None,
                "year": 2016,
                "n_citation_source": None,
                "abstract": None,
                "metadata_quality_flags": [],
                "extra_fields_json": None,
            },
            {
                "paper_id": "p-cited-1",
                "title": "Early Information Retrieval Theory",
                "authors": ["Claude Shannon"],
                "venue": "Bell Labs",
                "year": 1974,
                "n_citation_source": 900,
                "abstract": None,
                "metadata_quality_flags": [],
                "extra_fields_json": None,
            },
            {
                "paper_id": "p-mutual",
                "title": "Concurrent Graph Metrics Study",
                "authors": ["Donald Knuth"],
                "venue": "STOC",
                "year": 2004,
                "n_citation_source": 120,
                "abstract": None,
                "metadata_quality_flags": [],
                "extra_fields_json": None,
            },
            {
                "paper_id": "p-hop2",
                "title": "Second Hop Followup Survey",
                "authors": ["Barbara Liskov"],
                "venue": "ACM Computing Surveys",
                "year": 2021,
                "n_citation_source": 35,
                "abstract": None,
                "metadata_quality_flags": [],
                "extra_fields_json": None,
            },
            {
                "paper_id": "p-isolated",
                "title": "Unconnected Monograph",
                "authors": None,
                "venue": None,
                "year": None,
                "n_citation_source": None,
                "abstract": None,
                "metadata_quality_flags": [],
                "extra_fields_json": None,
            },
        ]

    if edges is None:
        # Strict convention: citing_paper_id -> cited_paper_id
        edges = [
            {"citing_paper_id": "p-citing-1", "cited_paper_id": "p-center"},
            {"citing_paper_id": "p-citing-2", "cited_paper_id": "p-center"},
            {"citing_paper_id": "p-center", "cited_paper_id": "p-cited-1"},
            {"citing_paper_id": "p-mutual", "cited_paper_id": "p-center"},
            {"citing_paper_id": "p-center", "cited_paper_id": "p-mutual"},
            {"citing_paper_id": "p-hop2", "cited_paper_id": "p-citing-1"},
        ]

    (nodes_dir / "part-00000.json").write_text(
        "\n".join(json.dumps(n) for n in nodes) + "\n", encoding="utf-8"
    )
    (edges_dir / "part-00000.json").write_text(
        "\n".join(json.dumps(e) for e in edges) + ("\n" if edges else ""), encoding="utf-8"
    )

    manifest = {
        "graph_contract_version": "1.0.0",
        "data_contract_version": "1.0.0",
        "run_id": run_id,
        "validation_status": validation_status,
        "reference_direction_status": "RESOLVED",
        "reference_direction_convention": direction_convention,
        "dataset": {"name": "DBLP-Citation-network", "version": "V10"},
        "counts": {
            "node_count": len(nodes),
            "published_edge_count": len(edges),
        },
        "outputs": {
            "nodes_path": str(nodes_dir),
            "edges_path": str(edges_dir),
            "nodes_format": "jsonl",
            "edges_format": "jsonl",
        },
        "warnings": [],
    }
    (manifest_dir / "graph_manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )
    return run_dir


def test_build_and_query_valid_published_run(tmp_path):
    run_dir = _write_published_run(tmp_path)
    idx_path = tmp_path / "explorer.sqlite"
    summary = build_explorer_index(idx_path, run_dir=str(run_dir))
    assert summary["node_count"] == 7
    assert summary["edge_count"] == 6
    assert summary["isolated_count"] == 1

    store = GraphExplorerStore(idx_path)
    try:
        meta = store.meta()
        assert meta["available"] is True
        assert meta["validation_status"] == "SUCCESS"
        assert meta["edge_direction"] == "citing_paper_id -> cited_paper_id"
        assert meta["node_count"] == 7
        assert meta["edge_count"] == 6
        assert meta["isolated_count"] == 1

        # Global period flow overview reconciles exactly with manifest counts
        ov = store.overview({})
        assert ov["graph_run_id"] == meta["graph_run_id"]
        assert sum(p["paper_count"] for p in ov["periods"]) == 7
        assert sum(f["edge_count"] for f in ov["flows"]) == 6
        assert any(p["label"] == "Unknown year" and p["paper_count"] == 1 for p in ov["periods"])

        # Neighborhood 1-hop around p-center
        nb = store.neighborhood({"paper_id": "p-center", "depth": "1"})
        assert nb["graph_run_id"] == meta["graph_run_id"]
        assert nb["selected_paper_id"] == "p-center"
        assert nb["truncated"] is False
        assert nb["total_incoming_neighbors"] == 3
        assert nb["total_outgoing_neighbors"] == 2
        assert nb["loaded_incoming_neighbors"] == 3
        assert nb["loaded_outgoing_neighbors"] == 2
        roles = {n["paper_id"]: n["role"] for n in nb["nodes"]}
        assert roles == {
            "p-center": "selected",
            "p-citing-1": "citing",
            "p-citing-2": "citing",
            "p-cited-1": "cited",
            "p-mutual": "both",
        }
        # Citation direction must never be reversed
        edge_pairs = {(e["citing_paper_id"], e["cited_paper_id"]) for e in nb["edges"]}
        assert ("p-citing-1", "p-center") in edge_pairs
        assert ("p-center", "p-cited-1") in edge_pairs
        assert ("p-cited-1", "p-center") not in edge_pairs

        # Zero vs Missing metrics preserved strictly
        node_map = {n["paper_id"]: n for n in nb["nodes"]}
        assert node_map["p-citing-1"]["n_citation_source"] == 0
        assert node_map["p-citing-2"]["n_citation_source"] is None
        assert node_map["p-center"]["pagerank"] is None

        # Depth 2 reaches p-hop2
        nb2 = store.neighborhood({"paper_id": "p-center", "depth": "2"})
        roles2 = {n["paper_id"]: n["role"] for n in nb2["nodes"]}
        assert roles2["p-hop2"] == "second_hop"
        assert any(e["citing_paper_id"] == "p-hop2" and e["cited_paper_id"] == "p-citing-1" for e in nb2["edges"])

        # Direction filters
        nb_in = store.neighborhood({"paper_id": "p-center", "direction": "incoming"})
        assert all(n["role"] in {"selected", "citing", "both"} for n in nb_in["nodes"])
        nb_out = store.neighborhood({"paper_id": "p-center", "direction": "outgoing"})
        assert all(n["role"] in {"selected", "cited", "both"} for n in nb_out["nodes"])

        # Isolated node inspection
        iso = store.neighborhood({"paper_id": "p-isolated"})
        assert len(iso["nodes"]) == 1
        assert iso["nodes"][0]["role"] == "isolated"
        assert iso["edges"] == []
        assert iso["truncated"] is False

        # Missing paper raises PaperNotFoundError
        with pytest.raises(PaperNotFoundError):
            store.paper({"paper_id": "does-not-exist"})
        with pytest.raises(PaperNotFoundError):
            store.neighborhood({"paper_id": "does-not-exist"})

        # Search by ID, title, and empty seed
        assert store.search({"query": "p-cited-1"})["papers"][0]["paper_id"] == "p-cited-1"
        assert any(p["paper_id"] == "p-citing-1" for p in store.search({"query": "Transformers"})["papers"])
        seeds = store.search({})
        assert seeds["papers"][0]["paper_id"] == "p-center"
    finally:
        store.close()


def test_pass_with_warnings_and_optional_analytics_join(tmp_path):
    run_dir = _write_published_run(tmp_path, validation_status="PASS_WITH_WARNINGS")
    manifest = json.loads((run_dir / "manifest" / "graph_manifest.json").read_text(encoding="utf-8"))

    # Create optional GA-01 JSONL paper_metrics + communities
    analytics_dir = tmp_path / "analytics"
    metrics_dir = analytics_dir / "paper_metrics"
    comm_dir = analytics_dir / "communities"
    metrics_dir.mkdir(parents=True)
    comm_dir.mkdir(parents=True)
    (metrics_dir / "part-00000.json").write_text(
        json.dumps({"paper_id": "p-center", "pagerank": 0.42}) + "\n", encoding="utf-8"
    )
    (comm_dir / "part-00000.json").write_text(
        json.dumps({"paper_id": "p-center", "community_id": "comm-1"}) + "\n", encoding="utf-8"
    )
    latest = analytics_dir / "latest.json"
    latest.write_text(
        json.dumps(
            {
                "run_id": "ga01-run-1",
                "source_run_id": manifest["run_id"],
                "status": "SUCCESS",
                "output_format": "json",
                "pagerank_convergence_status": "CONVERGED",
                "paper_metrics_path": "paper_metrics",
                "communities_path": "communities",
            }
        ),
        encoding="utf-8",
    )

    idx_path = tmp_path / "joined.sqlite"
    build_explorer_index(idx_path, run_dir=str(run_dir), analytics_latest=str(latest))
    store = GraphExplorerStore(idx_path)
    try:
        assert store.meta()["analytics_run_id"] == "ga01-run-1"
        assert store.meta()["communities_included"] is True
        p_center = store.paper({"paper_id": "p-center"})["paper"]
        assert p_center["pagerank"] == pytest.approx(0.42)
        assert p_center["community_id"] == "comm-1"
        # Papers absent from partial metrics stay None (not 0)
        p_iso = store.paper({"paper_id": "p-isolated"})["paper"]
        assert p_iso["pagerank"] is None
        assert p_iso["community_id"] is None
    finally:
        store.close()


@pytest.mark.parametrize("bad_status", ["FAILED", "BLOCKED", "UNKNOWN"])
def test_rejects_unpublishable_status(tmp_path, bad_status):
    run_dir = _write_published_run(tmp_path, validation_status=bad_status)
    with pytest.raises(ValueError, match="not publishable"):
        build_explorer_index(tmp_path / "bad.sqlite", run_dir=str(run_dir))


@pytest.mark.parametrize("bad_subdir", ["_staging", "failed"])
def test_rejects_staging_and_failed_directories(tmp_path, bad_subdir):
    run_dir = _write_published_run(tmp_path, subdir=bad_subdir)
    with pytest.raises(ValueError, match="_staging or failed"):
        build_explorer_index(tmp_path / "bad.sqlite", run_dir=str(run_dir))


def test_rejects_reversed_direction_duplicates_and_self_loops(tmp_path):
    rev_dir = _write_published_run(tmp_path / "rev", direction_convention="cited_paper_id -> citing_paper_id")
    with pytest.raises(ValueError, match="reference_direction_convention"):
        build_explorer_index(tmp_path / "rev.sqlite", run_dir=str(rev_dir))

    dup_dir = _write_published_run(
        tmp_path / "dup",
        nodes=[
            {"paper_id": "a", "title": "A", "year": 2000, "metadata_quality_flags": []},
            {"paper_id": "b", "title": "B", "year": 2001, "metadata_quality_flags": []},
        ],
        edges=[
            {"citing_paper_id": "a", "cited_paper_id": "b"},
            {"citing_paper_id": "a", "cited_paper_id": "b"},
        ],
    )
    with pytest.raises(ValueError, match="duplicate directed edge"):
        build_explorer_index(tmp_path / "dup.sqlite", run_dir=str(dup_dir))

    loop_dir = _write_published_run(
        tmp_path / "loop",
        nodes=[{"paper_id": "a", "title": "A", "year": 2000, "metadata_quality_flags": []}],
        edges=[{"citing_paper_id": "a", "cited_paper_id": "a"}],
    )
    with pytest.raises(ValueError, match="self-loop"):
        build_explorer_index(tmp_path / "loop.sqlite", run_dir=str(loop_dir))


def test_bounded_limits_and_truncation_metadata(tmp_path):
    # Create a hub with 12 incoming and 8 outgoing neighbors
    nodes = [{"paper_id": "hub", "title": "Hub Paper", "year": 2005, "metadata_quality_flags": []}]
    edges = []
    for i in range(12):
        pid = f"in-{i:02d}"
        nodes.append({"paper_id": pid, "title": f"Citing {i}", "year": 2010, "metadata_quality_flags": []})
        edges.append({"citing_paper_id": pid, "cited_paper_id": "hub"})
    for j in range(8):
        pid = f"out-{j:02d}"
        nodes.append({"paper_id": pid, "title": f"Cited {j}", "year": 1995, "metadata_quality_flags": []})
        edges.append({"citing_paper_id": "hub", "cited_paper_id": pid})

    run_dir = _write_published_run(tmp_path, nodes=nodes, edges=edges)
    idx_path = tmp_path / "hub.sqlite"
    build_explorer_index(idx_path, run_dir=str(run_dir))

    store = GraphExplorerStore(idx_path)
    try:
        nb = store.neighborhood({"paper_id": "hub", "max_nodes": "7", "max_edges": "6"})
        assert len(nb["nodes"]) == 7
        assert len(nb["edges"]) == 6
        assert nb["truncated"] is True
        assert nb["total_incoming_neighbors"] == 12
        assert nb["total_outgoing_neighbors"] == 8
        assert nb["loaded_incoming_neighbors"] + nb["loaded_outgoing_neighbors"] == 6

        for bad_params in (
            {"paper_id": "hub", "depth": "3"},
            {"paper_id": "hub", "depth": "0"},
            {"paper_id": "hub", "max_nodes": "101"},
            {"paper_id": "hub", "max_edges": "201"},
            {"paper_id": "hub", "direction": "sideways"},
        ):
            with pytest.raises(ValueError):
                store.neighborhood(bad_params)
    finally:
        store.close()


def test_cli_build_and_check_and_http_endpoints(tmp_path):
    run_dir = _write_published_run(tmp_path)
    idx_path = tmp_path / "cli.sqlite"
    assert explorer_main(["--run-dir", str(run_dir), "--output", str(idx_path)]) == 0
    assert explorer_main(["--check", str(idx_path)]) == 0

    graph_store = GraphExplorerStore(idx_path)
    report_store = RepositoryReportStore()
    server = make_server(report_store, port=0, graph_store=graph_store)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    try:
        # Multi-view shell & static assets
        for route in ("/", "/overview", "/influence", "/explorer", "/evolution"):
            with urlopen(base + route) as resp:
                assert resp.status == 200
                assert "Citation Atlas" in resp.read().decode("utf-8")

        with urlopen(base + "/static/styles.css") as resp:
            assert resp.status == 200
            assert "--accent:" in resp.read().decode("utf-8")
        with urlopen(base + "/static/graph-explorer.js") as resp:
            assert resp.status == 200
            assert "CitationGraphExplorer" in resp.read().decode("utf-8")

        # Path traversal must be rejected
        with pytest.raises(HTTPError) as err:
            urlopen(base + "/static/../dashboard.py")
        assert err.value.code == 404

        # Influence comparison endpoint
        with urlopen(base + "/api/influence/comparison") as resp:
            comp = json.load(resp)
            assert comp["scope"] == "reported_top_k_union"
            assert len(comp["papers"]) >= 20
            assert "overlap" in comp

        # Graph Explorer APIs
        with urlopen(base + "/api/graph/meta") as resp:
            gmeta = json.load(resp)
            assert gmeta["available"] is True
            assert gmeta["node_count"] == 7
        with urlopen(base + "/api/graph/overview") as resp:
            gov = json.load(resp)
            assert gov["edge_count"] == 6
        with urlopen(base + "/api/graph/search?query=Foundational") as resp:
            gs = json.load(resp)
            assert gs["papers"][0]["paper_id"] == "p-center"
        with urlopen(base + "/api/graph/paper?paper_id=p-center") as resp:
            gp = json.load(resp)
            assert gp["paper"]["in_degree"] == 3
        with urlopen(base + "/api/graph/neighborhood?paper_id=p-center&depth=1") as resp:
            gn = json.load(resp)
            assert gn["selected_paper_id"] == "p-center"
            assert len(gn["edges"]) == 5

        with pytest.raises(HTTPError) as not_found:
            urlopen(base + "/api/graph/paper?paper_id=missing-id")
        assert not_found.value.code == 404

        with pytest.raises(HTTPError) as bad_req:
            urlopen(base + "/api/graph/neighborhood?paper_id=p-center&depth=5")
        assert bad_req.value.code == 400
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_build_with_parquet_analytics_and_exported_json_sidecar(tmp_path):
    run_dir = _write_published_run(tmp_path)
    metrics_json_dir = tmp_path / "analytics" / "runs" / "ga-run-json-1" / "paper_metrics_json"
    metrics_json_dir.mkdir(parents=True)
    (metrics_json_dir / "part-00000.json").write_text(
        json.dumps({"paper_id": "p-center", "pagerank": 0.42}) + "\n",
        encoding="utf-8",
    )
    latest_path = tmp_path / "analytics" / "latest.json"
    latest_path.write_text(
        json.dumps(
            {
                "run_id": "ga-run-json-1",
                "source_run_id": run_dir.name.replace("run_id=", ""),
                "status": "SUCCESS",
                "output_format": "parquet",
                "pagerank_convergence_status": "CONVERGED",
                "paper_metrics_path": "../runs/ga-run-json-1/paper_metrics",
                "paper_metrics_json_path": "runs/ga-run-json-1/paper_metrics_json",
            }
        ),
        encoding="utf-8",
    )
    idx_path = tmp_path / "explorer_parquet_sidecar.sqlite"
    summary = build_explorer_index(
        idx_path,
        run_dir=str(run_dir),
        analytics_latest=str(latest_path),
    )
    assert summary["analytics_run_id"] == "ga-run-json-1"
    store = GraphExplorerStore(idx_path)
    try:
        paper = store.paper({"paper_id": "p-center"})
        assert paper["paper"]["pagerank"] == pytest.approx(0.42)
    finally:
        store.close()

        graph_store.close()


def test_http_unattached_graph_explorer_returns_honest_503():
    server = make_server(RepositoryReportStore(), port=0, graph_store=None)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    try:
        with urlopen(base + "/api/graph/meta") as resp:
            gmeta = json.load(resp)
            assert gmeta["available"] is False
            assert gmeta["node_count"] == 3079007
            assert gmeta["edge_count"] == 25166994
        with pytest.raises(HTTPError) as unavail:
            urlopen(base + "/api/graph/neighborhood?paper_id=any")
        assert unavail.value.code == 503
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_build_with_parquet_analytics_and_exported_json_sidecar(tmp_path):
    run_dir = _write_published_run(tmp_path)
    metrics_json_dir = tmp_path / "analytics" / "runs" / "ga-run-json-1" / "paper_metrics_json"
    metrics_json_dir.mkdir(parents=True)
    (metrics_json_dir / "part-00000.json").write_text(
        json.dumps({"paper_id": "p-center", "pagerank": 0.42}) + "\n",
        encoding="utf-8",
    )
    latest_path = tmp_path / "analytics" / "latest.json"
    latest_path.write_text(
        json.dumps(
            {
                "run_id": "ga-run-json-1",
                "source_run_id": run_dir.name.replace("run_id=", ""),
                "status": "SUCCESS",
                "output_format": "parquet",
                "pagerank_convergence_status": "CONVERGED",
                "paper_metrics_path": "../runs/ga-run-json-1/paper_metrics",
                "paper_metrics_json_path": "runs/ga-run-json-1/paper_metrics_json",
            }
        ),
        encoding="utf-8",
    )
    idx_path = tmp_path / "explorer_parquet_sidecar.sqlite"
    summary = build_explorer_index(
        idx_path,
        run_dir=str(run_dir),
        analytics_latest=str(latest_path),
    )
    assert summary["analytics_run_id"] == "ga-run-json-1"
    store = GraphExplorerStore(idx_path)
    try:
        paper = store.paper({"paper_id": "p-center"})
        assert paper["paper"]["pagerank"] == pytest.approx(0.42)
    finally:
        store.close()

