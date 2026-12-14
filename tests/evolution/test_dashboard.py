"""Kiểm thử không phụ thuộc Spark cho kiểm tra sẵn sàng, lọc theo phạm vi và HTTP API của dashboard."""

import hashlib
import json
import threading
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

from scripts.evolution.dashboard import EvolutionDataStore, main, make_server
from scripts.evolution.handoff import normalize_path, resolve_path


@pytest.fixture
def handoff(tmp_path):
    yearly = []
    for year in (2000, 2001):
        for kind, value, count, mean in (("all", "", 3, 40), ("topic", "AI", 1, 2), ("term", "neural network", 1, 2)):
            yearly.append(dict(year=year, scope_kind=kind, scope_value=value, paper_count=count,
                               text_paper_count=count, abstract_present_count=0, in_degree_mean=mean))
    top = []
    for year, paper, score in ((2000, "global", 40), (2001, "global-new", 50)):
        for metric in ("pagerank", "in_degree", "n_citation_source", "year_in_degree_pct"):
            for kind, scope, pid, val in (("all", "", paper, score), ("topic", "AI", f"ai-{year}", 2),
                                          ("term", "neural network", f"ai-{year}", 2)):
                top.append(dict(year=year, paper_id=pid, title="neural network" if kind != "all" else "Global",
                                scope_kind=kind, scope_value=scope, ranking_metric=metric, rank_in_scope=1,
                                in_degree=val, out_degree=0, pagerank=float(val), year_in_degree_pct=1.0,
                                n_citation_source=None if kind != "all" else val))
    bundle = dict(schema_version="1.0.0", yearly_metrics=yearly, top_papers=top,
                  term_summary=[dict(term="neural network", trend_group="rising", first_observed_year=2000, slope=.1)],
                  term_yearly_trends=[dict(year=y, scope_kind="term", scope_value="neural network", paper_freq=1,
                                          year_text_paper_count=3, relative_freq=1 / 3) for y in (2000, 2001)],
                  topic_yearly_trends=[dict(year=y, scope_kind="topic", scope_value="AI", paper_freq=1,
                                           year_text_paper_count=3, relative_freq=1 / 3) for y in (2000, 2001)],
                  data_coverage={"paper_count": 6, "valid_year_count": 6})
    bundle_path = tmp_path / "dashboard_bundle.json"
    raw = json.dumps(bundle).encode()
    bundle_path.write_bytes(raw)
    outputs = {"dashboard_bundle": str(bundle_path)}
    counts = {}
    for name, values in bundle.items():
        if isinstance(values, list):
            (tmp_path / name).mkdir()
            outputs[name] = str(tmp_path / name)
            counts[name] = len(values)
    for name in ("data_coverage", "excluded_summary"):
        (tmp_path / (name + ".json")).write_text("{}")
        outputs[name] = str(tmp_path / (name + ".json"))
    manifest = dict(schema_version="1.0.0", status="SUCCESS", run_id="evo", graph_run_id="graph-A",
                    analytics_run_id="analytics-A", pagerank_convergence_status="CONVERGED", synthetic=True,
                    parameters={"top_k_papers": 1}, outputs=outputs, counts=counts,
                    year_min=2000, year_max=2001, bundle_sha256=hashlib.sha256(raw).hexdigest(),
                    warnings=[], input_datasets={"nodes_path": "canonical", "metrics_path": "ga01"})
    manifest_path = tmp_path / "evolution_manifest.json"
    manifest_path.write_text(json.dumps(manifest))
    return manifest_path, manifest, bundle


def test_scoped_chart_counts_and_top_papers_are_consistent(handoff):
    store = EvolutionDataStore(str(handoff[0]))
    assert store.overview({})["kpis"]["paper_count"] == 6
    params = {"topic": "AI", "year_min": "2000", "year_max": "2000"}
    result = store.overview(params)
    assert result["kpis"]["paper_count"] == 1
    assert result["yearly_metrics"][0]["in_degree_mean"] == 2
    assert result["trends"][0]["relative_freq"] == pytest.approx(1 / 3)
    assert store.papers({**params, "sort_by": "in_degree"})["papers"][0]["paper_id"] == "ai-2000"


def test_year_range_top_k_and_provenance(handoff):
    store = EvolutionDataStore(str(handoff[0]))
    row = store.papers({"sort_by": "in_degree"})["papers"][0]
    assert row["paper_id"] == "global-new"
    assert row["analytics_run_id"] == "analytics-A" and row["graph_run_id"] == "graph-A"


def test_null_citation_is_preserved_and_search_scope_is_explicit(handoff):
    store = EvolutionDataStore(str(handoff[0]))
    result = store.papers({"term": "neural network", "query": "NEURAL"})
    assert result["papers"][0]["n_citation_source"] is None
    assert result["search_scope"] == "representative_papers"
    assert store.papers({"query": "nonexistent"})["papers"] == []


@pytest.mark.parametrize("params", [
    {"topic": "AI", "term": "neural network"}, {"topic": "missing"}, {"term": "missing"},
    {"year_min": "1999"}, {"year_min": "2001", "year_max": "2000"}, {"year_min": "bad"},
])
def test_invalid_filters_are_rejected(handoff, params):
    with pytest.raises(ValueError):
        EvolutionDataStore(str(handoff[0])).overview(params)


def test_invalid_sort_limit_and_group(handoff):
    store = EvolutionDataStore(str(handoff[0]))
    for params in ({"sort_by": "title"}, {"limit": "2"}, {"limit": "0"}):
        with pytest.raises(ValueError):
            store.papers(params)
    with pytest.raises(ValueError):
        store.overview({"trend_group": "unknown"})
    assert store.overview({"trend_group": "declining"})["trends"] == []


def test_readiness_checks_checksum_artifacts_and_version(handoff):
    path, manifest, _ = handoff
    assert main(["--manifest", str(path), "--check"]) == 0
    manifest["schema_version"] = "2.0.0"
    path.write_text(json.dumps(manifest))
    assert main(["--manifest", str(path), "--check"]) == 1
    manifest["schema_version"] = "1.0.0"
    path.write_text(json.dumps(manifest))
    with open(manifest["outputs"]["dashboard_bundle"], "ab") as target:
        target.write(b" ")
    with pytest.raises(ValueError, match="SHA-256"):
        EvolutionDataStore(str(path))


def test_latest_pointer_pins_run(handoff, tmp_path):
    pointer = tmp_path / "latest.json"
    payload = dict(schema_version="1.0.0", status="SUCCESS", run_id="evo", manifest_path=handoff[0].name)
    pointer.write_text(json.dumps(payload))
    assert EvolutionDataStore.from_latest(str(pointer)).manifest["run_id"] == "evo"
    payload["run_id"] = "wrong"
    pointer.write_text(json.dumps(payload))
    with pytest.raises(ValueError, match="run_id"):
        EvolutionDataStore.from_latest(str(pointer))


def test_file_uri_and_hdfs_relative_path_resolution(tmp_path):
    assert normalize_path(tmp_path.as_uri()) == str(tmp_path)
    assert resolve_path("hdfs://nn:8020/runs/a/manifest.json", "table") == "hdfs://nn:8020/runs/a/table"
    assert resolve_path("hdfs://nn:8020/runs/a/manifest.json", "/canonical/nodes") == "hdfs://nn:8020/canonical/nodes"


def test_http_ui_and_invalid_combination(handoff):
    server = make_server(EvolutionDataStore(str(handoff[0])), port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    try:
        with urlopen(base + "/") as response:
            assert "Citation Atlas" in response.read().decode()
        with urlopen(base + "/api/overview?topic=AI&year_min=2000&year_max=2000") as response:
            assert json.load(response)["kpis"]["paper_count"] == 1
        with urlopen(base + "/api/meta") as response:
            assert json.load(response)["metric_source"]["metrics_path"] == "ga01"
        with pytest.raises(HTTPError) as error:
            urlopen(base + "/api/overview?topic=AI&term=neural+network")
        assert error.value.code == 400
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_demo_pointer_check_loads_evolution_and_graph_index(handoff, tmp_path, capsys):
    from scripts.evolution.dashboard import main as dashboard_main
    from scripts.graph.explorer_index import build_explorer_index

    graph_run = tmp_path / "runs" / "run_id=graph-run-1"
    (graph_run / "manifest").mkdir(parents=True)
    (graph_run / "nodes").mkdir()
    (graph_run / "edges" / "internal").mkdir(parents=True)
    (graph_run / "nodes" / "part-00000.json").write_text(
        json.dumps({"paper_id": "p1", "title": "Alpha", "year": 2020}) + "\n",
        encoding="utf-8",
    )
    (graph_run / "edges" / "internal" / "part-00000.json").write_text("", encoding="utf-8")
    (graph_run / "manifest" / "graph_manifest.json").write_text(
        json.dumps(
            {
                "schema_version": "1.0.0",
                "graph_contract_version": "1.0.0",
                "data_contract_version": "1.0.0",
                "run_id": "graph-run-1",
                "validation_status": "SUCCESS",
                "reference_direction_status": "RESOLVED",
                "reference_direction_convention": "citing_paper_id -> cited_paper_id",
                "counts": {"node_count": 1, "published_edge_count": 0},
                "outputs": {"nodes_path": "nodes", "edges_path": "edges/internal"},
            }
        ),
        encoding="utf-8",
    )
    idx_path = tmp_path / "explorer_index.sqlite"
    build_explorer_index(idx_path, run_dir=str(graph_run))

    demo_pointer = tmp_path / "latest_demo.json"
    demo_pointer.write_text(
        json.dumps({"evolution_manifest": str(handoff[0]), "graph_index": str(idx_path)}),
        encoding="utf-8",
    )
    assert dashboard_main(["--check", "--demo-pointer", str(demo_pointer)]) == 0
    out = capsys.readouterr().out
    assert "graph_index=graph-run-1" in out

