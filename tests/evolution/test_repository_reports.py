"""Kiểm thử chế độ dashboard đọc báo cáo từ Git: chỉ dùng bằng chứng đã commit và giữ nguyên phạm vi thống kê."""

import json
import subprocess
import threading
from urllib.request import urlopen

import pytest

from scripts.evolution.dashboard import main, make_server
from scripts.evolution.repository_reports import REPORT_PATHS, RepositoryReportStore, histogram_bins, parse_rankings


def commit(root):
    subprocess.run(["git", "add", "reports"], cwd=root, check=True, capture_output=True)
    subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                    "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", "commit", "-qm", "fixture"],
                   cwd=root, check=True, capture_output=True)


@pytest.fixture
def repository(tmp_path):
    subprocess.run(["git", "init", "-q", "-b", "fixture-tests", str(tmp_path)], check=True, capture_output=True)
    counts = dict(node_count=3, edge_count=2, isolated_count=0, isolated_ratio=0,
                  sum_in_degree=2, sum_out_degree=2)
    distributions = {}
    for metric in ("in_degree", "out_degree", "total_degree"):
        histogram = ([{"degree": 1, "paper_count": 2}, {"degree": 2, "paper_count": 1}] if metric == "total_degree"
                     else [{"degree": 0, "paper_count": 1}, {"degree": 1, "paper_count": 2}])
        total = 4 if metric == "total_degree" else 2
        distributions[metric] = {"histogram": histogram, "summary": {"sum": total, "min": histogram[0]["degree"],
            "max": histogram[-1]["degree"], "mean": total / 3, "p50": 1, "p90": histogram[-1]["degree"], "p99": histogram[-1]["degree"]}}
    degree = dict(counts=counts, invariants={"sum_in_degree_matches_edges": True}, distributions=distributions)
    rankings = "- **Run ID:** `fixture-analytics`\n\n"
    rankings += "- `n_citation_source` vs `in_degree` (over 3 papers): **0.5**\n"
    rankings += "- `in_degree` vs `pagerank` (over 3 papers): **-0.25**\n"
    rankings += "- `n_citation_source` vs `pagerank` (over 3 papers): **0.0**\n"
    rows = {
        "a": "a | 2000 | 10 | 0 | 0.2 | Alpha",
        "b": "b | 2001 | 0 | 1 | 0.3 | Beta",
        "c": "c | 2002 | None | 1 | 0.5 | Gamma",
    }
    for metric, ids in (("n_citation_source", ["a", "b"]), ("in_degree", ["b", "c"]), ("pagerank", ["c", "b"])):
        rankings += f"\n## Top 2 by `{metric}`\n\n| # | paper_id | year | n_citation_source | in_degree | pagerank | title |\n|---|---|---|---|---|---|---|\n"
        rankings += "\n".join(f"| {index} | {rows[paper]} |" for index, paper in enumerate(ids, 1)) + "\n"
    execution = "- **Run ID:** `fixture-analytics`\n- Parameters: `max_iter=10`\n- Iterations: **10**\n- Convergence: **NOT_CONVERGED**\n"
    graph = {"run_id": "fixture-graph", "counts": {"node_count": 3, "published_edge_count": 2}}
    for relative, content in zip(REPORT_PATHS, (json.dumps(degree), rankings, execution, json.dumps(graph))):
        target = tmp_path / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)
    commit(tmp_path)
    return tmp_path


def test_real_committed_reports_load_with_original_status():
    store = RepositoryReportStore()
    assert store.overview({})["counts"]["node_count"] == 3079007
    assert store.overview({})["counts"]["edge_count"] == 25166994
    assert store.meta()["pagerank_convergence_status"] in {"CONVERGED", "NOT_CONVERGED"}
    assert store.meta()["graph_link_verified"] is False
    assert store.meta()["synthetic"] is False
    assert all(len(rows) == 20 for rows in store.rankings.values())


def test_working_tree_converged_stage_c_reports_parse_cleanly(tmp_path):
    """Xác minh bộ reports/analytics/ hiện hành trong working tree phân tích đúng trạng thái CONVERGED (iter 50)."""
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[2]
    subprocess.run(["git", "init", "-q", "-b", "converged-check", str(tmp_path)], check=True, capture_output=True)
    for relative in REPORT_PATHS:
        src = repo_root / relative
        dst = tmp_path / relative
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(src.read_bytes())
    commit(tmp_path)

    store = RepositoryReportStore(tmp_path)
    meta = store.meta()
    assert store.overview({})["counts"]["node_count"] == 3079007
    assert store.overview({})["counts"]["edge_count"] == 25166994
    assert meta["pagerank_convergence_status"] == "CONVERGED"
    assert meta["iterations"] == 50
    assert meta["max_iter"] == 100
    assert meta["analytics_code_revision"] == "bac12cc9ec48a8afde5ea86bb4d84674fc2e701d"
    assert meta["analytics_run_id"] == "20261210T061206Z-bac12cc9ec48-4728fa80-bb7a-493b-a6d4-8ed88761ad5e"
    assert not any("NOT_CONVERGED" in w for w in meta["warnings"])
    assert all(len(rows) == 20 for rows in store.rankings.values())


def test_only_committed_reports_are_read(repository):
    (repository / REPORT_PATHS[0]).write_text("invalid working-tree edits")
    (repository / "graph-handoff.zip").write_text("this archive must never be opened")
    store = RepositoryReportStore(repository)
    assert store.overview({})["counts"]["node_count"] == 3
    assert [source["path"] for source in store.meta()["sources"]] == list(REPORT_PATHS)


def test_rankings_keep_membership_original_rank_null_and_zero(repository):
    store = RepositoryReportStore(repository)
    assert [r["paper_id"] for r in store.papers({"sort_by": "in_degree"})["papers"]] == ["b", "c"]
    assert [r["paper_id"] for r in store.papers({"sort_by": "n_citation_source"})["papers"]] == ["a", "b"]
    assert store.papers({"sort_by": "n_citation_source"})["papers"][1]["n_citation_source"] == 0
    assert store.papers({})["papers"][0]["n_citation_source"] is None
    result = store.papers({"query": "BETA", "year_min": "2001", "year_max": "2001"})
    assert result["papers"][0]["paper_id"] == "b"
    assert result["papers"][0]["rank_in_report"] == 2
    assert result["search_scope"] == "selected_reported_top_k"
    assert store.papers({"sort_by": "in_degree", "query": "Alpha"})["papers"] == []


def test_binning_keeps_zero_boundaries_and_all_counts():
    original = [{"degree": value, "paper_count": count} for value, count in ((0, 10), (1, 4), (2, 3), (3, 2), (4, 1), (8, 2))]
    bins = histogram_bins(original)
    assert [(row["degree_min"], row["degree_max"]) for row in bins] == [(0, 0), (1, 1), (2, 3), (4, 7), (8, 8)]
    assert [row["paper_count"] for row in bins] == [10, 4, 5, 1, 2]
    assert sum(row["paper_count"] for row in bins) == sum(row["paper_count"] for row in original)


def test_unsupported_slices_cannot_be_presented_as_corpus_statistics(repository):
    store = RepositoryReportStore(repository)
    for params in ({"year_min": "2000"}, {"topic": "AI"}, {"degree_metric": "pagerank"}):
        with pytest.raises(ValueError):
            store.overview(params)
    for params in ({"sort_by": "year_in_degree_pct"}, {"topic": "AI"}, {"year_min": "2002", "year_max": "2000"}, {"limit": "3"}):
        with pytest.raises(ValueError):
            store.papers(params)


def test_committed_inconsistent_reports_fail_readiness(repository):
    graph = json.loads((repository / REPORT_PATHS[3]).read_text())
    graph["counts"]["node_count"] = 4
    (repository / REPORT_PATHS[3]).write_text(json.dumps(graph))
    commit(repository)
    with pytest.raises(ValueError, match="different node/edge counts"):
        RepositoryReportStore(repository)


def test_markdown_missing_columns_fails(repository):
    text = (repository / REPORT_PATHS[1]).read_text().replace("| paper_id |", "| wrong_key |")
    with pytest.raises(ValueError, match="columns"):
        parse_rankings(text)


def test_default_cli_and_custom_repository_readiness(repository, capsys):
    assert main(["--check"]) == 0
    assert "Ready:" in capsys.readouterr().out
    assert main(["--repo-root", str(repository), "--check"]) == 0
    assert "fixture-analytics" in capsys.readouterr().out


def test_report_http_page_and_api(repository):
    server = make_server(RepositoryReportStore(repository), port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_port}"
        with urlopen(base + "/") as response:
            page = response.read().decode()
            assert "Dữ liệu thật từ báo cáo Git" in page
            assert 'id="degreeMetric"' in page
            assert "yearly_metrics" not in page
        with urlopen(base + "/api/overview?degree_metric=total_degree") as response:
            assert sum(r["paper_count"] for r in json.load(response)["histogram"]) == 3
        with urlopen(base + "/api/papers?sort_by=pagerank&year_min=2001&year_max=2001") as response:
            assert json.load(response)["papers"][0]["paper_id"] == "b"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
