"""Unit tests for the streaming full-graph visualization pipeline (`scripts/graph/full_graph_viz.py`)."""

from __future__ import annotations

import json
import struct
from pathlib import Path

import pytest

np = pytest.importorskip("numpy")

from scripts.graph.full_graph_viz import (
    build_full_graph_visualization,
    classify_paper_domain,
    compute_exact_pagerank,
    write_png_rgb,
)


def _write_canonical_fixture(
    root: Path,
    papers: list[dict],
    edges: list[dict],
    *,
    status: str = "SUCCESS",
    direction: str = "citing_paper_id -> cited_paper_id",
    override_counts: tuple[int, int] | None = None,
) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    papers_path = root / "papers_clean.jsonl"
    edges_path = root / "citation_edges_internal.jsonl"
    papers_path.write_text(
        "".join(json.dumps(row) + "\n" for row in papers),
        encoding="utf-8",
    )
    edges_path.write_text(
        "".join(json.dumps(row) + "\n" for row in edges),
        encoding="utf-8",
    )
    n_cnt, e_cnt = override_counts if override_counts else (len(papers), len(edges))
    manifest = {
        "dataset_name": "DBLP-Synthetic",
        "dataset_version": "test",
        "processing_status": status,
        "reference_direction_status": "RESOLVED",
        "reference_direction_convention": direction,
        "output_files": [
            {"filename": "papers_clean.jsonl", "record_count": n_cnt},
            {"filename": "citation_edges_internal.jsonl", "record_count": e_cnt},
        ],
    }
    (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return root


def _sample_graph() -> tuple[list[dict], list[dict]]:
    papers = [
        {
            "paper_id": "00000000-0000-0000-0000-000000000001",
            "title": "Deep Neural Networks for Representation Learning",
            "authors": ["Alice"],
            "venue": "international conference on machine learning",
            "year": 2012,
            "n_citation_source": 500,
        },
        {
            "paper_id": "00000000-0000-0000-0000-000000000002",
            "title": "Object Detection and Image Segmentation",
            "authors": ["Bob"],
            "venue": "computer vision and pattern recognition",
            "year": 2014,
            "n_citation_source": 300,
        },
        {
            "paper_id": "00000000-0000-0000-0000-000000000003",
            "title": "Distributed Consensus in Cloud Storage Systems",
            "authors": ["Carol"],
            "venue": "symposium on operating systems principles",
            "year": 2010,
            "n_citation_source": 400,
        },
        {
            "paper_id": "00000000-0000-0000-0000-000000000004",
            "title": "Generic Study With No Keywords",
            "authors": ["Dan"],
            "venue": "",
            "year": 2016,
            "n_citation_source": 10,
        },
        {
            "paper_id": "00000000-0000-0000-0000-000000000005",
            "title": "Isolated Landmark Note",
            "authors": ["Eve"],
            "venue": "",
            "year": 2015,
            "n_citation_source": 0,
        },
    ]
    edges = [
        {
            "citing_paper_id": "00000000-0000-0000-0000-000000000002",
            "cited_paper_id": "00000000-0000-0000-0000-000000000001",
        },
        {
            "citing_paper_id": "00000000-0000-0000-0000-000000000004",
            "cited_paper_id": "00000000-0000-0000-0000-000000000001",
        },
        {
            "citing_paper_id": "00000000-0000-0000-0000-000000000004",
            "cited_paper_id": "00000000-0000-0000-0000-000000000002",
        },
        {
            "citing_paper_id": "00000000-0000-0000-0000-000000000001",
            "cited_paper_id": "00000000-0000-0000-0000-000000000003",
        },
    ]
    return papers, edges


def test_build_full_graph_visualization_end_to_end(tmp_path: Path) -> None:
    papers, edges = _sample_graph()
    in_dir = _write_canonical_fixture(tmp_path / "in", papers, edges)
    out_dir = tmp_path / "out"

    atlas = build_full_graph_visualization(
        in_dir,
        out_dir,
        canvas_size=256,
        pagerank_iters=30,
        relax_iters=3,
        top_hubs_limit=5,
        verbose=False,
    )

    assert atlas["summary"]["node_count"] == 5
    assert atlas["summary"]["edge_count"] == 4
    assert atlas["summary"]["isolated_nodes"] == 1
    assert atlas["summary"]["dangling_out_nodes"] == 2
    assert atlas["summary"]["pagerank"]["rank_sum"] == pytest.approx(1.0, abs=1e-6)
    assert sum(sum(row) for row in atlas["domain_matrix"]) == 4
    assert sum(sum(row) for row in atlas["periods"]["flows"]) == 4

    # Paper 4 had no keywords, so it should inherit a domain from its cited neighbors (1 & 2)
    hub_by_id = {h["paper_id"]: h for h in atlas["hubs"]}
    assert hub_by_id["00000000-0000-0000-0000-000000000004"]["domain"] in (0, 1)
    # Paper 3 is cited by paper 1 (which is cited by 2 & 4) -> paper 3 should have highest PageRank
    assert atlas["hubs"][0]["paper_id"] == "00000000-0000-0000-0000-000000000003"
    assert len(atlas["backbone_edges"]) == 4

    # Verify all generated PNGs have valid PNG signatures and 256x256 dimensions
    for name in (
        "constellation_full.png",
        "constellation_edges.png",
        "constellation_nodes.png",
        "temporal_galaxy_full.png",
        "temporal_galaxy_edges.png",
        "temporal_galaxy_nodes.png",
    ):
        raw = (out_dir / name).read_bytes()
        assert raw[:8] == b"\x89PNG\r\n\x1a\n"
        w, h = struct.unpack(">II", raw[16:24])
        assert (w, h) == (256, 256)

    assert (out_dir / "atlas_data.json").is_file()
    assert (out_dir / "atlas_data.js").is_file()
    assert (out_dir / "index.html").is_file()


def test_fail_closed_on_dangling_edge_or_self_loop(tmp_path: Path) -> None:
    papers, _ = _sample_graph()
    # Self-loop must fail closed
    bad_self = _write_canonical_fixture(
        tmp_path / "self",
        papers,
        [{"citing_paper_id": papers[0]["paper_id"], "cited_paper_id": papers[0]["paper_id"]}],
    )
    with pytest.raises(ValueError, match="Self-loop"):
        build_full_graph_visualization(bad_self, tmp_path / "out_self", canvas_size=256, verbose=False)

    # Dangling target must fail closed
    bad_dangling = _write_canonical_fixture(
        tmp_path / "dangling",
        papers,
        [{"citing_paper_id": papers[0]["paper_id"], "cited_paper_id": "non-existent-id"}],
    )
    with pytest.raises(ValueError, match="Dangling"):
        build_full_graph_visualization(bad_dangling, tmp_path / "out_dangling", canvas_size=256, verbose=False)

    # Wrong reference direction must fail closed
    bad_dir = _write_canonical_fixture(
        tmp_path / "dir",
        papers,
        [],
        direction="cited_paper_id -> citing_paper_id",
    )
    with pytest.raises(ValueError, match="reference_direction_convention"):
        build_full_graph_visualization(bad_dir, tmp_path / "out_dir", canvas_size=256, verbose=False)


def test_pagerank_conserves_mass_with_dangling_nodes() -> None:
    src = np.array([0, 1, 2], dtype=np.uint32)
    dst = np.array([1, 2, 0], dtype=np.uint32)
    out_deg = np.array([1, 1, 1, 0], dtype=np.int32)  # node 3 is isolated/dangling
    pr, iters, l1_diff, converged = compute_exact_pagerank(4, src, dst, out_deg, max_iter=50, tol=1e-9)
    assert converged
    assert iters >= 1
    assert l1_diff < 1e-9
    assert float(pr.sum()) == pytest.approx(1.0, abs=1e-9)
    assert pr[0] == pytest.approx(pr[1], abs=1e-7)
    assert pr[0] > pr[3]


def test_domain_classifier_and_png_writer(tmp_path: Path) -> None:
    assert classify_paper_domain("international conference on machine learning", "") == 0
    assert classify_paper_domain("european conference on computer vision", "") == 1
    assert classify_paper_domain("", "A survey of differential privacy and encryption") == 6

    img = np.zeros((32, 48, 3), dtype=np.uint8)
    img[:, :, 1] = 200
    out_png = tmp_path / "sample.png"
    write_png_rgb(out_png, img)
    raw = out_png.read_bytes()
    assert raw[:8] == b"\x89PNG\r\n\x1a\n"
    assert struct.unpack(">II", raw[16:24]) == (48, 32)
