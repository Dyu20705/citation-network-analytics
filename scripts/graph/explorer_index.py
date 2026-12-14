"""Offline SQLite index builder and read-only bounded query store for Citation Graph Explorer.

Consumes a validated, published Spark graph run (Graph Contract 1.0.0) in streaming mode,
verifies node/edge counts and citation direction (`citing_paper_id -> cited_paper_id`), computes
full-graph publication-period citation flows, and serves bounded neighborhood queries without
ever loading the full graph into memory or running Spark per HTTP request.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sqlite3
import sys
import threading
from collections import Counter
from contextlib import closing
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

from scripts.evolution.handoff import normalize_path, read_json, resolve_path
from scripts.graph.preview import local_path, part_records, read_manifest
from scripts.graph.run_manager import EXPECTED_REFERENCE_DIRECTION, PUBLISHABLE_STATUSES

INDEX_SCHEMA_VERSION = "1.0.0"
EXPECTED_GRAPH_CONTRACT_VERSION = "1.0.0"
EXPECTED_DATA_CONTRACT_VERSION = "1.0.0"

PERIOD_LIMITS = (1969, 1979, 1989, 1994, 1999, 2004, 2009, 2014, 2019)
PERIODS = (
    "<=1969",
    "1970-79",
    "1980-89",
    "1990-94",
    "1995-99",
    "2000-04",
    "2005-09",
    "2010-14",
    "2015-19",
    ">=2020",
    "Unknown year",
)

DEFAULT_DEPTH = 1
MAX_DEPTH = 2
DEFAULT_MAX_NODES = 50
MAX_NODES_LIMIT = 100
DEFAULT_MAX_EDGES = 100
MAX_EDGES_LIMIT = 200
DEFAULT_SEARCH_LIMIT = 20
MAX_SEARCH_LIMIT = 50
MAX_RESPONSE_BYTES = 512 * 1024

_FTS_TOKEN_RE = re.compile(r"[0-9A-Za-z_]+")


class PaperNotFoundError(LookupError):
    """Raised when a requested paper_id does not exist in the pinned graph index."""


def period_index_for_year(year: int | None) -> int:
    """Map publication year to the canonical 11-bucket index matching `scripts/graph/overview.py`."""
    if year is None:
        return len(PERIODS) - 1
    for idx, upper in enumerate(PERIOD_LIMITS):
        if year <= upper:
            return idx
    return len(PERIOD_LIMITS)


def _is_forbidden_run_location(path_str: str) -> bool:
    normalized = path_str.replace("\\", "/").lower()
    segments = [part for part in normalized.split("/") if part]
    return "_staging" in segments or "failed" in segments


def _resolve_manifest_and_base(
    *,
    run_dir: str | None = None,
    graph_manifest: str | None = None,
) -> tuple[dict[str, Any], str, str, str]:
    """Load and return (manifest_dict, manifest_location, run_base_dir, manifest_sha256)."""
    if bool(run_dir) == bool(graph_manifest):
        raise ValueError("Provide exactly one of run_dir or graph_manifest")
    if run_dir:
        base = run_dir.rstrip("/\\")
        if _is_forbidden_run_location(base):
            raise ValueError("Refusing to index unpublishable _staging or failed run directory")
        manifest_loc = f"{base}/manifest/graph_manifest.json"
        manifest = read_manifest(base)
        raw = json.dumps(manifest, sort_keys=True).encode("utf-8")
        if not base.startswith("hdfs://"):
            raw = local_path(manifest_loc).read_bytes()
        return manifest, manifest_loc, base, hashlib.sha256(raw).hexdigest()

    assert graph_manifest is not None
    if _is_forbidden_run_location(graph_manifest):
        raise ValueError("Refusing to index unpublishable _staging or failed graph manifest")
    norm_manifest = normalize_path(graph_manifest)
    if norm_manifest.startswith("hdfs://"):
        if norm_manifest.endswith("/manifest/graph_manifest.json"):
            base = norm_manifest[: -len("/manifest/graph_manifest.json")]
            manifest = read_manifest(base)
            raw = json.dumps(manifest, sort_keys=True).encode("utf-8")
            return manifest, norm_manifest, base, hashlib.sha256(raw).hexdigest()
        raise ValueError("HDFS graph_manifest must live under <run_dir>/manifest/graph_manifest.json")
    manifest_file = local_path(norm_manifest)
    raw = manifest_file.read_bytes()
    manifest = json.loads(raw.decode("utf-8"))
    parent = manifest_file.parent
    base_dir = parent.parent if parent.name == "manifest" else parent
    return manifest, str(manifest_file), str(base_dir), hashlib.sha256(raw).hexdigest()


def _resolve_graph_dataset_path(run_base: str, declared_path: str, fallback_rel: str) -> str:
    """Resolve nodes/edges path from manifest; fall back to run_base/<rel> for portable handoffs."""
    if not declared_path:
        raise ValueError(f"Manifest is missing declared output path for {fallback_rel}")
    if declared_path.startswith("hdfs://"):
        if run_base.startswith("hdfs://"):
            return declared_path
        candidate = local_path(run_base) / fallback_rel
        if candidate.exists():
            return str(candidate)
        return declared_path
    if not urlparse(declared_path).scheme and not re.match(r"^[A-Za-z]:[\\/]", declared_path) and not declared_path.startswith("/"):
        return resolve_path(f"{run_base}/graph_manifest.json", declared_path)
    if not run_base.startswith("hdfs://"):
        resolved_local = local_path(declared_path)
        if resolved_local.exists():
            return str(resolved_local)
        fallback_local = local_path(run_base) / fallback_rel
        if fallback_local.exists():
            return str(fallback_local)
    return declared_path


def validate_publishable_graph_manifest(manifest: dict[str, Any]) -> None:
    """Validate that a graph manifest represents an immutable, publishable Graph Contract 1.0.0 run."""
    if not isinstance(manifest, dict):
        raise ValueError("Graph manifest must be a JSON object")
    status = manifest.get("validation_status")
    if status not in PUBLISHABLE_STATUSES:
        raise ValueError(f"Graph run validation_status is not publishable: {status!r}")
    if manifest.get("graph_contract_version") != EXPECTED_GRAPH_CONTRACT_VERSION:
        raise ValueError(f"Unsupported graph_contract_version: {manifest.get('graph_contract_version')!r}")
    if manifest.get("data_contract_version") != EXPECTED_DATA_CONTRACT_VERSION:
        raise ValueError(f"Unsupported data_contract_version: {manifest.get('data_contract_version')!r}")
    if manifest.get("reference_direction_status") != "RESOLVED":
        raise ValueError("Graph manifest reference_direction_status must be RESOLVED")
    if manifest.get("reference_direction_convention") != EXPECTED_REFERENCE_DIRECTION:
        raise ValueError(
            f"Unsupported reference_direction_convention: {manifest.get('reference_direction_convention')!r}"
        )
    if not manifest.get("run_id") or not isinstance(manifest["run_id"], str):
        raise ValueError("Graph manifest is missing run_id")
    counts = manifest.get("counts")
    if not isinstance(counts, dict):
        raise ValueError("Graph manifest is missing counts")
    for key in ("node_count", "published_edge_count"):
        if type(counts.get(key)) is not int or counts[key] < 0:
            raise ValueError(f"Graph manifest has invalid counts.{key}")
    outputs = manifest.get("outputs")
    if not isinstance(outputs, dict) or not outputs.get("nodes_path") or not outputs.get("edges_path"):
        raise ValueError("Graph manifest is missing outputs.nodes_path or outputs.edges_path")


def _iter_json_records(path: str):
    """Stream JSONL records from either a single JSONL file or a part-*.json directory (local or HDFS)."""
    if path.startswith("hdfs://"):
        yield from part_records(path)
        return
    p = local_path(path)
    if p.is_file():
        with p.open(encoding="utf-8") as stream:
            for line in stream:
                line = line.strip()
                if line:
                    yield json.loads(line)
        return
    if not p.is_dir():
        raise FileNotFoundError(f"Graph data path does not exist: {path}")
    parts = sorted(p.glob("part-*.json"))
    if not parts:
        raise FileNotFoundError(f"No part-*.json files found in {path}")
    for part in parts:
        with part.open(encoding="utf-8") as stream:
            for line in stream:
                line = line.strip()
                if line:
                    yield json.loads(line)


def _load_analytics_pointer(analytics_latest: str, expected_graph_run_id: str) -> dict[str, Any]:
    """Read and validate an optional GA-01 latest.json pointer matching `expected_graph_run_id`."""
    norm = normalize_path(analytics_latest)
    pointer = read_json(norm)
    if not isinstance(pointer, dict):
        raise ValueError("Analytics pointer must be a JSON object")
    if pointer.get("status") not in {"SUCCESS", "SUCCESS_WITH_WARNINGS"}:
        raise ValueError(f"Analytics run status is not publishable: {pointer.get('status')!r}")
    if pointer.get("source_run_id") != expected_graph_run_id:
        raise ValueError(
            f"Analytics source_run_id ({pointer.get('source_run_id')!r}) does not match graph run_id ({expected_graph_run_id!r})"
        )
    if not pointer.get("run_id"):
        raise ValueError("Analytics pointer is missing run_id")
    if not pointer.get("paper_metrics_path"):
        raise ValueError("Analytics pointer is missing paper_metrics_path")
    output_format = pointer.get("output_format", "json")
    if output_format == "json":
        raw_metrics_path = pointer["paper_metrics_path"]
        raw_comm_path = pointer.get("communities_path")
    elif pointer.get("paper_metrics_json_path"):
        raw_metrics_path = pointer["paper_metrics_json_path"]
        raw_comm_path = pointer.get("communities_json_path")
    else:
        raise ValueError(
            f"Offline SQLite builder supports JSONL paper_metrics (got output_format={output_format!r}); "
            "export JSONL metrics or omit --analytics-latest to index graph topology without PageRank."
        )
    metrics_path = resolve_path(norm, raw_metrics_path)
    communities_path = resolve_path(norm, raw_comm_path) if raw_comm_path else None
    return {
        "analytics_run_id": pointer["run_id"],
        "pagerank_convergence_status": pointer.get("pagerank_convergence_status", "UNKNOWN"),
        "metrics_path": metrics_path,
        "communities_path": communities_path,
    }


def _supports_fts5(conn: sqlite3.Connection) -> bool:
    try:
        conn.execute("CREATE VIRTUAL TABLE _fts_probe USING fts5(x)")
        conn.execute("DROP TABLE _fts_probe")
        return True
    except sqlite3.OperationalError:
        return False


def build_explorer_index(
    output_path: str | Path,
    *,
    run_dir: str | None = None,
    graph_manifest: str | None = None,
    analytics_latest: str | None = None,
    overwrite: bool = False,
    batch_size: int = 50000,
) -> dict[str, Any]:
    """Stream a validated published graph run into an immutable SQLite Graph Explorer index."""
    output = Path(output_path).resolve()
    if output.exists() and not overwrite:
        raise FileExistsError(f"Index file already exists: {output} (use --overwrite to replace)")
    output.parent.mkdir(parents=True, exist_ok=True)

    manifest, manifest_loc, run_base, manifest_sha = _resolve_manifest_and_base(
        run_dir=run_dir, graph_manifest=graph_manifest
    )
    validate_publishable_graph_manifest(manifest)

    graph_run_id = manifest["run_id"]
    expected_nodes = manifest["counts"]["node_count"]
    expected_edges = manifest["counts"]["published_edge_count"]
    nodes_path = _resolve_graph_dataset_path(run_base, manifest["outputs"]["nodes_path"], "nodes")
    edges_path = _resolve_graph_dataset_path(run_base, manifest["outputs"]["edges_path"], "edges/internal")

    analytics_info = _load_analytics_pointer(analytics_latest, graph_run_id) if analytics_latest else None

    tmp_output = output.with_suffix(output.suffix + ".tmp")
    if tmp_output.exists():
        tmp_output.unlink()

    conn = sqlite3.connect(str(tmp_output))
    try:
        conn.execute("PRAGMA journal_mode = OFF")
        conn.execute("PRAGMA synchronous = OFF")
        conn.execute("PRAGMA temp_store = FILE")
        conn.execute("PRAGMA cache_size = -131072")

        has_fts5 = _supports_fts5(conn)

        conn.executescript(
            """
            CREATE TABLE meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE papers (
                paper_id TEXT PRIMARY KEY,
                title TEXT,
                title_lower TEXT,
                year INTEGER,
                period_idx INTEGER NOT NULL,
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
            """
        )

        # 1. Stream nodes in batches and count publication periods.
        period_counts: Counter[int] = Counter()
        node_batch: list[tuple[Any, ...]] = []
        node_count = 0
        with closing(_iter_json_records(nodes_path)) as node_stream:
            for record in node_stream:
                paper_id = record.get("paper_id")
                if not isinstance(paper_id, str) or not paper_id.strip():
                    raise ValueError("Node record has null or blank paper_id")
                title = record.get("title")
                title_str = title if isinstance(title, str) else None
                year_raw = record.get("year")
                year_val = int(year_raw) if isinstance(year_raw, int) and not isinstance(year_raw, bool) else None
                period_idx = period_index_for_year(year_val)
                period_counts[period_idx] += 1
                venue = record.get("venue")
                venue_str = venue if isinstance(venue, str) else None
                authors = record.get("authors")
                authors_json = json.dumps(authors, ensure_ascii=False) if isinstance(authors, list) else None
                cit_raw = record.get("n_citation_source")
                cit_val = int(cit_raw) if isinstance(cit_raw, int) and not isinstance(cit_raw, bool) else None
                node_batch.append(
                    (
                        paper_id,
                        title_str,
                        title_str.casefold() if title_str else None,
                        year_val,
                        period_idx,
                        venue_str,
                        authors_json,
                        cit_val,
                    )
                )
                node_count += 1
                if len(node_batch) >= batch_size:
                    conn.executemany(
                        "INSERT INTO papers (paper_id, title, title_lower, year, period_idx, venue, authors_json, n_citation_source) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        node_batch,
                    )
                    node_batch.clear()
        if node_batch:
            conn.executemany(
                "INSERT INTO papers (paper_id, title, title_lower, year, period_idx, venue, authors_json, n_citation_source) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                node_batch,
            )
            node_batch.clear()
        conn.commit()

        if node_count != expected_nodes:
            raise ValueError(f"Ingested node count ({node_count}) does not match manifest ({expected_nodes})")
        print(f"[explorer_index] Loaded {node_count:,} nodes", file=sys.stderr, flush=True)

        # 2. Stream directed edges (`citing_paper_id -> cited_paper_id`), rejecting self-loops and duplicates.
        edge_batch: list[tuple[str, str]] = []
        edge_count = 0
        with closing(_iter_json_records(edges_path)) as edge_stream:
            for record in edge_stream:
                citing = record.get("citing_paper_id")
                cited = record.get("cited_paper_id")
                if not isinstance(citing, str) or not citing.strip() or not isinstance(cited, str) or not cited.strip():
                    raise ValueError("Edge record has null or blank endpoint")
                if citing == cited:
                    raise ValueError(f"Published graph contains forbidden self-loop: {citing}")
                edge_batch.append((citing, cited))
                edge_count += 1
                if len(edge_batch) >= batch_size:
                    try:
                        conn.executemany(
                            "INSERT INTO edges (citing_paper_id, cited_paper_id) VALUES (?, ?)",
                            edge_batch,
                        )
                    except sqlite3.IntegrityError as exc:
                        raise ValueError("Published graph contains duplicate directed edge") from exc
                    edge_batch.clear()
        if edge_batch:
            try:
                conn.executemany(
                    "INSERT INTO edges (citing_paper_id, cited_paper_id) VALUES (?, ?)",
                    edge_batch,
                )
            except sqlite3.IntegrityError as exc:
                raise ValueError("Published graph contains duplicate directed edge") from exc
            edge_batch.clear()
        conn.commit()

        if edge_count != expected_edges:
            raise ValueError(f"Ingested edge count ({edge_count}) does not match manifest ({expected_edges})")
        print(f"[explorer_index] Loaded {edge_count:,} edges", file=sys.stderr, flush=True)

        # 3. Verify no dangling edge endpoints exist outside canonical nodes.
        dangling_src = conn.execute(
            "SELECT 1 FROM edges e LEFT JOIN papers p ON e.citing_paper_id = p.paper_id WHERE p.paper_id IS NULL LIMIT 1"
        ).fetchone()
        if dangling_src is not None:
            raise ValueError("Published edge has a citing_paper_id outside the node dataset")
        dangling_dst = conn.execute(
            "SELECT 1 FROM edges e LEFT JOIN papers p ON e.cited_paper_id = p.paper_id WHERE p.paper_id IS NULL LIMIT 1"
        ).fetchone()
        if dangling_dst is not None:
            raise ValueError("Published edge has a cited_paper_id outside the node dataset")

        # 4. Build reverse adjacency index and compute exact degrees + global period flows inside SQLite.
        print("[explorer_index] Building reverse edge index...", file=sys.stderr, flush=True)
        conn.execute("CREATE INDEX idx_edges_cited ON edges (cited_paper_id, citing_paper_id)")
        print("[explorer_index] Computing exact in/out degrees...", file=sys.stderr, flush=True)
        if sqlite3.sqlite_version_info >= (3, 33, 0):
            conn.execute(
                """
                UPDATE papers
                SET out_degree = d.cnt
                FROM (SELECT citing_paper_id AS paper_id, COUNT(*) AS cnt FROM edges GROUP BY citing_paper_id) AS d
                WHERE papers.paper_id = d.paper_id
                """
            )
            conn.execute(
                """
                UPDATE papers
                SET in_degree = d.cnt
                FROM (SELECT cited_paper_id AS paper_id, COUNT(*) AS cnt FROM edges GROUP BY cited_paper_id) AS d
                WHERE papers.paper_id = d.paper_id
                """
            )
        else:
            conn.execute(
                """
                UPDATE papers
                SET out_degree = COALESCE((SELECT COUNT(*) FROM edges e WHERE e.citing_paper_id = papers.paper_id), 0),
                    in_degree = COALESCE((SELECT COUNT(*) FROM edges e WHERE e.cited_paper_id = papers.paper_id), 0)
                """
            )
        conn.commit()

        sums = conn.execute(
            "SELECT COALESCE(SUM(in_degree), 0), COALESCE(SUM(out_degree), 0), "
            "SUM(CASE WHEN in_degree = 0 AND out_degree = 0 THEN 1 ELSE 0 END) FROM papers"
        ).fetchone()
        sum_in, sum_out, isolated_count = int(sums[0]), int(sums[1]), int(sums[2] or 0)
        if sum_in != expected_edges or sum_out != expected_edges:
            raise ValueError(
                f"Degree invariant mismatch: sum(in)={sum_in}, sum(out)={sum_out}, expected={expected_edges}"
            )

        print("[explorer_index] Computing period citation flows...", file=sys.stderr, flush=True)
        conn.executemany(
            "INSERT INTO period_counts (period_idx, label, paper_count) VALUES (?, ?, ?)",
            [(idx, label, period_counts.get(idx, 0)) for idx, label in enumerate(PERIODS)],
        )
        conn.execute(
            """
            INSERT INTO period_flows (source_idx, target_idx, edge_count)
            SELECT src.period_idx, dst.period_idx, COUNT(*)
            FROM edges e
            JOIN papers src ON e.citing_paper_id = src.paper_id
            JOIN papers dst ON e.cited_paper_id = dst.paper_id
            GROUP BY src.period_idx, dst.period_idx
            """
        )
        flow_total = int(conn.execute("SELECT COALESCE(SUM(edge_count), 0) FROM period_flows").fetchone()[0])
        if flow_total != expected_edges:
            raise ValueError(f"Period flow total ({flow_total}) does not match edge count ({expected_edges})")

        # 5. Optionally join GA-01 PageRank and optional community labels.
        communities_included = False
        if analytics_info:
            pr_batch: list[tuple[float, str]] = []
            seen_metrics = 0
            with closing(_iter_json_records(analytics_info["metrics_path"])) as metric_stream:
                for row in metric_stream:
                    pid = row.get("paper_id")
                    pr = row.get("pagerank")
                    if not isinstance(pid, str) or not pid:
                        raise ValueError("Analytics paper_metrics row is missing paper_id")
                    if pr is None:
                        continue
                    pr_val = float(pr)
                    if not math.isfinite(pr_val) or pr_val < 0:
                        raise ValueError(f"Invalid PageRank value for {pid}: {pr!r}")
                    pr_batch.append((pr_val, pid))
                    seen_metrics += 1
                    if len(pr_batch) >= batch_size:
                        conn.executemany("UPDATE papers SET pagerank = ? WHERE paper_id = ?", pr_batch)
                        pr_batch.clear()
            if pr_batch:
                conn.executemany("UPDATE papers SET pagerank = ? WHERE paper_id = ?", pr_batch)
                pr_batch.clear()

            if analytics_info["communities_path"]:
                comm_batch: list[tuple[str, str]] = []
                with closing(_iter_json_records(analytics_info["communities_path"])) as comm_stream:
                    for row in comm_stream:
                        pid = row.get("paper_id")
                        cid = row.get("community_id")
                        if isinstance(pid, str) and pid and isinstance(cid, str) and cid.strip():
                            comm_batch.append((cid, pid))
                            if len(comm_batch) >= batch_size:
                                conn.executemany(
                                    "UPDATE papers SET community_id = ? WHERE paper_id = ?",
                                    comm_batch,
                                )
                                comm_batch.clear()
                if comm_batch:
                    conn.executemany("UPDATE papers SET community_id = ? WHERE paper_id = ?", comm_batch)
                    comm_batch.clear()
                communities_included = True

        # 6. Create query indexes and FTS5 title index.
        print("[explorer_index] Building query & FTS5 indexes...", file=sys.stderr, flush=True)
        conn.execute("CREATE INDEX idx_papers_in_degree ON papers (in_degree DESC, paper_id ASC)")
        conn.execute("CREATE INDEX idx_papers_title_lower ON papers (title_lower)")
        if has_fts5:
            conn.execute(
                "CREATE VIRTUAL TABLE papers_fts USING fts5(paper_id UNINDEXED, title, content='papers', content_rowid='rowid')"
            )
            conn.execute("INSERT INTO papers_fts (rowid, paper_id, title) SELECT rowid, paper_id, COALESCE(title, '') FROM papers")

        dataset = manifest.get("dataset") or {}
        warnings = list(manifest.get("warnings") or [])
        if analytics_info and analytics_info["pagerank_convergence_status"] != "CONVERGED":
            warnings.append(
                f"Joined PageRank convergence status: {analytics_info['pagerank_convergence_status']}."
            )
        if not analytics_info:
            warnings.append(
                "No GA-01 analytics handoff was joined to this index; PageRank and community labels are null."
            )

        meta_rows = {
            "index_schema_version": INDEX_SCHEMA_VERSION,
            "graph_run_id": graph_run_id,
            "validation_status": manifest["validation_status"],
            "graph_contract_version": manifest["graph_contract_version"],
            "data_contract_version": manifest["data_contract_version"],
            "reference_direction_convention": manifest["reference_direction_convention"],
            "dataset_name": str(dataset.get("name") or "DBLP-Citation-network"),
            "dataset_version": str(dataset.get("version") or "V10"),
            "node_count": str(node_count),
            "edge_count": str(edge_count),
            "isolated_count": str(isolated_count),
            "analytics_run_id": analytics_info["analytics_run_id"] if analytics_info else "",
            "pagerank_convergence_status": (
                analytics_info["pagerank_convergence_status"] if analytics_info else "UNAVAILABLE"
            ),
            "communities_included": "true" if communities_included else "false",
            "fts5_enabled": "true" if has_fts5 else "false",
            "source_manifest_path": manifest_loc,
            "source_manifest_sha256": manifest_sha,
            "warnings_json": json.dumps(warnings, ensure_ascii=False),
        }
        conn.executemany("INSERT INTO meta (key, value) VALUES (?, ?)", list(meta_rows.items()))
        conn.commit()
        conn.close()
        conn = None

        os.replace(tmp_output, output)
    finally:
        if conn is not None:
            conn.close()
        if tmp_output.exists():
            tmp_output.unlink(missing_ok=True)

    return {
        "index_path": str(output),
        "graph_run_id": graph_run_id,
        "validation_status": manifest["validation_status"],
        "node_count": node_count,
        "edge_count": edge_count,
        "isolated_count": isolated_count,
        "analytics_run_id": analytics_info["analytics_run_id"] if analytics_info else None,
    }


def _parse_bounded_int(params: dict[str, str], name: str, default: int, minimum: int, maximum: int) -> int:
    raw = params.get(name, "")
    if raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return value


def _serialize_paper_row(row: sqlite3.Row, role: str | None = None, hop: int | None = None) -> dict[str, Any]:
    authors = json.loads(row["authors_json"]) if row["authors_json"] else None
    item: dict[str, Any] = {
        "paper_id": row["paper_id"],
        "title": row["title"],
        "year": row["year"],
        "period_idx": row["period_idx"],
        "period_label": PERIODS[row["period_idx"]] if 0 <= row["period_idx"] < len(PERIODS) else PERIODS[-1],
        "venue": row["venue"],
        "authors": authors,
        "n_citation_source": row["n_citation_source"],
        "in_degree": row["in_degree"],
        "out_degree": row["out_degree"],
        "total_degree": row["in_degree"] + row["out_degree"],
        "is_isolated": row["in_degree"] == 0 and row["out_degree"] == 0,
        "pagerank": row["pagerank"],
        "community_id": row["community_id"],
    }
    if role is not None:
        item["role"] = role
    if hop is not None:
        item["hop"] = hop
    return item


class GraphExplorerStore:
    """Thread-safe read-only query interface over a validated SQLite Graph Explorer index."""

    def __init__(self, index_path: str | Path):
        self.index_path = Path(index_path).resolve()
        if not self.index_path.is_file():
            raise FileNotFoundError(f"Graph Explorer index not found: {self.index_path}")
        self._local = threading.local()
        self._connections: list[sqlite3.Connection] = []
        self._conn_lock = threading.Lock()
        self._meta = self._load_and_validate_meta()

    def _connect(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            uri = f"{self.index_path.as_uri()}?mode=ro"
            conn = sqlite3.connect(uri, uri=True, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA query_only = ON")
            self._local.conn = conn
            with self._conn_lock:
                self._connections.append(conn)
        return conn

    def close(self) -> None:
        with self._conn_lock:
            for conn in self._connections:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            self._connections.clear()
        if hasattr(self._local, "conn"):
            delattr(self._local, "conn")

    def _load_and_validate_meta(self) -> dict[str, Any]:
        conn = self._connect()
        try:
            rows = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        except sqlite3.Error as exc:
            raise ValueError(f"Invalid Graph Explorer index schema: {exc}") from exc
        if rows.get("index_schema_version") != INDEX_SCHEMA_VERSION:
            raise ValueError(f"Unsupported index_schema_version: {rows.get('index_schema_version')!r}")
        if rows.get("validation_status") not in PUBLISHABLE_STATUSES:
            raise ValueError(f"Graph index validation_status is not publishable: {rows.get('validation_status')!r}")
        if rows.get("reference_direction_convention") != EXPECTED_REFERENCE_DIRECTION:
            raise ValueError("Graph index citation direction does not match approved convention")
        if not rows.get("graph_run_id"):
            raise ValueError("Graph index is missing graph_run_id")
        node_count = int(rows["node_count"])
        edge_count = int(rows["edge_count"])
        isolated_count = int(rows["isolated_count"])
        actual_nodes = int(conn.execute("SELECT COUNT(*) FROM papers").fetchone()[0])
        actual_edges = int(conn.execute("SELECT COUNT(*) FROM edges").fetchone()[0])
        if actual_nodes != node_count or actual_edges != edge_count:
            raise ValueError("Graph index row counts do not reconcile with pinned manifest metadata")
        return {
            "available": True,
            "index_schema_version": rows["index_schema_version"],
            "graph_run_id": rows["graph_run_id"],
            "validation_status": rows["validation_status"],
            "graph_contract_version": rows.get("graph_contract_version", EXPECTED_GRAPH_CONTRACT_VERSION),
            "data_contract_version": rows.get("data_contract_version", EXPECTED_DATA_CONTRACT_VERSION),
            "edge_direction": rows["reference_direction_convention"],
            "dataset": {
                "name": rows.get("dataset_name", "DBLP-Citation-network"),
                "version": rows.get("dataset_version", "V10"),
            },
            "node_count": node_count,
            "edge_count": edge_count,
            "isolated_count": isolated_count,
            "isolated_ratio": (isolated_count / node_count) if node_count > 0 else 0.0,
            "analytics_run_id": rows.get("analytics_run_id") or None,
            "pagerank_convergence_status": rows.get("pagerank_convergence_status") or "UNAVAILABLE",
            "communities_included": rows.get("communities_included") == "true",
            "fts5_enabled": rows.get("fts5_enabled") == "true",
            "source_manifest_path": rows.get("source_manifest_path"),
            "source_manifest_sha256": rows.get("source_manifest_sha256"),
            "warnings": json.loads(rows.get("warnings_json", "[]")),
            "search_scope": "full_indexed_graph",
            "limits": {
                "default_depth": DEFAULT_DEPTH,
                "max_depth": MAX_DEPTH,
                "default_max_nodes": DEFAULT_MAX_NODES,
                "max_nodes": MAX_NODES_LIMIT,
                "default_max_edges": DEFAULT_MAX_EDGES,
                "max_edges": MAX_EDGES_LIMIT,
                "default_search_limit": DEFAULT_SEARCH_LIMIT,
                "max_search_limit": MAX_SEARCH_LIMIT,
                "max_response_bytes": MAX_RESPONSE_BYTES,
            },
        }

    def meta(self) -> dict[str, Any]:
        return dict(self._meta)

    def overview(self, params: dict[str, str]) -> dict[str, Any]:
        """Return pinned full-graph publication-period citation flows reconciled with manifest counts."""
        selected_period = None
        if params.get("period", "") != "":
            selected_period = _parse_bounded_int(params, "period", 0, 0, len(PERIODS) - 1)

        conn = self._connect()
        period_rows = conn.execute(
            "SELECT period_idx, label, paper_count FROM period_counts ORDER BY period_idx"
        ).fetchall()
        flow_rows = conn.execute(
            "SELECT source_idx, target_idx, edge_count FROM period_flows ORDER BY source_idx, target_idx"
        ).fetchall()

        outgoing: Counter[int] = Counter()
        incoming: Counter[int] = Counter()
        all_flows = []
        for row in flow_rows:
            src, dst, count = int(row["source_idx"]), int(row["target_idx"]), int(row["edge_count"])
            outgoing[src] += count
            incoming[dst] += count
            if selected_period is None or src == selected_period or dst == selected_period:
                all_flows.append(
                    {
                        "source": src,
                        "source_label": PERIODS[src],
                        "target": dst,
                        "target_label": PERIODS[dst],
                        "edge_count": count,
                    }
                )

        periods = [
            {
                "index": int(row["period_idx"]),
                "label": row["label"],
                "paper_count": int(row["paper_count"]),
                "outgoing_edges": outgoing[int(row["period_idx"])],
                "incoming_edges": incoming[int(row["period_idx"])],
            }
            for row in period_rows
            if int(row["paper_count"]) > 0 or outgoing[int(row["period_idx"])] > 0 or incoming[int(row["period_idx"])] > 0
        ]
        return {
            "graph_run_id": self._meta["graph_run_id"],
            "validation_status": self._meta["validation_status"],
            "edge_direction": self._meta["edge_direction"],
            "scope": "entire_published_graph_aggregated_by_period",
            "node_count": self._meta["node_count"],
            "edge_count": self._meta["edge_count"],
            "isolated_count": self._meta["isolated_count"],
            "selected_period": selected_period,
            "periods": periods,
            "flows": all_flows,
        }

    def search(self, params: dict[str, str]) -> dict[str, Any]:
        """Search papers by exact/prefix paper_id or title; empty query returns top representative hubs."""
        query = params.get("query", "").strip()
        limit = _parse_bounded_int(params, "limit", DEFAULT_SEARCH_LIMIT, 1, MAX_SEARCH_LIMIT)
        conn = self._connect()
        results: list[sqlite3.Row] = []
        seen_ids: set[str] = set()

        def _append_rows(rows: list[sqlite3.Row]) -> None:
            for row in rows:
                pid = row["paper_id"]
                if pid not in seen_ids and len(results) < limit:
                    seen_ids.add(pid)
                    results.append(row)

        if not query:
            rows = conn.execute(
                "SELECT * FROM papers ORDER BY in_degree DESC, out_degree DESC, paper_id ASC LIMIT ?",
                (limit,),
            ).fetchall()
            _append_rows(rows)
            return {
                "graph_run_id": self._meta["graph_run_id"],
                "analytics_run_id": self._meta["analytics_run_id"],
                "search_scope": self._meta["search_scope"],
                "query": "",
                "mode": "top_in_degree_seeds",
                "limit": limit,
                "papers": [_serialize_paper_row(r) for r in results],
            }

        # 1. Exact paper_id match first.
        exact = conn.execute("SELECT * FROM papers WHERE paper_id = ? LIMIT 1", (query,)).fetchall()
        _append_rows(exact)

        # 2. Prefix paper_id match (useful for UUID prefixes).
        if len(results) < limit and len(query) >= 4:
            prefix = conn.execute(
                "SELECT * FROM papers WHERE paper_id LIKE ? ORDER BY in_degree DESC, paper_id ASC LIMIT ?",
                (query + "%", limit - len(results)),
            ).fetchall()
            _append_rows(prefix)

        # 3. FTS5 title search (fast on 3M rows) with substring fallback.
        if len(results) < limit and self._meta["fts5_enabled"]:
            tokens = _FTS_TOKEN_RE.findall(query)
            if tokens:
                fts_expr = " AND ".join(f'"{tok}"*' for tok in tokens[:6])
                try:
                    fts_rows = conn.execute(
                        """
                        SELECT p.*
                        FROM papers_fts f
                        JOIN papers p ON p.rowid = f.rowid
                        WHERE papers_fts MATCH ?
                        ORDER BY p.in_degree DESC, p.paper_id ASC
                        LIMIT ?
                        """,
                        (fts_expr, limit * 2),
                    ).fetchall()
                    _append_rows(fts_rows)
                except sqlite3.OperationalError:
                    pass

        # 4. Case-insensitive substring fallback when FTS5 is absent or query has non-alphanumeric tokens.
        if len(results) < limit and not self._meta["fts5_enabled"]:
            like_rows = conn.execute(
                "SELECT * FROM papers WHERE title_lower LIKE ? ORDER BY in_degree DESC, paper_id ASC LIMIT ?",
                (f"%{query.casefold()}%", limit - len(results)),
            ).fetchall()
            _append_rows(like_rows)

        return {
            "graph_run_id": self._meta["graph_run_id"],
            "analytics_run_id": self._meta["analytics_run_id"],
            "search_scope": self._meta["search_scope"],
            "query": query,
            "mode": "indexed_search",
            "limit": limit,
            "papers": [_serialize_paper_row(r) for r in results],
        }

    def paper(self, params: dict[str, str]) -> dict[str, Any]:
        """Look up full metadata and provenance for a single canonical paper_id."""
        paper_id = params.get("paper_id", "").strip()
        if not paper_id:
            raise ValueError("paper_id is required")
        conn = self._connect()
        row = conn.execute("SELECT * FROM papers WHERE paper_id = ?", (paper_id,)).fetchone()
        if row is None:
            raise PaperNotFoundError(f"Paper not found in pinned graph run: {paper_id}")
        return {
            "graph_run_id": self._meta["graph_run_id"],
            "analytics_run_id": self._meta["analytics_run_id"],
            "validation_status": self._meta["validation_status"],
            "edge_direction": self._meta["edge_direction"],
            "paper": _serialize_paper_row(row),
        }

    def _fetch_papers_by_ids(self, conn: sqlite3.Connection, ids: list[str]) -> dict[str, sqlite3.Row]:
        if not ids:
            return {}
        placeholders = ",".join("?" for _ in ids)
        rows = conn.execute(f"SELECT * FROM papers WHERE paper_id IN ({placeholders})", ids).fetchall()
        return {row["paper_id"]: row for row in rows}

    def neighborhood(self, params: dict[str, str]) -> dict[str, Any]:
        """Retrieve a strictly bounded 1-hop or 2-hop directed citation neighborhood."""
        paper_id = params.get("paper_id", "").strip()
        if not paper_id:
            raise ValueError("paper_id is required")
        depth = _parse_bounded_int(params, "depth", DEFAULT_DEPTH, 1, MAX_DEPTH)
        max_nodes = _parse_bounded_int(params, "max_nodes", DEFAULT_MAX_NODES, 1, MAX_NODES_LIMIT)
        max_edges = _parse_bounded_int(params, "max_edges", DEFAULT_MAX_EDGES, 1, MAX_EDGES_LIMIT)
        direction = params.get("direction", "both").strip() or "both"
        if direction not in {"both", "incoming", "outgoing"}:
            raise ValueError("direction must be one of: both, incoming, outgoing")

        conn = self._connect()
        center = conn.execute("SELECT * FROM papers WHERE paper_id = ?", (paper_id,)).fetchone()
        if center is None:
            raise PaperNotFoundError(f"Paper not found in pinned graph run: {paper_id}")

        total_in = int(center["in_degree"])
        total_out = int(center["out_degree"])

        # Fetch deterministic top incoming (`citing -> paper_id`) and outgoing (`paper_id -> cited`) 1-hop neighbors.
        # Reserve balanced slots when direction == "both" so high in-degree hubs do not starve outgoing references.
        remaining_slots = max(0, max_nodes - 1)
        in_rows: list[sqlite3.Row] = []
        out_rows: list[sqlite3.Row] = []

        if direction in {"both", "incoming"} and remaining_slots > 0:
            in_rows = conn.execute(
                """
                SELECT p.*
                FROM edges e
                JOIN papers p ON p.paper_id = e.citing_paper_id
                WHERE e.cited_paper_id = ?
                ORDER BY p.in_degree DESC, p.paper_id ASC
                LIMIT ?
                """,
                (paper_id, remaining_slots),
            ).fetchall()

        if direction in {"both", "outgoing"} and remaining_slots > 0:
            out_rows = conn.execute(
                """
                SELECT p.*
                FROM edges e
                JOIN papers p ON p.paper_id = e.cited_paper_id
                WHERE e.citing_paper_id = ?
                ORDER BY p.in_degree DESC, p.paper_id ASC
                LIMIT ?
                """,
                (paper_id, remaining_slots),
            ).fetchall()

        in_id_set = {row["paper_id"] for row in in_rows}
        out_id_set = {row["paper_id"] for row in out_rows}
        selected_nodes: dict[str, sqlite3.Row] = {paper_id: center}
        hops: dict[str, int] = {paper_id: 0}
        truncated_nodes = False

        if direction == "both":
            # Allocate up to half the budget to each direction, then spill unused quota to the other side.
            half_in = remaining_slots // 2 + (remaining_slots % 2)
            half_out = remaining_slots // 2
            chosen_in = in_rows[:half_in]
            chosen_out = out_rows[:half_out]
            in_used = {r["paper_id"] for r in chosen_in}
            out_used = {r["paper_id"] for r in chosen_out}
            for row in chosen_in:
                selected_nodes[row["paper_id"]] = row
                hops[row["paper_id"]] = 1
            for row in chosen_out:
                selected_nodes[row["paper_id"]] = row
                hops[row["paper_id"]] = 1
            # Fill any leftover node budget cleanly.
            for pool in (in_rows[len(chosen_in) :], out_rows[len(chosen_out) :]):
                for row in pool:
                    if len(selected_nodes) >= max_nodes:
                        break
                    pid = row["paper_id"]
                    if pid not in selected_nodes:
                        selected_nodes[pid] = row
                        hops[pid] = 1
            if (total_in > len(in_used) and len(selected_nodes) >= max_nodes) or (
                total_out > len(out_used) and len(selected_nodes) >= max_nodes
            ):
                truncated_nodes = True
        elif direction == "incoming":
            for row in in_rows[:remaining_slots]:
                selected_nodes[row["paper_id"]] = row
                hops[row["paper_id"]] = 1
            if total_in > len(selected_nodes) - 1:
                truncated_nodes = True
        else:
            for row in out_rows[:remaining_slots]:
                selected_nodes[row["paper_id"]] = row
                hops[row["paper_id"]] = 1
            if total_out > len(selected_nodes) - 1:
                truncated_nodes = True

        # Optional 2-hop expansion within remaining max_nodes budget.
        if depth == 2 and len(selected_nodes) < max_nodes:
            frontier = [pid for pid, h in hops.items() if h == 1]
            if frontier:
                placeholders = ",".join("?" for _ in frontier)
                budget_left = max_nodes - len(selected_nodes)
                second_candidates: list[sqlite3.Row] = []
                if direction in {"both", "incoming"}:
                    second_candidates.extend(
                        conn.execute(
                            f"""
                            SELECT DISTINCT p.*
                            FROM edges e
                            JOIN papers p ON p.paper_id = e.citing_paper_id
                            WHERE e.cited_paper_id IN ({placeholders})
                            ORDER BY p.in_degree DESC, p.paper_id ASC
                            LIMIT ?
                            """,
                            (*frontier, budget_left + len(selected_nodes) + 1),
                        ).fetchall()
                    )
                if direction in {"both", "outgoing"}:
                    second_candidates.extend(
                        conn.execute(
                            f"""
                            SELECT DISTINCT p.*
                            FROM edges e
                            JOIN papers p ON p.paper_id = e.cited_paper_id
                            WHERE e.citing_paper_id IN ({placeholders})
                            ORDER BY p.in_degree DESC, p.paper_id ASC
                            LIMIT ?
                            """,
                            (*frontier, budget_left + len(selected_nodes) + 1),
                        ).fetchall()
                    )
                # Deduplicate & prioritize deterministically by in_degree DESC, paper_id ASC.
                unique_second = {
                    r["paper_id"]: r for r in second_candidates if r["paper_id"] not in selected_nodes
                }
                ordered_second = sorted(
                    unique_second.values(), key=lambda r: (-int(r["in_degree"]), r["paper_id"])
                )
                if len(ordered_second) > budget_left:
                    truncated_nodes = True
                for row in ordered_second[:budget_left]:
                    selected_nodes[row["paper_id"]] = row
                    hops[row["paper_id"]] = 2

        # Retrieve all directed edges among selected nodes, prioritizing direct center edges first.
        node_ids = list(selected_nodes.keys())
        placeholders = ",".join("?" for _ in node_ids)
        edge_rows = conn.execute(
            f"""
            SELECT citing_paper_id, cited_paper_id
            FROM edges
            WHERE citing_paper_id IN ({placeholders})
              AND cited_paper_id IN ({placeholders})
            ORDER BY
              CASE WHEN citing_paper_id = ? OR cited_paper_id = ? THEN 0 ELSE 1 END,
              citing_paper_id ASC,
              cited_paper_id ASC
            LIMIT ?
            """,
            (*node_ids, *node_ids, paper_id, paper_id, max_edges + 1),
        ).fetchall()

        truncated_edges = len(edge_rows) > max_edges
        bounded_edges = edge_rows[:max_edges]
        edges = [
            {"citing_paper_id": row["citing_paper_id"], "cited_paper_id": row["cited_paper_id"]}
            for row in bounded_edges
        ]

        # Recompute exact loaded incoming/outgoing relationships to selected_paper_id from returned edges.
        loaded_citing = {e["citing_paper_id"] for e in edges if e["cited_paper_id"] == paper_id}
        loaded_cited = {e["cited_paper_id"] for e in edges if e["citing_paper_id"] == paper_id}

        # Check accurate truncation against total degrees for requested direction.
        if direction in {"both", "incoming"} and len(loaded_citing) < total_in:
            truncated_nodes = True
        if direction in {"both", "outgoing"} and len(loaded_cited) < total_out:
            truncated_nodes = True

        # Assign transparent semantic roles relative to selected_paper_id.
        serialized_nodes = []
        for pid, row in selected_nodes.items():
            if pid == paper_id:
                role = "isolated" if (total_in == 0 and total_out == 0) else "selected"
            elif pid in loaded_citing and pid in loaded_cited:
                role = "both"
            elif pid in loaded_citing:
                role = "citing"
            elif pid in loaded_cited:
                role = "cited"
            elif hops[pid] == 2:
                role = "second_hop"
            else:
                role = "citing" if pid in in_id_set else "cited" if pid in out_id_set else "second_hop"
            serialized_nodes.append(_serialize_paper_row(row, role=role, hop=hops[pid]))

        payload = {
            "graph_run_id": self._meta["graph_run_id"],
            "analytics_run_id": self._meta["analytics_run_id"],
            "validation_status": self._meta["validation_status"],
            "pagerank_convergence_status": self._meta["pagerank_convergence_status"],
            "edge_direction": self._meta["edge_direction"],
            "selected_paper_id": paper_id,
            "depth": depth,
            "direction": direction,
            "truncated": bool(truncated_nodes or truncated_edges),
            "truncated_nodes": truncated_nodes,
            "truncated_edges": truncated_edges,
            "total_incoming_neighbors": total_in,
            "total_outgoing_neighbors": total_out,
            "loaded_incoming_neighbors": len(loaded_citing),
            "loaded_outgoing_neighbors": len(loaded_cited),
            "limits": {"depth": depth, "max_nodes": max_nodes, "max_edges": max_edges},
            "nodes": serialized_nodes,
            "edges": edges,
        }
        encoded = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode("utf-8")
        if len(encoded) > MAX_RESPONSE_BYTES:
            raise ValueError("Neighborhood response exceeds maximum payload size; reduce max_nodes or max_edges")
        return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build or inspect an offline SQLite Graph Explorer index from a published CG-02 graph run."
    )
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--run-dir", help="Published graph run directory (local or hdfs://)")
    source.add_argument("--graph-manifest", help="Path to a published graph_manifest.json")
    source.add_argument("--check", help="Verify an existing explorer_index.sqlite file")
    parser.add_argument("--output", help="Destination path for explorer_index.sqlite (required when building)")
    parser.add_argument("--analytics-latest", help="Optional GA-01 latest.json (JSONL paper_metrics) matching graph run_id")
    parser.add_argument("--overwrite", action="store_true", help="Overwrite an existing output SQLite index")
    args = parser.parse_args(argv)

    try:
        if args.check:
            store = GraphExplorerStore(args.check)
            try:
                print(json.dumps(store.meta(), ensure_ascii=False, indent=2))
            finally:
                store.close()
            return 0
        if not args.output:
            parser.error("--output is required when building an index")
        summary = build_explorer_index(
            args.output,
            run_dir=args.run_dir,
            graph_manifest=args.graph_manifest,
            analytics_latest=args.analytics_latest,
            overwrite=args.overwrite,
        )
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 0
    except (OSError, ValueError, KeyError, TypeError, LookupError) as exc:
        print(f"Graph explorer index error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
