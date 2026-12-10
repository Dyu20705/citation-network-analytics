"""Máy chủ HTTP phục vụ dashboard tiến hóa công nghệ từ gói dữ liệu đã kiểm định mà không cần Spark hay thư viện ngoài."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from scripts.evolution.handoff import (
    normalize_path, path_exists, read_bytes, read_json, require_version, resolve_path,
)
from scripts.evolution.repository_reports import RepositoryReportStore

SORT_METRICS = ("pagerank", "in_degree", "n_citation_source", "year_in_degree_pct")
GROUPS = ("rising", "declining", "emerging", "stable_mixed", "insufficient_data")
TABLES = ("yearly_metrics", "term_yearly_trends", "topic_yearly_trends", "term_summary", "top_papers")


class EvolutionDataStore:
    def __init__(self, manifest_path: str, max_bytes: int = 16 * 1024 * 1024):
        self.manifest_path = normalize_path(manifest_path)
        self.manifest = read_json(self.manifest_path)
        require_version(self.manifest)
        if self.manifest.get("status") not in {"SUCCESS", "SUCCESS_WITH_WARNINGS"}:
            raise ValueError("Evolution manifest status is not publishable")
        for key in ("run_id", "graph_run_id", "analytics_run_id", "bundle_sha256", "parameters"):
            if not self.manifest.get(key):
                raise ValueError(f"Manifest missing {key}")
        outputs = self.manifest.get("outputs", {})
        for name in (*TABLES, "data_coverage", "excluded_summary", "dashboard_bundle"):
            if not outputs.get(name) or not path_exists(resolve_path(self.manifest_path, outputs[name])):
                raise ValueError(f"Missing required evolution artifact: {name}")
        raw = read_bytes(resolve_path(self.manifest_path, outputs["dashboard_bundle"]), max_bytes)
        if hashlib.sha256(raw).hexdigest() != self.manifest["bundle_sha256"]:
            raise ValueError("Dashboard bundle SHA-256 mismatch")
        self.bundle = json.loads(raw, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(f"Invalid JSON constant: {value}")))
        require_version(self.bundle)
        for name in TABLES:
            if not isinstance(self.bundle.get(name), list):
                raise ValueError(f"Invalid bundle table: {name}")
            if len(self.bundle[name]) != self.manifest.get("counts", {}).get(name):
                raise ValueError(f"Bundle/manifest row count mismatch: {name}")
        self.coverage = self.bundle.get("data_coverage")
        if not isinstance(self.coverage, dict) or not self.bundle["yearly_metrics"]:
            raise ValueError("Missing coverage or yearly metrics")
        all_rows = [row for row in self.bundle["yearly_metrics"] if row.get("scope_kind") == "all"]
        if sum(row["paper_count"] for row in all_rows) != self.coverage.get("valid_year_count"):
            raise ValueError("Bundle canonical/yearly count reconciliation failed")
        self.topics = sorted({r["scope_value"] for r in self.bundle["topic_yearly_trends"]})
        self.terms = sorted({r["term"] for r in self.bundle["term_summary"]})
        self.top_k = int(self.manifest["parameters"]["top_k_papers"])
        if self.top_k < 1:
            raise ValueError("Invalid top_k_papers")
        self.year_min, self.year_max = int(self.manifest["year_min"]), int(self.manifest["year_max"])
        if not 1800 <= self.year_min <= self.year_max <= 2030:
            raise ValueError("Invalid manifest year range")

    @classmethod
    def from_latest(cls, path: str, **kwargs):
        pointer = read_json(path)
        require_version(pointer)
        if pointer.get("status") not in {"SUCCESS", "SUCCESS_WITH_WARNINGS"} or not pointer.get("manifest_path"):
            raise ValueError("Invalid latest pointer")
        store = cls(resolve_path(normalize_path(path), pointer["manifest_path"]), **kwargs)
        if store.manifest["run_id"] != pointer.get("run_id"):
            raise ValueError("Latest pointer and manifest run_id differ")
        return store

    def meta(self):
        return {**{key: self.manifest.get(key) for key in (
            "schema_version", "run_id", "graph_run_id", "analytics_run_id", "pagerank_convergence_status",
            "synthetic", "warnings", "communities_included", "exclusions", "year_min", "year_max")},
            "topics": self.topics, "terms": self.terms, "data_coverage": self.coverage,
            "top_k_papers": self.top_k, "metric_source": self.manifest["input_datasets"],
            "trend_period": [self.year_min, self.year_max],
            "relative_frequency_denominator": "All valid-year papers with usable text in the same year"}

    def _filters(self, params):
        lo, hi = int(params.get("year_min", self.year_min)), int(params.get("year_max", self.year_max))
        if not self.year_min <= lo <= hi <= self.year_max:
            raise ValueError(f"Year range must be within {self.year_min}..{self.year_max}")
        topic, term = params.get("topic", ""), params.get("term", "")
        if topic and term:
            raise ValueError("Select either topic or term, not both")
        if topic and topic not in self.topics:
            raise ValueError("Unknown topic")
        if term and term not in self.terms:
            raise ValueError("Unknown term")
        return lo, hi, "topic" if topic else "term" if term else "all", topic or term or ""

    def overview(self, params):
        lo, hi, kind, value = self._filters(params)
        group = params.get("trend_group", "")
        if group and group not in GROUPS:
            raise ValueError("Unknown trend_group")
        summary = [r for r in self.bundle["term_summary"] if (not group or r["trend_group"] == group)
                   and (kind != "term" or r["term"] == value)]
        allowed = {r["term"] for r in summary}
        if kind == "topic":
            source = self.bundle["topic_yearly_trends"]
        else:
            source = [r for r in self.bundle["term_yearly_trends"] if r["scope_value"] in allowed]
        trends = [r for r in source if lo <= r["year"] <= hi and (kind == "all" or r["scope_value"] == value)]
        rows = {r["year"]: r for r in self.bundle["yearly_metrics"]
                if r["scope_kind"] == kind and r["scope_value"] == value and lo <= r["year"] <= hi}
        yearly = []
        for year in range(lo, hi + 1):
            yearly.append(rows.get(year, dict(year=year, scope_kind=kind, scope_value=value,
                                             paper_count=0, text_paper_count=0, abstract_present_count=0)))
        return dict(yearly_metrics=yearly, trends=trends, term_summary=summary,
                    scope_kind=kind, scope_value=value,
                    kpis={name: sum(row[name] for row in yearly) for name in ("paper_count", "text_paper_count")})

    def papers(self, params):
        lo, hi, kind, value = self._filters(params)
        metric = params.get("sort_by", "pagerank")
        if metric not in SORT_METRICS:
            raise ValueError("Unsupported sort_by")
        limit = int(params.get("limit", min(10, self.top_k)))
        if not 1 <= limit <= self.top_k:
            raise ValueError(f"limit must be between 1 and {self.top_k}")
        query = params.get("query", "").strip().casefold()
        rows = [row for row in self.bundle["top_papers"]
                if row["ranking_metric"] == metric and row["scope_kind"] == kind
                and row["scope_value"] == value and lo <= row["year"] <= hi
                and (not query or query in row["paper_id"].casefold() or query in (row.get("title") or "").casefold())]
        rows.sort(key=lambda row: (-row[metric], row["paper_id"]))
        return dict(papers=[{**row, "graph_run_id": self.manifest["graph_run_id"],
                             "analytics_run_id": self.manifest["analytics_run_id"]} for row in rows[:limit]],
                    search_scope="representative_papers", total_matching_representatives=len(rows))


def make_server(store, host="127.0.0.1", port=8080):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            try:
                if url.path == "/":
                    template = getattr(store, "template_name", "index.html")
                    body = Path(__file__).with_name("static").joinpath(template).read_bytes()
                    status, content_type = 200, "text/html; charset=utf-8"
                else:
                    params = parse_qs(url.query, keep_blank_values=True, max_num_fields=20)
                    if any(len(values) != 1 for values in params.values()):
                        raise ValueError("Duplicate query parameters are not supported")
                    params = {key: values[0] for key, values in params.items()}
                    routes = {"/api/meta": lambda: store.meta(), "/api/overview": lambda: store.overview(params),
                              "/api/papers": lambda: store.papers(params)}
                    if url.path not in routes:
                        self._send(404, b'{"error":"Not found"}', "application/json")
                        return
                    body = json.dumps(routes[url.path](), ensure_ascii=False, allow_nan=False).encode("utf-8")
                    status, content_type = 200, "application/json; charset=utf-8"
                self._send(status, body, content_type)
            except (ValueError, TypeError, KeyError) as exc:
                self._send(400, json.dumps({"error": str(exc)}).encode(), "application/json")

        def _send(self, status, body, content_type):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

    return ThreadingHTTPServer((host, port), Handler)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Serve a validated evolution bundle without Spark or third-party packages."
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--manifest")
    source.add_argument("--latest")
    source.add_argument("--repo-root", help="Git checkout containing committed reports (default: this repository)")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args(argv)
    try:
        if args.latest:
            store = EvolutionDataStore.from_latest(args.latest)
        elif args.manifest:
            store = EvolutionDataStore(args.manifest)
        else:
            store = RepositoryReportStore(args.repo_root)
        if args.check:
            print(f"Ready: {store.manifest['run_id']}")
            return 0
        with make_server(store, args.host, args.port) as server:
            print(f"Dashboard: http://{args.host}:{server.server_port}", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
        return 0
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        print(f"Dashboard unavailable: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
