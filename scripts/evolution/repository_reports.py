"""Đọc trực tiếp các báo cáo đồ thị/phân tích đã commit trong Git mà không cần nạp hay tính lại toàn bộ đồ thị."""

from __future__ import annotations

import hashlib
import json
import math
import re
import subprocess
from pathlib import Path

REPORT_PATHS = (
    "reports/analytics/degree_distribution.json",
    "reports/analytics/ranking_comparison.md",
    "reports/analytics/analytics_execution_report.md",
    "reports/graph/graph_manifest.json",
)
RANK_METRICS = ("n_citation_source", "in_degree", "pagerank")
DEGREE_METRICS = ("in_degree", "out_degree", "total_degree")


def _number(value, integer=False):
    if value.strip().lower() in {"none", "null", "n/a", ""}:
        return None
    parsed = int(value) if integer else float(value)
    if not math.isfinite(parsed) or parsed < 0:
        raise ValueError(f"Invalid reported numeric value: {value}")
    return parsed


def parse_rankings(markdown):
    """Phân tích các bảng xếp hạng Top-K trong báo cáo Markdown, giữ nguyên thứ hạng gốc và giá trị null."""
    result = {}
    for metric in RANK_METRICS:
        match = re.search(rf"^## Top (\d+) by `{metric}`\s*$([\s\S]*?)(?=^## |\Z)", markdown, re.MULTILINE)
        if not match:
            raise ValueError(f"Missing reported ranking: {metric}")
        lines = [line.strip() for line in match[2].splitlines() if line.strip().startswith("|")]
        if len(lines) < 2:
            raise ValueError(f"Missing ranking table: {metric}")
        headers = [cell.strip() for cell in lines[0].strip("|").split("|")]
        required = {"#", "paper_id", "year", "n_citation_source", "in_degree", "pagerank", "title"}
        if not required.issubset(headers):
            raise ValueError(f"Missing ranking columns: {metric}")
        rows = []
        for line in lines[2:]:
            cells = [cell.strip() for cell in line.strip("|").split("|")]
            if len(cells) != len(headers):
                raise ValueError(f"Malformed ranking row: {metric}")
            raw = dict(zip(headers, cells))
            row = {"paper_id": raw["paper_id"], "title": raw["title"],
                   "rank_in_report": int(raw["#"]), "ranking_metric": metric}
            for key in ("year", "n_citation_source", "in_degree", "pagerank"):
                row[key] = _number(raw[key], integer=key != "pagerank")
            if not row["paper_id"] or row[metric] is None:
                raise ValueError(f"Missing paper identity/ranking score: {metric}")
            rows.append(row)
        if len(rows) != int(match[1]) or [row["rank_in_report"] for row in rows] != list(range(1, len(rows) + 1)):
            raise ValueError(f"Ranking row count/order differs from reported Top K: {metric}")
        if len({row["paper_id"] for row in rows}) != len(rows):
            raise ValueError(f"Duplicate paper_id in reported ranking: {metric}")
        result[metric] = rows
    return result


def histogram_bins(histogram):
    """Gom tần suất bậc chính xác vào các khoảng lũy thừa 2: `[0]`, `[1]`, `[2..3]`, `[4..7]`, ..."""
    counts = {}
    maximum = max((row["degree"] for row in histogram), default=0)
    for row in histogram:
        degree = row["degree"]
        lower = 0 if degree == 0 else 1 << (degree.bit_length() - 1)
        counts[lower] = counts.get(lower, 0) + row["paper_count"]
    bounds = [0]
    lower = 1
    while lower <= maximum:
        bounds.append(lower)
        lower *= 2
    return [{"degree_min": lo, "degree_max": 0 if lo == 0 else min(2 * lo - 1, maximum),
             "label": str(lo) if lo in (0, 1) else f"{lo}–{min(2 * lo - 1, maximum)}",
             "paper_count": counts.get(lo, 0)} for lo in bounds]


def _run_id(text):
    match = re.search(r"\*\*Run ID:\*\*\s*`([^`]+)`", text)
    if not match:
        raise ValueError("Report is missing its Run ID")
    return match[1]


class RepositoryReportStore:
    template_name = "reports.html"

    def __init__(self, repository_root=None):
        self.root = Path(repository_root or Path(__file__).resolve().parents[2]).resolve()
        self.revision = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=self.root, check=True, capture_output=True, text=True
        ).stdout.strip()
        documents = {}
        self.sources = []
        for relative in REPORT_PATHS:
            # Đọc blob từ đúng một commit cố định: các tệp lưu trữ untracked, fixture hoặc chỉnh sửa
            # chưa commit trong working tree không thể vô tình trở thành đầu vào báo cáo.
            raw = subprocess.run(["git", "cat-file", "blob", f"{self.revision}:{relative}"],
                                 cwd=self.root, check=True, capture_output=True).stdout
            if len(raw) > 4 * 1024 * 1024:
                raise ValueError(f"Committed report exceeds 4 MiB: {relative}")
            documents[relative] = raw.decode("utf-8-sig")
            self.sources.append({"path": relative, "sha256": hashlib.sha256(raw).hexdigest()})
        self.degree = json.loads(documents[REPORT_PATHS[0]])
        ranking_text, execution = documents[REPORT_PATHS[1]], documents[REPORT_PATHS[2]]
        self.graph = json.loads(documents[REPORT_PATHS[3]])
        self.rankings = parse_rankings(ranking_text)
        self.analytics_run_id = _run_id(ranking_text)
        if self.analytics_run_id != _run_id(execution):
            raise ValueError("Ranking and execution reports refer to different analytics runs")
        self._validate_distributions()
        convergence = re.search(r"Convergence:\s*\*\*(CONVERGED|NOT_CONVERGED)\*\*", execution)
        iterations = re.search(r"Iterations:\s*\*\*(\d+)\*\*", execution)
        max_iter = re.search(r"max_iter=(\d+)", execution)
        self.convergence = convergence[1] if convergence else "UNKNOWN"
        self.iterations = int(iterations[1]) if iterations else None
        self.max_iter = int(max_iter[1]) if max_iter else None
        self.correlations = []
        for left, right in (("n_citation_source", "in_degree"), ("in_degree", "pagerank"), ("n_citation_source", "pagerank")):
            match = re.search(rf"- `{left}` vs `{right}`[^\n]*?:\s*\*\*([^*]+)\*\*", ranking_text)
            number = float(match[1]) if match and match[1].lower() != "none" else None
            if number is not None and (not math.isfinite(number) or not -1 <= number <= 1):
                raise ValueError("Invalid reported Pearson correlation")
            self.correlations.append({"left": left, "right": right, "value": number})
        years = [r["year"] for rows in self.rankings.values() for r in rows if r["year"] is not None]
        self.year_min, self.year_max = (min(years), max(years)) if years else (None, None)
        self.manifest = {"run_id": self.analytics_run_id, "data_mode": "repository_reports"}

    def _validate_distributions(self):
        counts = self.degree["counts"]
        for name in ("node_count", "edge_count", "isolated_count", "sum_in_degree", "sum_out_degree"):
            if type(counts.get(name)) is not int or counts[name] < 0:
                raise ValueError(f"Invalid reported count: {name}")
        if counts["node_count"] != self.graph["counts"]["node_count"] or counts["edge_count"] != self.graph["counts"]["published_edge_count"]:
            raise ValueError("Graph and degree reports have different node/edge counts")
        if counts["isolated_count"] > counts["node_count"]:
            raise ValueError("Reported isolated count exceeds node count")
        if not self.degree.get("invariants") or not all(value is True for value in self.degree["invariants"].values()):
            raise ValueError("Reported degree invariants did not pass")
        for metric in DEGREE_METRICS:
            distribution = self.degree["distributions"][metric]
            rows = distribution["histogram"]
            if any(type(row.get(key)) is not int or row[key] < 0 for row in rows for key in ("degree", "paper_count")):
                raise ValueError(f"Invalid histogram: {metric}")
            if len({row["degree"] for row in rows}) != len(rows):
                raise ValueError(f"Duplicate degree bucket: {metric}")
            if sum(row["paper_count"] for row in rows) != counts["node_count"]:
                raise ValueError(f"Histogram paper count mismatch: {metric}")
            expected_sum = counts["edge_count"] * (2 if metric == "total_degree" else 1)
            if sum(row["degree"] * row["paper_count"] for row in rows) != expected_sum:
                raise ValueError(f"Histogram degree sum mismatch: {metric}")
            if distribution["summary"]["sum"] != expected_sum:
                raise ValueError(f"Reported degree summary sum mismatch: {metric}")

    def meta(self):
        return {
            "data_mode": "repository_reports", "synthetic": False,
            "source_commit": self.revision, "sources": self.sources,
            "analytics_run_id": self.analytics_run_id, "graph_run_id": self.graph["run_id"],
            "analytics_code_revision": None, "graph_link_verified": False,
            "pagerank_convergence_status": self.convergence, "iterations": self.iterations, "max_iter": self.max_iter,
            "ranking_metrics": list(RANK_METRICS), "degree_metrics": list(DEGREE_METRICS),
            "ranking_sizes": {key: len(rows) for key, rows in self.rankings.items()},
            "reported_year_min": self.year_min, "reported_year_max": self.year_max,
            "warnings": ["Historical reports: the original analytics Git revision and exact graph-run linkage were not recorded."]
            + ([f"PageRank {self.convergence} after {self.iterations} iterations."] if self.convergence != "CONVERGED" else []),
        }

    def overview(self, params):
        if any(params.get(key) for key in ("year_min", "year_max", "topic", "term", "trend_group")):
            raise ValueError("Committed graph summaries are global; year filters apply only to reported top papers")
        metric = params.get("degree_metric", "in_degree")
        if metric not in DEGREE_METRICS:
            raise ValueError("Unsupported degree_metric")
        return {"scope": "entire_reported_graph", "counts": self.degree["counts"],
                "degree_metric": metric, "degree_summary": self.degree["distributions"][metric]["summary"],
                "histogram": histogram_bins(self.degree["distributions"][metric]["histogram"]),
                "correlations": self.correlations}

    def papers(self, params):
        if params.get("topic") or params.get("term"):
            raise ValueError("Committed reports do not contain topic/term memberships")
        metric = params.get("sort_by", "pagerank")
        if metric not in RANK_METRICS:
            raise ValueError("Unsupported reported ranking metric")
        lo = int(params["year_min"]) if params.get("year_min") else None
        hi = int(params["year_max"]) if params.get("year_max") else None
        if (lo is not None and not 1800 <= lo <= 2030) or (hi is not None and not 1800 <= hi <= 2030) or (lo is not None and hi is not None and lo > hi):
            raise ValueError("Invalid paper year range")
        query = params.get("query", "").strip().casefold()
        limit = int(params.get("limit", len(self.rankings[metric])))
        if not 1 <= limit <= len(self.rankings[metric]):
            raise ValueError("limit exceeds the selected reported ranking size")
        rows = [row for row in self.rankings[metric]
                if (lo is None or (row["year"] is not None and row["year"] >= lo))
                and (hi is None or (row["year"] is not None and row["year"] <= hi))
                and (not query or query in row["paper_id"].casefold() or query in row["title"].casefold())]
        return {"papers": rows[:limit], "total_matching_representatives": len(rows),
                "search_scope": "selected_reported_top_k", "ranking_metric": metric,
                "reported_count": len(self.rankings[metric]), "analytics_run_id": self.analytics_run_id,
                "source_path": REPORT_PATHS[1]}
