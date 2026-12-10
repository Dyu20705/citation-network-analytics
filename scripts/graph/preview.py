"""Vẽ ảnh xem trước SVG mẫu nhỏ của đồ thị có hướng từ một lượt chạy CG-02 đã công bố."""

import argparse
import json
import subprocess
from collections import Counter
from contextlib import closing
from itertools import islice
from math import hypot
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlparse
from urllib.request import url2pathname
from xml.etree.ElementTree import Element, ElementTree, SubElement

from scripts.graph.run_manager import PUBLISHABLE_STATUSES


def hdfs_command(*args):
    return ["hdfs", "dfs", *args]


def read_manifest(run_dir):
    location = f"{run_dir}/manifest/graph_manifest.json"
    if run_dir.startswith("hdfs://"):
        return json.loads(subprocess.check_output(hdfs_command("-cat", location)))
    return json.loads(local_path(location).read_text(encoding="utf-8"))


def local_path(location):
    if location.startswith("file://"):
        return Path(url2pathname(unquote(urlparse(location).path)))
    return Path(location)


def part_records(directory):
    """Duyệt từng bản ghi theo thứ tự tệp `part-*.json` theo chế độ streaming, không nạp cả tập dữ liệu vào RAM."""
    if not directory.startswith("hdfs://"):
        for part in sorted(local_path(directory).glob("part-*.json")):
            with part.open(encoding="utf-8") as stream:
                yield from map(json.loads, stream)
        return

    entries = subprocess.check_output(hdfs_command("-ls", "-C", directory))
    uri = urlparse(directory)
    for raw_part in sorted(entries.decode("utf-8").splitlines()):
        part = raw_part.strip()
        if not part or not PurePosixPath(part).match("part-*.json"):
            continue
        if part.startswith("/"):
            part = uri._replace(path=part).geturl()
        with subprocess.Popen(
            hdfs_command("-cat", part), stdout=subprocess.PIPE,
            # Lấy mẫu sẽ đóng pipe sớm khi đủ giới hạn; ẩn thông báo broken pipe từ `hdfs dfs -cat`
            # nhưng vẫn báo lỗi nếu tiến trình kết thúc khác 0 trước khi đạt ngưỡng.
            stderr=subprocess.DEVNULL, text=True, encoding="utf-8",
        ) as process:
            try:
                yield from map(json.loads, process.stdout)
                if process.wait():
                    raise ValueError(f"Unable to read HDFS part: {part}")
            finally:
                if process.poll() is None:
                    process.terminate()


def text(svg, x, y, value, style="", anchor="start"):
    SubElement(svg, "text", {
        "x": str(x), "y": str(y), "class": style, "text-anchor": anchor,
    }).text = value


def draw_preview(edges, isolated_nodes, edge_count):
    citing = {source for source, _ in edges}
    cited = {target for _, target in edges}
    roles = (
        ("Paper trích dẫn", [source for source, _ in edges if source not in cited]),
        ("Trích dẫn và được trích dẫn", [source for source, _ in edges if source in cited]),
        ("Paper được trích dẫn", [target for _, target in edges if target not in citing]),
        ("Paper", isolated_nodes),
    )
    columns = [(role, list(dict.fromkeys(ids))) for role, ids in roles if ids]
    width = 1240
    height = max(560, 300 + 69 * max((len(ids) for _, ids in columns), default=0))
    svg = Element("svg", {
        "xmlns": "http://www.w3.org/2000/svg", "viewBox": f"0 0 {width} {height}",
        "width": str(width), "height": str(height), "role": "img", "aria-labelledby": "title",
    })
    SubElement(svg, "title", {"id": "title"}).text = "Đồ thị trích dẫn có hướng"
    SubElement(svg, "style").text = (
        "text{font:20px system-ui,sans-serif;fill:#182a3c}"
        ".title{font-weight:700;font-size:38px}.muted{fill:#40576e}"
        ".role{font-weight:600;fill:#076477}.id{font:600 17px monospace}"
        ".edge{fill:none;stroke:#416782;stroke-width:2.5;marker-end:url(#arrow)}"
    )
    marker = SubElement(SubElement(svg, "defs"), "marker", {
        "id": "arrow", "viewBox": "0 0 10 10", "refX": "9", "refY": "5",
        "markerWidth": "8", "markerHeight": "8", "markerUnits": "userSpaceOnUse",
        "orient": "auto",
    })
    SubElement(marker, "path", {"d": "M 0 0 L 10 5 L 0 10 Z", "fill": "#416782"})
    SubElement(svg, "rect", {"width": "100%", "height": "100%", "fill": "white"})
    text(svg, 56, 70, "Đồ thị trích dẫn có hướng", "title")
    shown_nodes = len(citing | cited) + len(isolated_nodes)
    text(svg, 56, 112, f"Mẫu từ output Spark · {shown_nodes} paper · {len(edges)} cạnh hiển thị", "muted")
    total = f"{edge_count:,}".replace(",", ".")
    text(svg, 56, 145, f"Tổng số cạnh nội bộ của run theo manifest · {total}", "muted")

    positions = {}
    x_columns = {0: (), 1: (620,), 2: (275, 965), 3: (225, 620, 1015)}
    for x, (role, ids) in zip(x_columns[len(columns)], columns):
        text(svg, x, 205, role, "role", "middle")
        top = (220 + height - 105 - (len(ids) - 1) * 69) / 2
        for index, paper_id in enumerate(ids):
            positions[paper_id] = (x, top + 69 * index)

    for source, target in edges:
        x1, y1 = positions[source]
        x2, y2 = positions[target]
        if x1 == x2:
            path = f"M{x1 + 15} {y1} C{x1 + 120} {y1} {x2 + 120} {y2} {x2 + 19} {y2}"
        else:
            length = hypot(x2 - x1, y2 - y1)
            dx, dy = (x2 - x1) / length, (y2 - y1) / length
            path = (
                f"M{x1 + dx * 15:.2f} {y1 + dy * 15:.2f} "
                f"L{x2 - dx * 19:.2f} {y2 - dy * 19:.2f}"
            )
        arrow = SubElement(svg, "path", {"d": path, "class": "edge"})
        SubElement(arrow, "title").text = f"{source} → {target}"

    prefixes = Counter(paper_id[:8] for paper_id in positions)
    for index, (paper_id, (x, y)) in enumerate(positions.items(), start=1):
        dot = SubElement(svg, "circle", {
            "cx": str(x), "cy": str(y), "r": "14", "stroke": "#176076",
            "stroke-width": "2", "fill": "#14768a" if paper_id in citing else "#deecf8",
        })
        SubElement(dot, "title").text = paper_id
        short_id = paper_id[:8]
        label = short_id if prefixes[short_id] == 1 else f"{short_id}·{index}"
        text(svg, x, y + 39, label, "id", "middle")

    if not edges:
        text(svg, 56, height - 90, "Lượt chạy này không có cạnh nội bộ.", "muted")
    text(svg, 56, height - 39, "A → B nghĩa là paper A trích dẫn paper B. Nhãn paper_id được rút gọn.", "muted")
    return ElementTree(svg)


def main():
    parser = argparse.ArgumentParser(
        description="Draw a small directed SVG from one published CG-02 run."
    )
    parser.add_argument("--run-dir", required=True, help="Published run directory (local path or hdfs:// URI)")
    parser.add_argument("--output", type=Path, required=True, help="New local SVG file")
    parser.add_argument("--limit", type=int, choices=range(1, 13), default=8)
    args = parser.parse_args()
    if args.output.suffix.lower() != ".svg":
        parser.error("--output must end in .svg")

    try:
        run_dir = args.run_dir.rstrip("/")
        manifest = read_manifest(run_dir)
        if manifest["validation_status"] not in PUBLISHABLE_STATUSES:
            raise ValueError("This run did not pass graph validation.")
        edge_count = manifest["counts"]["published_edge_count"]
        with closing(part_records(f"{run_dir}/edges/internal")) as stream:
            edges = [
                (row["citing_paper_id"], row["cited_paper_id"])
                for row in islice(stream, args.limit)
            ]
        if len(edges) != min(edge_count, args.limit):
            raise ValueError("Published edge files do not contain the expected sample size.")
        nodes = []
        if not edges:
            with closing(part_records(f"{run_dir}/nodes")) as stream:
                nodes = [row["paper_id"] for row in islice(stream, args.limit)]
        drawing = draw_preview(edges, nodes, edge_count)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("xb") as stream:
            drawing.write(stream, encoding="utf-8", xml_declaration=True)
    except (OSError, KeyError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Could not draw graph: {error}\n")
    print(f"Saved graph preview: {args.output.resolve()}")


if __name__ == "__main__":
    main()
