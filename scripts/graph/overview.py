"""Tổng hợp và vẽ biểu đồ luồng SVG toàn bộ cạnh trích dẫn theo giai đoạn năm xuất bản từ lượt chạy đã công bố."""

import argparse
import subprocess
from collections import Counter
from pathlib import Path
from xml.etree.ElementTree import Element, ElementTree, SubElement

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

from scripts.graph.preview import read_manifest, text
from scripts.graph.run_manager import PUBLISHABLE_STATUSES
from scripts.graph.schemas import EDGE_SCHEMA, NODE_SCHEMA


PERIOD_LIMITS = (1969, 1979, 1989, 1994, 1999, 2004, 2009, 2014, 2019)
PERIODS = (
    "≤1969", "1970–79", "1980–89", "1990–94", "1995–99", "2000–04",
    "2005–09", "2010–14", "2015–19", "≥2020", "Không rõ năm",
)


def period_for(year):
    group = F.when(year.isNull(), len(PERIODS) - 1)
    for index, limit in enumerate(PERIOD_LIMITS):
        group = group.when(year <= limit, index)
    return group.otherwise(len(PERIOD_LIMITS))


def summarize_graph(spark, manifest):
    """Chỉ thu về driver tổng bài báo theo giai đoạn và ma trận luồng giữa các giai đoạn, không bao giờ collect từng cạnh."""
    outputs = manifest["outputs"]
    counts = manifest["counts"]
    nodes = (
        spark.read.schema(NODE_SCHEMA).option("mode", "FAILFAST")
        .json(outputs["nodes_path"])
        .select("paper_id", period_for(F.col("year")).alias("period"))
        .persist(StorageLevel.DISK_ONLY)
    )
    try:
        print("Đang đếm toàn bộ bài báo theo nhóm năm…", flush=True)
        papers = {row.period: row["count"] for row in nodes.groupBy("period").count().collect()}
        if sum(papers.values()) != counts["node_count"]:
            raise ValueError("Node count does not match the published manifest.")

        print("Đang join và gom toàn bộ cạnh theo năm của hai đầu…", flush=True)
        citing = nodes.select(F.col("paper_id").alias("citing_paper_id"), F.col("period").alias("source"))
        cited = nodes.select(F.col("paper_id").alias("cited_paper_id"), F.col("period").alias("target"))
        edges = spark.read.schema(EDGE_SCHEMA).option("mode", "FAILFAST").json(outputs["edges_path"])
        pairs = (
            edges.join(citing, "citing_paper_id", "left")
            .join(cited, "cited_paper_id", "left")
            .groupBy("source", "target").count().collect()
        )
        if any(row.source is None or row.target is None for row in pairs):
            raise ValueError("A published edge has an endpoint outside the node dataset.")
        flows = {(row.source, row.target): row["count"] for row in pairs}
        if sum(flows.values()) != counts["published_edge_count"]:
            raise ValueError("Edge count does not match the published manifest.")
        return papers, flows
    finally:
        nodes.unpersist()


def number(value):
    return f"{value:,}".replace(",", ".")


def draw_overview(papers, flows):
    groups = sorted(papers)
    total_edges = sum(flows.values())
    left, right = 382, 1218
    width, height = 1600, 970
    padding, gap = 29, 10
    scale = (620 - padding * len(groups) - gap * max(len(groups) - 1, 0)) / max(total_edges, 1)

    outgoing, incoming = Counter(), Counter()
    for (source, target), count in flows.items():
        outgoing[source] += count
        incoming[target] += count

    def stack(totals):
        top = 245
        slots = {}
        for period in groups:
            block = padding + scale * totals[period]
            slots[period] = (top, block)
            top += block + gap
        return slots

    source_slots, target_slots = stack(outgoing), stack(incoming)
    source_offsets = {period: top + padding / 2 for period, (top, _) in source_slots.items()}
    target_offsets = {period: top + padding / 2 for period, (top, _) in target_slots.items()}

    svg = Element("svg", {
        "xmlns": "http://www.w3.org/2000/svg", "width": str(width), "height": str(height),
        "viewBox": f"0 0 {width} {height}", "role": "img", "aria-labelledby": "title desc",
    })
    SubElement(svg, "title", {"id": "title"}).text = "Toàn bộ đồ thị trích dẫn theo năm xuất bản"
    SubElement(svg, "desc", {"id": "desc"}).text = (
        "Các nhóm năm của bài trích dẫn nằm bên trái. Mỗi dải nối có bề rộng "
        "tỷ lệ với số cạnh hướng sang một nhóm năm của bài được trích dẫn bên phải."
    )
    SubElement(svg, "style").text = (
        "text{font:22px system-ui,sans-serif;fill:#172b3d}"
        ".main{font-size:43px;font-weight:700}.header{font-weight:650;fill:#11566a}"
        ".muted{fill:#42576b}.small{font-size:18px}.period{font-size:20px;font-weight:640}"
        ".ribbon:hover{fill-opacity:.83}.ribbon{fill:#3995af;fill-opacity:.37}"
    )
    SubElement(svg, "rect", {"width": "100%", "height": "100%", "fill": "#fff"})
    text(svg, 60, 67, "Toàn bộ đồ thị trích dẫn theo năm xuất bản", "main")
    text(svg, 62, 113, f"{number(sum(papers.values()))} bài báo · {number(total_edges)} cạnh nội bộ · Toàn bộ dữ liệu của lượt Spark", "header")
    text(svg, 62, 151, "Mỗi dải đi từ nhóm năm của bài trích dẫn đến nhóm năm của bài được trích dẫn.", "muted")
    text(svg, left - 24, 212, "Bài trích dẫn", "header", "end")
    text(svg, 800, 212, "Chiều trích dẫn  →", "muted", "middle")
    text(svg, right + 24, 212, "Bài được trích dẫn", "header")

    bend_left, bend_right = left + 320, right - 320
    for (source, target), count in sorted(flows.items()):
        start, end = source_offsets[source], target_offsets[target]
        thickness = scale * count
        lower_start, lower_end = start + thickness, end + thickness
        shape = SubElement(svg, "path", {
            "class": "ribbon", "data-count": str(count),
            "d": (
                f"M{left} {start:.6f} C{bend_left} {start:.6f} {bend_right} {end:.6f} {right} {end:.6f} "
                f"L{right} {lower_end:.6f} C{bend_right} {lower_end:.6f} "
                f"{bend_left} {lower_start:.6f} {left} {lower_start:.6f} Z"
            ),
        })
        SubElement(shape, "title").text = f"{PERIODS[source]} → {PERIODS[target]} · {number(count)} cạnh"
        source_offsets[source] = lower_start
        target_offsets[target] = lower_end

    for period in groups:
        top, block = source_slots[period]
        SubElement(svg, "rect", {
            "x": str(left - 10), "y": f"{top:.2f}", "width": "10",
            "height": f"{block:.2f}", "rx": "2", "fill": "#086a7c",
        })
        text(svg, left - 24, top + block / 2 + 7,
             f"{PERIODS[period]} · {number(papers[period])} bài", "period", "end")

        top, block = target_slots[period]
        SubElement(svg, "rect", {
            "x": str(right), "y": f"{top:.2f}", "width": "10",
            "height": f"{block:.2f}", "rx": "2", "fill": "#3b6383",
        })
        text(svg, right + 24, top + block / 2 + 7, PERIODS[period], "period")

    text(svg, 62, 910, "Dải càng rộng thì càng nhiều cạnh. Rê chuột vào một dải để xem chính xác số cạnh.", "small muted")
    text(svg, 62, 940, "Các bài thiếu năm có nhóm riêng. Tổng số bài và cạnh được đối chiếu với manifest của lượt chạy.", "small muted")
    return ElementTree(svg)


def main():
    parser = argparse.ArgumentParser(
        description="Draw all citation edges of a published run, grouped by publication period."
    )
    parser.add_argument("--run-dir", required=True, help="Published run directory (local or hdfs://)")
    parser.add_argument("--output", required=True, type=Path, help="New local SVG file")
    args = parser.parse_args()
    if args.output.suffix.lower() != ".svg" or args.output.exists():
        parser.error("--output must be a new .svg file")

    try:
        manifest = read_manifest(args.run_dir.rstrip("/"))
        if manifest["validation_status"] not in PUBLISHABLE_STATUSES:
            raise ValueError("The graph run has no successful validation status.")
        with SparkSession.builder.appName("CG02-CitationOverview").getOrCreate() as spark:
            spark.sparkContext.setLogLevel("WARN")
            papers, flows = summarize_graph(spark, manifest)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("xb") as stream:
            draw_overview(papers, flows).write(stream, encoding="utf-8", xml_declaration=True)
    except (KeyError, OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Could not draw overview: {error}\n")

    print(f"Đã vẽ đủ {number(sum(papers.values()))} bài báo và {number(sum(flows.values()))} cạnh theo nhóm năm.")
    print(args.output.resolve())


if __name__ == "__main__":
    main()
