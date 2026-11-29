"""Statistics for a validated directed citation graph."""

from scripts.graph.schemas import GRAPH_CONTRACT_VERSION


def calculate_density(node_count, edge_count):
    """Calculate density of a simple directed graph without self-loops."""
    if node_count <= 1:
        return None
    return edge_count / (node_count * (node_count - 1))


def build_graph_stats(validation):
    """Build a JSON-serializable graph statistics report."""
    passed = validation["passed"]
    node_count = validation["node_count"]
    valid_edge_count = validation["valid_edge_count"]
    stats = {
        "report_type": "graph_stats",
        "contract_version": GRAPH_CONTRACT_VERSION,
        "validation_status": validation["validation_status"],
        "node_count": node_count,
        "candidate_edge_count": validation["candidate_edge_count"],
        "valid_edge_count": valid_edge_count,
        "unresolved_reference_count": validation.get("unresolved_reference_count"),
        "density": (
            calculate_density(node_count, valid_edge_count)
            if passed
            else None
        ),
        "density_definition": (
            "|E| / (|V| * (|V| - 1)); "
            "directed simple graph without self-loops"
        ),
        "validation_counts": validation["checks"],
    }
    if "published_edge_count" in validation:
        stats["published_edge_count"] = validation["published_edge_count"]
    return stats
