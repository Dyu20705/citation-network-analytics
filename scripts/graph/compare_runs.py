"""Đối chiếu khả năng tái lập giữa hai lượt chạy dựng đồ thị đã công bố (published runs)."""

import argparse
import json
import subprocess

from scripts.graph.preview import read_manifest
from scripts.graph.run_manager import PUBLISHABLE_STATUSES


def comparable_results(manifest):
    """Trích xuất tập trường bất biến giữa các lượt chạy để kiểm tra tính tái lập."""
    if manifest["validation_status"] not in PUBLISHABLE_STATUSES:
        raise ValueError("Both graph runs must have passed validation.")
    return {
        "dataset": manifest["dataset"],
        "data_contract_version": manifest["data_contract_version"],
        "graph_contract_version": manifest["graph_contract_version"],
        "source_manifest_sha256": manifest["source_manifest"]["sha256"],
        "code_tree_sha256": manifest["execution_environment"]["code_tree_sha256"],
        "counts": manifest["counts"],
    }


def main():
    parser = argparse.ArgumentParser(
        description="Check whether two published runs reproduce the same graph counts."
    )
    parser.add_argument("first", help="First published run directory, local or HDFS")
    parser.add_argument("second", help="Second published run directory, local or HDFS")
    args = parser.parse_args()
    try:
        first, second = (read_manifest(path.rstrip("/")) for path in (args.first, args.second))
        if first["run_id"] == second["run_id"]:
            raise ValueError("Pass two distinct run IDs to verify a rerun.")
        expected = comparable_results(first)
        observed = comparable_results(second)
    except (KeyError, OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"Could not compare graph runs: {error}\n")

    differences = {
        key: {"first": value, "second": observed[key]}
        for key, value in expected.items() if value != observed[key]
    }
    print(json.dumps({
        "match": not differences,
        "first_run_id": first["run_id"],
        "second_run_id": second["run_id"],
        "compared": expected,
        "differences": differences,
    }, indent=2, ensure_ascii=False))
    return 1 if differences else 0


if __name__ == "__main__":
    raise SystemExit(main())
