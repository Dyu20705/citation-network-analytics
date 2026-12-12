"""Validate GitHub ref/tag/commit provenance before publishing an immutable release."""
from __future__ import annotations
import argparse
import re
import subprocess
import sys
from pathlib import Path

TAG_PATTERN = re.compile(r"^(?:project-final|v[0-9]+\\.[0-9]+\\.[0-9]+(?:-[0-9A-Za-z.-]+)?)$")


def _git(repo_root: Path, *args: str, allow_failure: bool = False) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        ["git", *args], cwd=repo_root, capture_output=True, text=True, check=False
    )
    if result.returncode != 0 and not allow_failure:
        detail = result.stderr.strip() or result.stdout.strip() or "unknown git error"
        raise ValueError(f"Git source verification failed: {detail}")
    return result


def validate_release_context(
    *, event_name: str, github_ref: str, github_sha: str, tag_name: str,
    repo_root: Path = Path.cwd(), main_ref: str = "origin/main",
) -> dict[str, str]:
    """Fail closed unless the requested release maps to an approved main commit."""
    if not TAG_PATTERN.fullmatch(tag_name):
        raise ValueError(f"Unsupported release tag format: {tag_name!r}")
    if not re.fullmatch(r"[0-9a-f]{40}", github_sha):
        raise ValueError("GITHUB_SHA must be a full 40-character commit SHA")
    main_sha = _git(repo_root, "rev-parse", "--verify", main_ref).stdout.strip()

    if event_name == "push":
        expected_ref = f"refs/tags/{tag_name}"
        if github_ref != expected_ref:
            raise ValueError(f"Tag push ref {github_ref!r} does not match {expected_ref!r}")
        tag_result = _git(
            repo_root, "rev-parse", "--verify", f"refs/tags/{tag_name}^{{commit}}", allow_failure=True
        )
        if tag_result.returncode != 0:
            raise ValueError(f"Release tag {tag_name!r} is missing or cannot be dereferenced")
        tag_commit = tag_result.stdout.strip()
        if tag_commit != github_sha:
            raise ValueError(f"Release tag commit {tag_commit} does not match checked-out GITHUB_SHA {github_sha}")
        ancestry = _git(repo_root, "merge-base", "--is-ancestor", tag_commit, main_sha, allow_failure=True)
        if ancestry.returncode != 0:
            raise ValueError(f"Release tag commit {tag_commit} is not reachable from main ({main_sha})")
        return {"tag_name": tag_name, "tag_commit": tag_commit, "release_target_sha": tag_commit}

    if event_name == "workflow_dispatch":
        if github_ref != "refs/heads/main":
            raise ValueError("Manual release must be dispatched from refs/heads/main")
        head_sha = _git(repo_root, "rev-parse", "--verify", "HEAD").stdout.strip()
        if head_sha != github_sha or main_sha != github_sha:
            raise ValueError(f"Manual release checkout is not the current main commit (HEAD={head_sha}, GITHUB_SHA={github_sha}, {main_ref}={main_sha})")
        existing = _git(repo_root, "rev-parse", "--verify", "--quiet", f"refs/tags/{tag_name}^{{commit}}", allow_failure=True)
        if existing.returncode == 0:
            raise ValueError(f"Release tag {tag_name!r} already exists; immutable tags cannot be reused")
        return {"tag_name": tag_name, "tag_commit": "", "release_target_sha": github_sha}

    raise ValueError(f"Unsupported release event: {event_name!r}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event-name", required=True)
    parser.add_argument("--github-ref", required=True)
    parser.add_argument("--github-sha", required=True)
    parser.add_argument("--tag-name", required=True)
    parser.add_argument("--main-ref", default="origin/main")
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    args = parser.parse_args(argv)
    try:
        result = validate_release_context(
            event_name=args.event_name, github_ref=args.github_ref, github_sha=args.github_sha,
            tag_name=args.tag_name, repo_root=args.repo_root.resolve(), main_ref=args.main_ref,
        )
    except ValueError as exc:
        print(f"[BLOCK] {exc}", file=sys.stderr)
        return 2
    print(f"[PASS] Release source verified: tag={result['tag_name']} target={result['release_target_sha']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
