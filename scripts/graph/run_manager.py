"""Quản lý vòng đời lượt chạy, kiểm tra tiền điều kiện source manifest và tạo graph manifest."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import platform
import posixpath
import re
import subprocess
import sys
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import unquote, urlparse

from scripts.graph.contract import (
    EDGE_REQUIRED_COLUMNS,
    NODE_REQUIRED_COLUMNS,
    UNRESOLVED_REQUIRED_COLUMNS,
)


SUCCESS = "SUCCESS"
PASS_WITH_WARNINGS = "PASS_WITH_WARNINGS"
FAILED = "FAILED"
BLOCKED = "BLOCKED"
PUBLISHABLE_STATUSES = {SUCCESS, PASS_WITH_WARNINGS}
EXPECTED_REFERENCE_DIRECTION = "citing_paper_id -> cited_paper_id"
SOURCE_NODE_FILENAME = "papers_clean.jsonl"
SOURCE_EDGE_FILENAME = "citation_edges_internal.jsonl"
SOURCE_UNRESOLVED_FILENAME = "reference_targets_unresolved.jsonl"
GIT_SHA_PATTERN = r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})"
RUN_ID_PATTERN = re.compile(
    r"(?P<timestamp>\d{8}T\d{6}Z)-"
    r"(?P<git_sha>[0-9a-fA-F]{40,64})-"
    r"(?P<uuid4>[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-4[0-9a-fA-F]{3}-"
    r"[89aAbB][0-9a-fA-F]{3}-[0-9a-fA-F]{12})"
)
LOGGER = logging.getLogger(__name__)


class RunManagerError(RuntimeError):
    """Ném ra khi một lượt chạy không thể chuyển trạng thái vòng đời một cách an toàn."""


class RunConflictError(RunManagerError):
    """Ném ra khi đường dẫn lượt chạy đã tồn tại và không được phép ghi đè."""


class ManifestBlockedError(ValueError):
    """Ném ra khi dữ liệu bắt buộc của graph manifest bị thiếu hoặc chưa được xác minh."""

    def __init__(self, reasons: list[str]):
        self.reasons = reasons
        super().__init__("; ".join(reasons))


def utc_timestamp() -> str:
    """Trả về dấu thời gian ISO-8601 có múi giờ UTC."""
    return datetime.now(timezone.utc).isoformat()


def validate_run_id(run_id: str, code_revision: str) -> None:
    """Yêu cầu `run_id` mang đủ dấu thời gian UTC, mã commit Git của repo và định danh UUID4."""
    match = RUN_ID_PATTERN.fullmatch(run_id) if isinstance(run_id, str) else None
    if match is None:
        raise RunManagerError(
            "Run ID must use YYYYMMDDTHHMMSSZ-<full_git_sha>-<uuid4> format."
        )
    if not isinstance(code_revision, str) or not re.fullmatch(
        GIT_SHA_PATTERN,
        code_revision,
    ):
        raise RunManagerError("A valid Git commit SHA is required for a run.")
    if match.group("git_sha").lower() != code_revision.lower():
        raise RunManagerError(
            "Run ID Git SHA does not match the current repository revision."
        )
    try:
        datetime.strptime(match.group("timestamp"), "%Y%m%dT%H%M%SZ")
    except ValueError as exc:
        raise RunManagerError("Run ID timestamp is invalid.") from exc
    if uuid.UUID(match.group("uuid4")).version != 4:
        raise RunManagerError("Run ID UUID component must be UUID4.")


def new_run_id(code_revision: str | None = None) -> str:
    """Sinh `run_id` gắn dấu thời gian UTC và mã commit Git hiện tại."""
    revision = (
        get_git_revision()
        if code_revision is None
        else code_revision
    )
    if not isinstance(revision, str) or not re.fullmatch(
        GIT_SHA_PATTERN,
        revision,
    ):
        raise RunManagerError(
            "Cannot generate a run ID without a valid Git commit SHA."
        )
    identifier = (
        f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-"
        f"{revision.lower()}-{uuid.uuid4()}"
    )
    validate_run_id(identifier, revision)
    return identifier


def get_git_revision(repository_root: str | None = None) -> str | None:
    """Trả về mã commit SHA hiện tại của repo, hoặc `None` nếu không thể xác minh."""
    root = repository_root or str(Path(__file__).resolve().parents[2])
    try:
        result = subprocess.run(
            ["git", "-C", root, "rev-parse", "--verify", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, UnicodeError, subprocess.CalledProcessError):
        return None

    revision = result.stdout.strip()
    return revision.lower() if re.fullmatch(GIT_SHA_PATTERN, revision) else None


def graph_code_sha256() -> str:
    """Tính dấu vân tay SHA-256 của mã nguồn Python trong `scripts/graph/`, bao gồm cả chỉnh sửa cục bộ."""
    digest = hashlib.sha256()
    for source in sorted(Path(__file__).parent.glob("*.py")):
        digest.update(source.name.encode("utf-8") + b"\0")
        digest.update(source.read_bytes() + b"\0")
    return digest.hexdigest()


def _is_json_part(name: str) -> bool:
    return name.startswith("part-") and name.endswith(".json")


def _normalized_path_identity(path: str, filesystem: Any):
    normalized = filesystem.normalize(path)
    value = str(normalized)
    if re.match(r"^[A-Za-z]:[\\/]", value) or value.startswith("\\\\"):
        local_path = os.path.normcase(os.path.abspath(os.path.normpath(value)))
        return "local", "", tuple(
            component
            for component in re.split(r"[\\/]+", local_path)
            if component
        )

    parsed = urlparse(value)
    if parsed.scheme:
        normalized_path = posixpath.normpath(unquote(parsed.path))
        return (
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            tuple(component for component in normalized_path.split("/") if component),
        )

    local_path = os.path.normcase(os.path.abspath(os.path.normpath(value)))
    return "local", "", tuple(
        component
        for component in re.split(r"[\\/]+", local_path)
        if component
    )


def paths_overlap(
    first_path: str,
    second_path: str,
    first_filesystem: Any,
    second_filesystem: Any | None = None,
) -> bool:
    """Kiểm tra xem một trong hai đường dẫn sau chuẩn hóa có bao hàm đường dẫn còn lại hay không."""
    second_filesystem = second_filesystem or first_filesystem
    first = _normalized_path_identity(first_path, first_filesystem)
    second = _normalized_path_identity(second_path, second_filesystem)
    if first[:2] != second[:2]:
        return False
    first_parts = first[2]
    second_parts = second[2]
    common_length = min(len(first_parts), len(second_parts))
    return first_parts[:common_length] == second_parts[:common_length]


class LocalFileSystem:
    """Bộ thích ứng hệ thống tệp cục bộ gọn nhẹ dùng cho unit test và lượt chạy local."""

    @staticmethod
    def _local_path(path: str | os.PathLike[str]) -> Path:
        value = os.fspath(path)
        if value.startswith("file:"):
            parsed = urlparse(value)
            value = unquote(parsed.path)
            if os.name == "nt" and re.match(r"^/[A-Za-z]:", value):
                value = value[1:]
        return Path(value)

    def join(self, *parts: str) -> str:
        if parts[0].startswith("file:"):
            base_path = self._local_path(parts[0])
            joined = base_path.joinpath(*(os.fspath(part) for part in parts[1:]))
            return self._file_uri(joined)
        return os.path.join(*(os.fspath(part) for part in parts))

    def parent(self, path: str) -> str:
        parent = self._local_path(path).parent
        if os.fspath(path).startswith("file:"):
            return self._file_uri(parent)
        return str(parent)

    def normalize(self, path: str) -> str:
        return os.path.normcase(str(self._local_path(path).resolve()))

    def to_uri(self, path: str) -> str:
        """Chuyển đường dẫn cục bộ sang URI `file://` để Spark đọc đúng bất kể cấu hình defaultFS."""
        return self._file_uri(self._local_path(path))

    @staticmethod
    def _file_uri(path: Path) -> str:
        # Ký tự '=' hợp lệ trong URI path; giữ nguyên `run_id=...` thay vì %3D để Hadoop Path đọc đúng thư mục.
        return path.resolve().as_uri().replace("%3D", "=")

    def diagnostics(self, path: str) -> dict[str, Any]:
        local_path = self._local_path(path)
        parent = local_path.parent
        parent_exists = parent.exists()
        return {
            "path": path,
            "local_path": str(local_path),
            "filesystem_uri": Path(Path.cwd().anchor).as_uri(),
            "working_directory": os.getcwd(),
            "exists": local_path.exists(),
            "parent": str(parent),
            "parent_exists": parent_exists,
            "parent_contents": (
                sorted(item.name for item in parent.iterdir())
                if parent_exists
                else None
            ),
        }

    def exists(self, path: str) -> bool:
        return self._local_path(path).exists()

    def make_directories(self, path: str) -> None:
        self._local_path(path).mkdir(parents=True, exist_ok=True)

    def make_directory_exclusive(self, path: str) -> None:
        self._local_path(path).mkdir(parents=False, exist_ok=False)

    def read_bytes(self, path: str) -> bytes:
        return self._local_path(path).read_bytes()

    def iter_bytes(self, path: str, chunk_size: int = 1024 * 1024):
        with self._local_path(path).open("rb") as source:
            while True:
                block = source.read(chunk_size)
                if not block:
                    break
                yield block

    def write_bytes_exclusive(self, path: str, data: bytes) -> None:
        local_path = self._local_path(path)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        with local_path.open("xb") as output:
            output.write(data)

    def size(self, path: str) -> int:
        return self._local_path(path).stat().st_size

    def part_file_sizes(self, directory: str) -> dict[str, int]:
        return {
            path.name: path.stat().st_size
            for path in self._local_path(directory).iterdir()
            if _is_json_part(path.name) and path.is_file()
        }

    def sha256(self, path: str) -> str:
        digest = hashlib.sha256()
        with self._local_path(path).open("rb") as source:
            for block in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()

    def rename(self, source: str, destination: str) -> bool:
        os.rename(self._local_path(source), self._local_path(destination))
        return True

    def replace_atomic(self, source: str, destination: str) -> bool:
        """Thay thế nguyên tử tệp đích trên cùng hệ thống tệp cục bộ."""
        os.replace(self._local_path(source), self._local_path(destination))
        return True


class HadoopFileSystem:
    """Bộ thích ứng Hadoop FileSystem thông qua JVM của phiên Spark đang hoạt động."""

    def __init__(self, spark: Any):
        self._jvm = spark.sparkContext._jvm
        self._gateway = spark.sparkContext._gateway
        self._conf = spark.sparkContext._jsc.hadoopConfiguration()

    def _path(self, value: str):
        return self._jvm.org.apache.hadoop.fs.Path(value)

    def _filesystem(self, value: str):
        return self._path(value).getFileSystem(self._conf)

    def diagnostics(self, path: str) -> dict[str, Any]:
        hadoop_path = self._path(path)
        filesystem = self._filesystem(path)
        parent = hadoop_path.getParent()
        parent_exists = parent is not None and filesystem.exists(parent)
        return {
            "path": path,
            "filesystem_uri": str(filesystem.getUri()),
            "working_directory": str(filesystem.getWorkingDirectory()),
            "exists": bool(filesystem.exists(hadoop_path)),
            "parent": str(parent) if parent is not None else None,
            "parent_exists": bool(parent_exists),
            "parent_contents": (
                sorted(
                    str(status.getPath())
                    for status in filesystem.listStatus(parent)
                )
                if parent_exists
                else None
            ),
        }

    def join(self, *parts: str) -> str:
        result = parts[0]
        for part in parts[1:]:
            result = str(self._jvm.org.apache.hadoop.fs.Path(result, part))
        return result

    def parent(self, path: str) -> str:
        return str(self._path(path).getParent())

    def normalize(self, path: str) -> str:
        hadoop_path = self._path(path)
        filesystem = hadoop_path.getFileSystem(self._conf)
        return (
            filesystem.makeQualified(hadoop_path)
            .toUri()
            .normalize()
            .toString()
        )

    def exists(self, path: str) -> bool:
        return bool(self._filesystem(path).exists(self._path(path)))

    def make_directories(self, path: str) -> None:
        if not self._filesystem(path).mkdirs(self._path(path)):
            if not self.exists(path):
                raise RunManagerError(f"Unable to create directory: {path}")

    def make_directory_exclusive(self, path: str) -> None:
        directory = self._path(path)
        context = self._jvm.org.apache.hadoop.fs.FileContext.getFileContext(
            directory.toUri(),
            self._conf,
        )
        permission = (
            self._jvm.org.apache.hadoop.fs.permission.FsPermission
            .getDirDefault()
        )
        context.mkdir(directory, permission, False)

    def read_bytes(self, path: str) -> bytes:
        maximum_size = 16 * 1024 * 1024
        if self.size(path) > maximum_size:
            raise ValueError("Source manifest exceeds the 16 MiB safety limit.")
        stream = self._filesystem(path).open(self._path(path))
        try:
            content = stream.readNBytes(maximum_size + 1)
            if len(content) > maximum_size:
                raise ValueError("Source manifest exceeds the 16 MiB safety limit.")
            return content
        finally:
            stream.close()

    def iter_bytes(self, path: str, chunk_size: int = 1024 * 1024):
        filesystem = self._filesystem(path)
        stream = filesystem.open(self._path(path))
        try:
            # Py4J sao chép mảng byte qua cầu nối Python-JVM nên phía Java phải trả về từng khối
            # đã đọc thay vì ghi đè trực tiếp lên buffer do Python cấp phát.
            while block := stream.readNBytes(chunk_size):
                yield block
        finally:
            stream.close()

    def write_bytes_exclusive(self, path: str, data: bytes) -> None:
        filesystem = self._filesystem(path)
        parent = self.parent(path)
        self.make_directories(parent)
        stream = filesystem.create(self._path(path), False)
        try:
            if data:
                stream.write(data, 0, len(data))
        finally:
            stream.close()

    def size(self, path: str) -> int:
        return int(self._filesystem(path).getFileStatus(self._path(path)).getLen())

    def part_file_sizes(self, directory: str) -> dict[str, int]:
        return {
            str(status.getPath().getName()): int(status.getLen())
            for status in self._filesystem(directory).listStatus(self._path(directory))
            if status.isFile() and _is_json_part(str(status.getPath().getName()))
        }

    def sha256(self, path: str) -> str:
        digest = hashlib.sha256()
        for block in self.iter_bytes(path):
            digest.update(block)
        return digest.hexdigest()

    def rename(self, source: str, destination: str) -> bool:
        source_path = self._path(source)
        destination_path = self._path(destination)
        context = self._jvm.org.apache.hadoop.fs.FileContext.getFileContext(
            source_path.toUri(),
            self._conf,
        )
        options = self._gateway.new_array(
            self._jvm.org.apache.hadoop.fs.Options.Rename, 0
        )
        context.rename(source_path, destination_path, options)
        return True

    def replace_atomic(self, source: str, destination: str) -> bool:
        """Thay thế nguyên tử tệp đích bằng ngữ nghĩa `FileContext.rename(..., OVERWRITE)` của Hadoop."""
        source_path = self._path(source)
        destination_path = self._path(destination)
        context = self._jvm.org.apache.hadoop.fs.FileContext.getFileContext(
            source_path.toUri(),
            self._conf,
        )
        options = self._gateway.new_array(
            self._jvm.org.apache.hadoop.fs.Options.Rename, 1
        )
        options[0] = self._jvm.org.apache.hadoop.fs.Options.Rename.OVERWRITE
        context.rename(source_path, destination_path, options)
        return True


def filesystem_for_path(path: str, spark: Any):
    """Chọn bộ thích ứng hệ thống tệp dựa trên URI tường minh hoặc đường dẫn cục bộ đang tồn tại."""
    value = str(path or "")
    if re.match(r"^[A-Za-z]:[\\/]", value):
        return LocalFileSystem()
    scheme = urlparse(value).scheme.lower()
    if scheme == "file":
        return LocalFileSystem()
    if scheme:
        return HadoopFileSystem(spark)
    if os.path.exists(value):
        return LocalFileSystem()
    return HadoopFileSystem(spark)


@dataclass
class RunContext:
    run_id: str
    created_at: str
    code_revision: str | None
    staging_path: str
    published_path: str
    failed_path: str
    state: str = "ALLOCATED"


@dataclass
class SourceManifestResult:
    status: str
    path: str | None = None
    sha256: str | None = None
    nodes_path: str | None = None
    edges_path: str | None = None
    unresolved_references_path: str | None = None
    expected_node_count: int | None = None
    expected_edge_count: int | None = None
    expected_unresolved_reference_count: int | None = None
    checked_inputs: dict[str, dict[str, Any]] = field(default_factory=dict)
    dataset_name: str | None = None
    dataset_version: str | None = None
    data_contract_version: str | None = None
    reference_direction_status: str | None = None
    reference_direction_convention: str | None = None
    warnings: list[str] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)

    def as_report(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "readiness_status": {
                SUCCESS: "READY",
                PASS_WITH_WARNINGS: "READY_WITH_WARNINGS",
                BLOCKED: BLOCKED,
            }.get(self.status, BLOCKED),
            "source_manifest_path": self.path,
            "source_manifest_sha256": self.sha256,
            "dataset_name": self.dataset_name,
            "dataset_version": self.dataset_version,
            "data_contract_version": self.data_contract_version,
            "reference_direction_status": self.reference_direction_status,
            "reference_direction_convention": self.reference_direction_convention,
            "nodes_path": self.nodes_path,
            "edges_path": self.edges_path,
            "unresolved_references_path": self.unresolved_references_path,
            "expected_node_count": self.expected_node_count,
            "expected_edge_count": self.expected_edge_count,
            "expected_unresolved_reference_count": (
                self.expected_unresolved_reference_count
            ),
            "checked_inputs": self.checked_inputs,
            "warnings": self.warnings,
            "reasons": self.reasons,
        }


class RunManager:
    """Quản lý vòng đời thư mục tách biệt giữa `_staging/`, `runs/` bất biến và `failed/`."""

    def __init__(
        self,
        base_path: str,
        filesystem: Any,
        repository_root: str | None = None,
    ):
        self.base_path = base_path
        self.filesystem = filesystem
        self.repository_root = repository_root

    def allocate_run(
        self,
        run_id: str | None = None,
        *,
        code_revision: str | None = None,
        created_at: str | None = None,
    ) -> RunContext:
        revision = (
            get_git_revision(self.repository_root)
            if code_revision is None
            else code_revision
        )
        if not isinstance(revision, str) or not re.fullmatch(
            GIT_SHA_PATTERN,
            revision,
        ):
            raise RunManagerError(
                "A valid Git commit SHA is required to allocate a run."
            )
        identifier = run_id or new_run_id(revision)
        validate_run_id(identifier, revision)

        staging_root = self.filesystem.join(self.base_path, "_staging")
        runs_root = self.filesystem.join(self.base_path, "runs")
        failed_root = self.filesystem.join(self.base_path, "failed")
        staging_path = self.filesystem.join(
            staging_root,
            f"run_id={identifier}",
        )
        published_path = self.filesystem.join(
            runs_root,
            f"run_id={identifier}",
        )
        failed_path = self.filesystem.join(
            failed_root,
            f"run_id={identifier}",
        )

        for path in (staging_path, published_path, failed_path):
            if self.filesystem.exists(path):
                raise RunConflictError(f"Run path already exists: {path}")

        return RunContext(
            run_id=identifier,
            created_at=created_at or utc_timestamp(),
            code_revision=revision,
            staging_path=staging_path,
            published_path=published_path,
            failed_path=failed_path,
        )

    def begin_run(self, run: RunContext) -> None:
        if run.state != "ALLOCATED":
            raise RunManagerError(f"Cannot begin run in state {run.state}.")
        for path in (
            run.staging_path,
            run.published_path,
            run.failed_path,
        ):
            if self.filesystem.exists(path):
                raise RunConflictError(f"Run path already exists: {path}")

        staging_root = self.filesystem.parent(run.staging_path)
        runs_root = self.filesystem.parent(run.published_path)
        failed_root = self.filesystem.parent(run.failed_path)
        self.filesystem.make_directories(staging_root)
        self.filesystem.make_directories(runs_root)
        self.filesystem.make_directories(failed_root)
        try:
            self.filesystem.make_directory_exclusive(run.staging_path)
        except Exception as exc:
            if not self.filesystem.exists(run.staging_path):
                raise
            raise RunConflictError(
                f"Staging path already exists: {run.staging_path}"
            ) from exc

        run.state = "STAGING"

    def create_run(self, run_id: str | None = None) -> RunContext:
        run = self.allocate_run(run_id)
        self.begin_run(run)
        return run

    def write_bytes(
        self,
        run: RunContext,
        relative_path: str,
        content: bytes,
    ) -> str:
        if run.state != "STAGING":
            raise RunManagerError(f"Cannot write to run in state {run.state}.")
        normalized = relative_path.replace("\\", "/")
        if normalized.startswith("/") or ".." in normalized.split("/"):
            raise ValueError("Run artifacts must stay inside the staging path.")
        destination = self.filesystem.join(run.staging_path, normalized)
        self.filesystem.write_bytes_exclusive(destination, content)
        return destination

    def write_json(
        self,
        run: RunContext,
        relative_path: str,
        value: Any,
    ) -> str:
        content = (
            json.dumps(
                value,
                ensure_ascii=False,
                indent=2,
                allow_nan=False,
            )
            + "\n"
        ).encode("utf-8")
        return self.write_bytes(run, relative_path, content)

    def publish(
        self,
        run: RunContext,
        validation: dict[str, Any],
        preflight_status: str,
    ) -> str:
        if run.state != "STAGING":
            raise RunManagerError(f"Cannot publish run in state {run.state}.")
        validation_status = validation.get("validation_status")
        if (
            validation.get("passed") is not True
            or validation_status not in PUBLISHABLE_STATUSES
            or preflight_status not in PUBLISHABLE_STATUSES
        ):
            raise RunManagerError(
                "Run publication requires passing structural validation and "
                "source-manifest preflight."
            )
        required_artifacts = (
            self.filesystem.join(run.staging_path, "nodes"),
            self.filesystem.join(
                run.staging_path,
                "edges",
                "internal",
            ),
            self.filesystem.join(
                run.staging_path,
                "reports",
                "input_validation.json",
            ),
            self.filesystem.join(
                run.staging_path,
                "reports",
                "graph_validation.json",
            ),
            self.filesystem.join(
                run.staging_path,
                "reports",
                "graph_stats.json",
            ),
            self.filesystem.join(
                run.staging_path,
                "reports",
                "spark_materialization_summary.json",
            ),
            self.filesystem.join(
                run.staging_path,
                "manifest",
                "graph_manifest.json",
            ),
        )
        missing_artifacts = [
            path for path in required_artifacts
            if not self.filesystem.exists(path)
        ]
        if missing_artifacts:
            LOGGER.error(
                "Incomplete graph run before publish: %s",
                json.dumps(
                    {
                        "filesystem_adapter": type(self.filesystem).__name__,
                        "resolved_staging_paths": required_artifacts,
                        "missing_paths": missing_artifacts,
                        "diagnostics": [
                            self.filesystem.diagnostics(path)
                            for path in required_artifacts
                        ],
                    },
                    ensure_ascii=False,
                ),
            )
            raise RunManagerError(
                "Cannot publish an incomplete graph run: "
                + ", ".join(missing_artifacts)
            )
        if self.filesystem.exists(run.published_path):
            raise RunConflictError(
                f"Published run already exists: {run.published_path}"
            )
        if not self.filesystem.exists(run.staging_path):
            raise RunManagerError(
                f"Staging path is missing: {run.staging_path}"
            )

        renamed = self.filesystem.rename(
            run.staging_path,
            run.published_path,
        )
        if not renamed or self.filesystem.exists(run.staging_path):
            raise RunManagerError(
                f"Atomic publish rename did not complete: "
                f"{run.staging_path} -> {run.published_path}"
            )
        if not self.filesystem.exists(run.published_path):
            raise RunManagerError(
                f"Publish destination is missing after rename: {run.published_path}"
            )

        run.state = "PUBLISHED"
        return run.published_path

    def fail(
        self,
        run: RunContext,
        status: str,
        reason: str,
        diagnostics: dict[str, Any] | None = None,
    ) -> str:
        if run.state != "STAGING":
            raise RunManagerError(f"Cannot fail run in state {run.state}.")
        if status not in {FAILED, BLOCKED}:
            raise ValueError(f"Failure status must be FAILED or BLOCKED: {status}")
        if self.filesystem.exists(run.failed_path):
            raise RunConflictError(f"Failed run already exists: {run.failed_path}")

        self.write_json(
            run,
            "failure.json",
            {
                "run_id": run.run_id,
                "status": status,
                "failed_at": utc_timestamp(),
                "reason": reason,
                "diagnostics": diagnostics or {},
            },
        )
        renamed = self.filesystem.rename(run.staging_path, run.failed_path)
        if not renamed or self.filesystem.exists(run.staging_path):
            raise RunManagerError(
                f"Unable to preserve failed run diagnostics: "
                f"{run.staging_path} -> {run.failed_path}"
            )
        if not self.filesystem.exists(run.failed_path):
            raise RunManagerError(
                f"Failed run directory is missing after rename: {run.failed_path}"
            )
        run.state = status
        return run.failed_path


def _blocked_result(
    path: str | None,
    reasons: list[str],
    sha256: str | None = None,
    manifest: dict[str, Any] | None = None,
) -> SourceManifestResult:
    return SourceManifestResult(
        status=BLOCKED,
        path=path,
        sha256=sha256,
        dataset_name=manifest.get("dataset_name") if manifest else None,
        dataset_version=manifest.get("dataset_version") if manifest else None,
        data_contract_version=(
            manifest.get("data_contract_version")
            if manifest
            else None
        ),
        reference_direction_status=(
            manifest.get("reference_direction_status")
            if manifest
            else None
        ),
        reference_direction_convention=(
            manifest.get("reference_direction_convention")
            if manifest
            else None
        ),
        reasons=reasons,
    )


def _resolve_manifest_output_path(
    filesystem: Any,
    manifest_parent: str,
    filename: str,
    entry: dict[str, Any],
) -> str:
    declared_path = entry.get("path", filename)
    if not isinstance(declared_path, str) or not declared_path:
        raise ValueError(f"{filename!r} has no valid manifest path.")

    normalized_path = declared_path.replace("\\", "/")
    if (
        re.match(r"^[A-Za-z]:/", normalized_path)
        or normalized_path.startswith("/")
        or urlparse(normalized_path).scheme
    ):
        return declared_path

    relative_path = PurePosixPath(normalized_path)
    if ".." in relative_path.parts:
        raise ValueError(f"Unsafe manifest output path: {declared_path!r}.")
    return filesystem.join(manifest_parent, *relative_path.parts)


def _validate_record(record: Any, dataset: str, line_number: int) -> str | None:
    if not isinstance(record, dict):
        return f"{dataset} line {line_number} must be a JSON object."

    required_keys = {
        "nodes": NODE_REQUIRED_COLUMNS,
        "edges": EDGE_REQUIRED_COLUMNS,
        "unresolved_references": UNRESOLVED_REQUIRED_COLUMNS,
    }[dataset]
    missing_keys = [key for key in required_keys if key not in record]
    if missing_keys:
        return (
            f"{dataset} line {line_number} is missing required key(s): "
            f"{', '.join(missing_keys)}."
        )
    if len(record) != len(required_keys):
        extra_keys = sorted(set(record).difference(required_keys))
        return f"{dataset} line {line_number} has unexpected keys: {', '.join(extra_keys)}."

    def is_string_or_null(key: str) -> bool:
        return record[key] is None or isinstance(record[key], str)

    def is_string_array(value: Any) -> bool:
        return isinstance(value, list) and all(
            isinstance(item, str) for item in value
        )

    if dataset != "nodes":
        for key in required_keys:
            value = record[key]
            if not isinstance(value, str):
                return (
                    f"{dataset} line {line_number} field {key!r} must be "
                    "a non-null string."
                )
            if dataset == "unresolved_references" and not value.strip():
                return f"{dataset} line {line_number} field {key!r} is blank."
        return None

    if not isinstance(record["paper_id"], str):
        return f"nodes line {line_number} field 'paper_id' must be a string."
    for key in ("title", "venue", "abstract", "extra_fields_json"):
        if not is_string_or_null(key):
            return (
                f"nodes line {line_number} field {key!r} must be "
                "a string or null."
            )
    if record["authors"] is not None and not is_string_array(record["authors"]):
        return (
            f"nodes line {line_number} field 'authors' must be an array "
            "of strings or null."
        )
    for key in ("year", "n_citation_source"):
        value = record[key]
        if value is not None and (
            not isinstance(value, int) or isinstance(value, bool)
        ):
            return (
                f"nodes line {line_number} field {key!r} must be "
                "an integer or null."
            )
    if not is_string_array(record["metadata_quality_flags"]):
        return (
            f"nodes line {line_number} field 'metadata_quality_flags' "
            "must be an array of strings."
        )
    return None


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"{value} is not valid JSON.")


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}.")
        result[key] = value
    return result


def _scan_jsonl(
    filesystem: Any,
    path: str,
    dataset: str,
) -> dict[str, Any]:
    """Kiểm định tệp JSONL theo luồng (UTF-8, LF, JSON object, đủ cột) đồng thời tính SHA-256 và số dòng."""
    digest = hashlib.sha256()
    byte_size = 0
    record_count = 0
    errors: list[str] = []
    line_buffer = bytearray()
    saw_cr = False

    def add_error(message: str) -> None:
        if len(errors) < 10:
            errors.append(message)

    def process_line(line: bytes, line_number: int) -> None:
        if line.startswith(b"\xef\xbb\xbf"):
            add_error(f"{dataset} contains a UTF-8 BOM on line {line_number}.")
            return
        if not line:
            add_error(f"{dataset} line {line_number} is empty.")
            return
        try:
            text = line.decode("utf-8")
        except UnicodeDecodeError as exc:
            add_error(
                f"{dataset} line {line_number} is not valid UTF-8: {exc}."
            )
            return
        try:
            record = json.loads(
                text,
                parse_constant=_reject_json_constant,
                object_pairs_hook=_unique_json_object,
            )
        except (json.JSONDecodeError, ValueError) as exc:
            add_error(
                f"{dataset} line {line_number} contains invalid JSON: {exc}."
            )
            return
        record_error = _validate_record(record, dataset, line_number)
        if record_error:
            add_error(record_error)

    for block in filesystem.iter_bytes(path):
        digest.update(block)
        byte_size += len(block)
        if b"\r" in block:
            saw_cr = True
        start = 0
        while True:
            newline = block.find(b"\n", start)
            if newline < 0:
                line_buffer.extend(block[start:])
                break
            line_buffer.extend(block[start:newline])
            record_count += 1
            process_line(bytes(line_buffer), record_count)
            line_buffer.clear()
            start = newline + 1

    if line_buffer:
        record_count += 1
        add_error(
            f"{dataset} line {record_count} is not terminated by LF."
        )
        process_line(bytes(line_buffer), record_count)
    if saw_cr:
        add_error(f"{dataset} contains CR bytes; only LF line endings are allowed.")

    return {
        "record_count": record_count,
        "byte_size": byte_size,
        "sha256": digest.hexdigest(),
        "errors": errors,
    }


def preflight_source_manifest(
    filesystem: Any,
    manifest_path: str | None,
    nodes_path: str | None,
    edges_path: str | None,
    supported_data_contract_versions: set[str],
    expected_data_contract_version: str | None = None,
    unresolved_references_path: str | None = None,
) -> SourceManifestResult:
    """Kiểm tra đầy đủ các trường bàn giao DE-07 theo tài liệu mà không suy diễn ngầm trạng thái phê duyệt."""
    if not manifest_path:
        return _blocked_result(
            None,
            ["Source manifest path was not supplied."],
        )
    try:
        manifest_exists = filesystem.exists(manifest_path)
    except Exception as exc:
        return _blocked_result(
            manifest_path,
            [f"Unable to check source manifest: {exc}"],
        )
    if not manifest_exists:
        return _blocked_result(
            manifest_path,
            [f"Source manifest does not exist: {manifest_path}"],
        )

    try:
        manifest_bytes = filesystem.read_bytes(manifest_path)
        manifest = json.loads(manifest_bytes.decode("utf-8-sig"))
    except Exception as exc:
        return _blocked_result(
            manifest_path,
            [f"Source manifest is unreadable or invalid JSON: {exc}"],
        )
    if not isinstance(manifest, dict):
        return _blocked_result(
            manifest_path,
            ["Source manifest root must be a JSON object."],
            hashlib.sha256(manifest_bytes).hexdigest(),
        )

    manifest_sha256 = hashlib.sha256(manifest_bytes).hexdigest()
    reasons: list[str] = []
    data_contract_version = manifest.get("data_contract_version")
    if (
        not isinstance(data_contract_version, str)
        or data_contract_version not in supported_data_contract_versions
    ):
        reasons.append(
            "Unsupported or missing data_contract_version: "
            f"{data_contract_version!r}."
        )
    if (
        expected_data_contract_version is not None
        and data_contract_version != expected_data_contract_version
    ):
        reasons.append(
            "Source manifest data_contract_version does not match the "
            f"requested version {expected_data_contract_version!r}."
        )

    direction_status = manifest.get("reference_direction_status")
    direction_convention = manifest.get("reference_direction_convention")
    if direction_status != "RESOLVED":
        reasons.append(
            "reference_direction_status must be RESOLVED; "
            f"found {direction_status!r}."
        )
    if direction_convention != EXPECTED_REFERENCE_DIRECTION:
        reasons.append(
            "reference_direction_convention must be "
            f"{EXPECTED_REFERENCE_DIRECTION!r}; found {direction_convention!r}."
        )
    if manifest.get("processing_status") != SUCCESS:
        reasons.append(
            "processing_status must be SUCCESS; "
            f"found {manifest.get('processing_status')!r}."
        )

    output_files = manifest.get("output_files")
    if not isinstance(output_files, list):
        reasons.append(
            "Unsupported or missing output_files structure; expected the "
            "producer's list of filename/record_count/byte_size/sha256 entries."
        )
        output_files = []

    entries: dict[str, dict[str, Any]] = {}
    for entry in output_files:
        if not isinstance(entry, dict) or not isinstance(
            entry.get("filename"),
            str,
        ):
            reasons.append("output_files contains an entry without a filename.")
            continue
        filename = entry["filename"]
        if filename in entries:
            reasons.append(f"Duplicate output_files entry for {filename!r}.")
        entries[filename] = entry

    manifest_parent = filesystem.parent(manifest_path)
    resolved_paths: dict[str, str] = {}
    expected_counts: dict[str, int] = {}
    checked_inputs: dict[str, dict[str, Any]] = {}
    for key, filename, supplied_path in (
        ("nodes", SOURCE_NODE_FILENAME, nodes_path),
        ("edges", SOURCE_EDGE_FILENAME, edges_path),
        (
            "unresolved_references",
            SOURCE_UNRESOLVED_FILENAME,
            unresolved_references_path,
        ),
    ):
        entry = entries.get(filename)
        if entry is None:
            reasons.append(
                f"Source manifest does not declare required canonical "
                f"dataset {filename!r}."
            )
            continue

        try:
            resolved_path = _resolve_manifest_output_path(
                filesystem,
                manifest_parent,
                filename,
                entry,
            )
        except ValueError as exc:
            reasons.append(str(exc))
            continue
        resolved_paths[key] = resolved_path

        if supplied_path:
            try:
                paths_match = (
                    filesystem.normalize(supplied_path)
                    == filesystem.normalize(resolved_path)
                )
            except Exception as exc:
                reasons.append(
                    f"Unable to compare the supplied {key} path: {exc}"
                )
                paths_match = False
            if not paths_match:
                reasons.append(
                    f"Input {key} path does not match the manifest-declared "
                    f"path: {supplied_path!r} != {resolved_path!r}."
                )
        try:
            path_exists = filesystem.exists(resolved_path)
        except Exception as exc:
            reasons.append(
                f"Unable to check manifest-declared {key} dataset: {exc}"
            )
            continue
        if not path_exists:
            reasons.append(
                f"Manifest-declared {key} dataset does not exist: {resolved_path}"
            )
            continue

        expected_size = entry.get("byte_size")
        if not isinstance(expected_size, int) or isinstance(expected_size, bool):
            reasons.append(f"{filename!r} has no valid byte_size.")

        expected_sha256 = entry.get("sha256")
        if not isinstance(expected_sha256, str) or not re.fullmatch(
            r"[0-9a-fA-F]{64}",
            expected_sha256,
        ):
            reasons.append(f"{filename!r} has no valid SHA-256.")

        expected_count = entry.get("record_count")
        if (
            not isinstance(expected_count, int)
            or isinstance(expected_count, bool)
            or expected_count < 0
        ):
            reasons.append(f"{filename!r} has no valid record_count.")
        try:
            scan = _scan_jsonl(filesystem, resolved_path, key)
        except Exception as exc:
            reasons.append(
                f"Unable to stream-validate {filename!r}: {exc}"
            )
            continue
        checked_inputs[key] = {
            "path": resolved_path,
            "file_count": 1,
            "byte_size": scan["byte_size"],
            "record_count": scan["record_count"],
            "sha256": scan["sha256"],
        }

        if isinstance(expected_size, int) and not isinstance(expected_size, bool):
            if scan["byte_size"] != expected_size:
                reasons.append(
                    f"{filename!r} byte_size does not match its manifest."
                )
        if isinstance(expected_sha256, str) and re.fullmatch(
            r"[0-9a-fA-F]{64}",
            expected_sha256,
        ):
            if scan["sha256"].lower() != expected_sha256.lower():
                reasons.append(
                    f"{filename!r} SHA-256 does not match its manifest."
                )
        if (
            isinstance(expected_count, int)
            and not isinstance(expected_count, bool)
            and expected_count >= 0
        ):
            if scan["record_count"] != expected_count:
                reasons.append(
                    f"{filename!r} record_count does not match its manifest."
                )
            expected_counts[key] = expected_count
        reasons.extend(scan["errors"])

    if reasons:
        return _blocked_result(
            manifest_path,
            reasons,
            manifest_sha256,
            manifest,
        )

    known_warnings = manifest.get("known_warnings")
    if not isinstance(known_warnings, list) or not all(
        isinstance(warning, str) for warning in known_warnings
    ):
        return _blocked_result(
            manifest_path,
            ["known_warnings must be a list of strings when present."],
            manifest_sha256,
            manifest,
        )

    return SourceManifestResult(
        status=PASS_WITH_WARNINGS if known_warnings else SUCCESS,
        path=manifest_path,
        sha256=manifest_sha256,
        nodes_path=resolved_paths["nodes"],
        edges_path=resolved_paths["edges"],
        unresolved_references_path=resolved_paths["unresolved_references"],
        expected_node_count=expected_counts["nodes"],
        expected_edge_count=expected_counts["edges"],
        expected_unresolved_reference_count=expected_counts[
            "unresolved_references"
        ],
        checked_inputs=checked_inputs,
        dataset_name=manifest.get("dataset_name"),
        dataset_version=manifest.get("dataset_version"),
        data_contract_version=data_contract_version,
        reference_direction_status=direction_status,
        reference_direction_convention=direction_convention,
        warnings=list(known_warnings),
    )


def get_execution_environment(spark: Any) -> dict[str, str | None]:
    """Thu thập phiên bản Spark/Hadoop/Python và `application_id` từ runtime đang chạy."""
    try:
        spark_version = spark.version
    except Exception:
        spark_version = None
    try:
        hadoop_version = (
            spark.sparkContext._jvm
            .org.apache.hadoop.util.VersionInfo.getVersion()
        )
    except Exception:
        hadoop_version = None
    try:
        application_id = spark.sparkContext.applicationId
    except Exception:
        application_id = None

    return {
        "spark_version": spark_version,
        "hadoop_version": hadoop_version,
        "python_version": platform.python_version() or sys.version,
        "application_id": application_id,
    }


def build_graph_manifest(
    *,
    graph_contract_version: str,
    data_contract_version: str | None,
    run_id: str,
    created_at: str,
    code_revision: str | None,
    reference_direction_status: str,
    reference_direction_convention: str,
    source_manifest_path: str | None,
    source_manifest_sha256: str | None,
    nodes_input_path: str | None,
    edges_input_path: str | None,
    unresolved_references_input_path: str | None,
    nodes_output_path: str | None,
    edges_output_path: str | None,
    execution_environment: dict[str, str | None],
    counts: dict[str, int | None],
    validation_status: str,
) -> dict[str, Any]:
    """Tạo graph manifest cho lượt chạy đạt chuẩn hoặc manifest chẩn đoán tường minh khi bị chặn/thất bại."""
    statuses = {SUCCESS, PASS_WITH_WARNINGS, FAILED, BLOCKED}
    if validation_status not in statuses:
        raise ManifestBlockedError(
            [f"Unknown validation status: {validation_status!r}."]
        )
    publishable = validation_status in PUBLISHABLE_STATUSES
    reasons: list[str] = []
    required_strings = {
        "graph_contract_version": graph_contract_version,
        "run_id": run_id,
        "created_at": created_at,
    }
    if publishable:
        required_strings.update(
            {
                "code_revision": code_revision,
                "data_contract_version": data_contract_version,
                "source_manifest.path": source_manifest_path,
                "source_manifest.sha256": source_manifest_sha256,
                "inputs.nodes_path": nodes_input_path,
                "inputs.edges_path": edges_input_path,
                "inputs.unresolved_references_path": (
                    unresolved_references_input_path
                ),
                "outputs.nodes_path": nodes_output_path,
                "outputs.edges_path": edges_output_path,
            }
        )
    for name, value in required_strings.items():
        if not isinstance(value, str) or not value:
            reasons.append(f"Required manifest value is missing: {name}.")
    if (
        source_manifest_sha256 is not None
        and (
            not isinstance(source_manifest_sha256, str)
            or not re.fullmatch(r"[0-9a-fA-F]{64}", source_manifest_sha256)
        )
    ):
        reasons.append("source_manifest.sha256 is not a valid SHA-256.")
    if publishable:
        if not isinstance(code_revision, str) or not re.fullmatch(
            GIT_SHA_PATTERN,
            code_revision,
        ):
            reasons.append("code_revision must be a valid Git commit SHA.")
        else:
            try:
                validate_run_id(run_id, code_revision)
            except RunManagerError as exc:
                reasons.append(str(exc))

    required_environment = (
        "spark_version",
        "hadoop_version",
        "python_version",
        "application_id",
    )
    for name in required_environment:
        value = execution_environment.get(name)
        if publishable and (not isinstance(value, str) or not value):
            reasons.append(
                f"Required runtime metadata is unavailable: {name}."
            )
        elif value is not None and not isinstance(value, str):
            reasons.append(f"Runtime metadata has an invalid value: {name}.")

    required_counts = (
        "node_count",
        "candidate_edge_count",
        "valid_edge_count",
        "published_edge_count",
    )
    for name in required_counts:
        value = counts.get(name)
        if publishable and (
            not isinstance(value, int)
            or isinstance(value, bool)
            or value < 0
        ):
            reasons.append(f"Required manifest count is unavailable: {name}.")
        elif value is not None and (
            not isinstance(value, int)
            or isinstance(value, bool)
            or value < 0
        ):
            reasons.append(f"Manifest count has an invalid value: {name}.")

    if publishable and reference_direction_status != "RESOLVED":
        reasons.append("Reference direction is not RESOLVED.")
    if publishable and (
        reference_direction_convention != EXPECTED_REFERENCE_DIRECTION
    ):
        reasons.append("Reference direction convention is not supported.")
    if reasons:
        raise ManifestBlockedError(reasons)

    return {
        "graph_contract_version": graph_contract_version,
        "data_contract_version": data_contract_version,
        "run_id": run_id,
        "created_at": created_at,
        "code_revision": code_revision,
        "reference_direction_status": reference_direction_status,
        "reference_direction_convention": reference_direction_convention,
        "source_manifest": {
            "path": source_manifest_path,
            "sha256": source_manifest_sha256,
        },
        "inputs": {
            "nodes_path": nodes_input_path,
            "edges_path": edges_input_path,
            "unresolved_references_path": (
                unresolved_references_input_path
            ),
            "nodes_format": "jsonl",
            "edges_format": "jsonl",
            "unresolved_references_format": "jsonl",
        },
        "outputs": {
            "nodes_path": nodes_output_path,
            "edges_path": edges_output_path,
            "nodes_format": "jsonl",
            "edges_format": "jsonl",
        },
        "execution_environment": {
            name: execution_environment.get(name)
            for name in required_environment
        },
        "counts": {name: counts.get(name) for name in required_counts},
        "validation_status": validation_status,
    }


def serialize_graph_manifest(manifest: dict[str, Any]) -> bytes:
    """Tuần tự hóa graph manifest thành JSON UTF-8 có ký tự xuống dòng kết thúc tệp."""
    return (
        json.dumps(
            manifest,
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
