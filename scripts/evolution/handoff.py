"""Tiện ích đọc manifest và chuẩn hóa đường dẫn dùng chung giữa pipeline và dashboard không cần Spark."""

import json
import posixpath
import re
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlparse, urlunparse
from urllib.request import url2pathname

from scripts.evolution import SCHEMA_VERSION

_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:[\\/]")


def normalize_path(value: str) -> str:
    """Chuẩn hóa đường dẫn cục bộ, `file://` URI hoặc `hdfs://` URI; xử lý an toàn ký tự ổ đĩa Windows."""
    if _WINDOWS_DRIVE_RE.match(value):
        return str(Path(value).resolve())
    parsed = urlparse(value)
    if parsed.scheme == "hdfs":
        return urlunparse(parsed._replace(path=posixpath.normpath(parsed.path)))
    if parsed.scheme not in ("", "file"):
        raise ValueError(f"Unsupported filesystem scheme: {parsed.scheme}")
    if parsed.scheme == "file" and parsed.netloc not in ("", "localhost"):
        raise ValueError("Only local file URIs are supported")
    raw_local = url2pathname(unquote(parsed.path)) if parsed.scheme else value
    return str(Path(raw_local).resolve())


def resolve_path(parent_file: str, value: str) -> str:
    """Phân giải đường dẫn tương đối theo tệp manifest cha, bảo toàn authority của HDFS nếu có."""
    if _WINDOWS_DRIVE_RE.match(value) or urlparse(value).scheme or value.startswith("/"):
        # Đường dẫn HDFS tuyệt đối dạng `/...` kế thừa scheme và authority (host:port) từ manifest cha.
        if value.startswith("/") and parent_file.startswith("hdfs:"):
            return urlunparse(urlparse(parent_file)._replace(path=posixpath.normpath(value)))
        return normalize_path(value)
    if parent_file.startswith("hdfs:"):
        parsed = urlparse(parent_file)
        return urlunparse(parsed._replace(path=posixpath.normpath(posixpath.join(posixpath.dirname(parsed.path), value))))
    return str((Path(normalize_path(parent_file)).parent / value).resolve())


def read_bytes(path: str, max_bytes: int = 16 * 1024 * 1024) -> bytes:
    path = normalize_path(path)
    if path.startswith("hdfs:"):
        size = int(subprocess.run(["hdfs", "dfs", "-stat", "%b", path],
                                  check=True, capture_output=True, text=True, timeout=30).stdout.strip())
        if size > max_bytes:
            raise ValueError(f"Artifact exceeds {max_bytes} bytes: {path}")
        data = subprocess.run(["hdfs", "dfs", "-cat", path], check=True,
                              capture_output=True, timeout=60).stdout
    else:
        if Path(path).stat().st_size > max_bytes:
            raise ValueError(f"Artifact exceeds {max_bytes} bytes: {path}")
        with Path(path).open("rb") as source:
            data = source.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise ValueError(f"Artifact exceeds {max_bytes} bytes: {path}")
    return data


def path_exists(path: str) -> bool:
    path = normalize_path(path)
    if path.startswith("hdfs:"):
        return subprocess.run(["hdfs", "dfs", "-test", "-e", path],
                              capture_output=True, timeout=30).returncode == 0
    return Path(path).exists()


def read_json(path: str) -> dict:
    value = json.loads(read_bytes(path))
    if not isinstance(value, dict):
        raise ValueError("Expected a JSON object")
    return value


def require_version(document: dict) -> None:
    if document.get("schema_version") != SCHEMA_VERSION:
        raise ValueError(f"Unsupported evolution schema_version: {document.get('schema_version')}")
