"""Công cụ thiết lập và chẩn đoán môi trường đa nền tảng cho thành viên phát triển.

Cách dùng:
    python scripts/setup_env.py                # Tạo .venv (nếu chưa có), cài dependency test, chạy pytest
    python scripts/setup_env.py --with-spark   # Cài thêm PySpark và kiểm tra Java
    python scripts/setup_env.py --check        # Chỉ in thông tin chẩn đoán môi trường, không cài đặt
"""

from __future__ import annotations

import argparse
import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_VENV_DIR = REPO_ROOT / ".venv"


def _venv_python(venv_dir: Path) -> Path:
    if os.name == "nt":
        return venv_dir / "Scripts" / "python.exe"
    return venv_dir / "bin" / "python"


def _run(
    cmd: list[str], *, check: bool = True, timeout: int | None = None
) -> subprocess.CompletedProcess[str]:
    print(f"+ {' '.join(cmd)}")
    return subprocess.run(cmd, cwd=REPO_ROOT, check=check, timeout=timeout)


def _check_python_version() -> None:
    if sys.version_info < (3, 11):
        raise SystemExit(
            f"Python 3.11+ is required, found {sys.version.split()[0]}."
        )


def _print_diagnostics(python_exe: Path) -> None:
    print("=== Environment Diagnostics ===")
    print(f"Repo root : {REPO_ROOT}")
    print(f"Python    : {python_exe}")
    _run([str(python_exe), "--version"], check=False)

    java_path = shutil.which("java")
    print(f"Java      : {java_path or 'not found'}")
    if java_path:
        try:
            _run([java_path, "-version"], check=False, timeout=5)
        except subprocess.TimeoutExpired:
            print("Java      : timed out checking version")

    check_code = (
        "import importlib.util; "
        "pkgs = ['pytest', 'yaml', 'pyspark']; "
        "print({p: importlib.util.find_spec(p) is not None for p in pkgs})"
    )
    _run([str(python_exe), "-c", check_code], check=False)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Set up local Python/test environment for citation-network-analytics."
    )
    parser.add_argument(
        "--with-spark",
        action="store_true",
        help="Install PySpark in addition to lightweight test dependencies.",
    )
    parser.add_argument(
        "--no-venv",
        action="store_true",
        help="Install into the current Python interpreter instead of creating .venv.",
    )
    parser.add_argument(
        "--skip-tests",
        action="store_true",
        help="Skip running pytest after installation.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Only check and print environment diagnostics without modifying anything.",
    )
    args = parser.parse_args(argv)

    _check_python_version()

    if args.check:
        target_python = (
            _venv_python(DEFAULT_VENV_DIR)
            if DEFAULT_VENV_DIR.exists()
            else Path(sys.executable)
        )
        _print_diagnostics(target_python)
        return 0

    if args.no_venv:
        target_python = Path(sys.executable)
    else:
        if not DEFAULT_VENV_DIR.exists():
            print(f"Creating virtual environment at {DEFAULT_VENV_DIR}...")
            _run([sys.executable, "-m", "venv", str(DEFAULT_VENV_DIR)])
        target_python = _venv_python(DEFAULT_VENV_DIR)
        if not target_python.exists():
            raise SystemExit(f"Virtualenv Python not found at {target_python}")

    req_file = (
        REPO_ROOT / "requirements-spark.txt"
        if args.with_spark
        else REPO_ROOT / "requirements-test.txt"
    )
    _run([str(target_python), "-m", "pip", "install", "--upgrade", "pip"])
    _run([str(target_python), "-m", "pip", "install", "-r", str(req_file)])

    if args.with_spark and shutil.which("java") is None:
        print(
            "WARNING: 'java' was not found in PATH. Java 11 or 17 is required to run PySpark tests.",
            file=sys.stderr,
        )

    _print_diagnostics(target_python)

    if not args.skip_tests:
        pytest_cmd = [str(target_python), "-m", "pytest", "-v"]
        if not args.with_spark and importlib.util.find_spec("pyspark") is None:
            # Bỏ qua các bộ test phụ thuộc PySpark khi môi trường chưa yêu cầu hoặc chưa cài Spark.
            pytest_cmd.extend(
                [
                    "--ignore=tests/graph/test_validation.py",
                    "--ignore=tests/graph/test_stats.py",
                    "--ignore=tests/graph/test_pipeline_integration.py",
                    "--ignore=tests/analytics/test_analytics.py",
                    "--ignore=tests/evolution/test_spark_transformations.py",
                ]
            )
        _run(pytest_cmd)

    print("\nSetup complete.")
    if not args.no_venv:
        if os.name == "nt":
            print(r"Activate venv with: .\.venv\Scripts\Activate.ps1")
        else:
            print("Activate venv with: source .venv/bin/activate")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
