"""Packaging / Python 3.8 compatibility checks."""

from __future__ import annotations

import ast
import os
import subprocess
import sys

import pytest

import golog


def _source_root() -> str:
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))


def _python_files():
    root = _source_root()
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [name for name in dirnames if name != "__pycache__"]
        for filename in filenames:
            if filename.endswith(".py"):
                yield os.path.join(dirpath, filename)


def test_every_source_file_parses_as_python38():
    files = list(_python_files())
    assert files
    for path in files:
        with open(path, "r", encoding="utf-8") as handle:
            source = handle.read()
        # Reject syntax newer than 3.8 (match statements, PEP 604 unions in
        # runtime positions, ...).
        ast.parse(source, filename=path, feature_version=(3, 8))


def test_py_typed_marker_is_installed():
    package_dir = os.path.dirname(golog.__file__)
    assert os.path.exists(os.path.join(package_dir, "py.typed"))


def test_metadata_version_matches():
    from importlib import metadata

    try:
        installed = metadata.version("golog-sdk")
    except metadata.PackageNotFoundError:  # pragma: no cover - not installed
        pytest.skip("golog-sdk is not installed")
    assert installed == golog.__version__


def test_core_import_pulls_no_frameworks():
    code = (
        "import sys; import golog;"
        "assert not ({'flask','django','fastapi','starlette','requests','httpx','aiohttp'}"
        " & set(sys.modules)), sorted(set(sys.modules));"
        "print('ok')"
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [os.path.join(_source_root()), env.get("PYTHONPATH", "")]
    )
    result = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, timeout=60
    )
    assert result.returncode == 0, result.stderr.decode()
    assert b"ok" in result.stdout


def test_handler_types():
    import logging

    assert issubclass(golog.Handler, logging.Handler)
    assert issubclass(golog.TraceLogFilter, logging.Filter)


def test_pyproject_declares_extras():
    tomllib = pytest.importorskip("tomllib")

    path = os.path.join(os.path.dirname(__file__), "..", "pyproject.toml")
    with open(path, "rb") as handle:
        document = tomllib.load(handle)
    extras = document["project"]["optional-dependencies"]
    for name in ("flask", "django", "fastapi", "requests", "httpx", "aiohttp", "test"):
        assert name in extras, name
    assert document["project"]["requires-python"] == ">=3.8"
    assert document["project"]["name"] == "golog-sdk"
