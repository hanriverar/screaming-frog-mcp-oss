# -*- coding: utf-8 -*-
"""Regression test: the MCP SDK must stay on v1.

The server imports `mcp.server.fastmcp.FastMCP`, which MCP SDK 2.x removed.
Without an upper bound, a fresh install resolves 2.x and the server dies at
import time. Guard both the declared constraint and the installed version.
"""

import re
from importlib.metadata import version
from pathlib import Path

import pytest

import tomllib

ROOT = Path(__file__).resolve().parents[1]


def _mcp_constraint():
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    for dep in data["project"]["dependencies"]:
        if re.match(r"^mcp\b", dep):
            return dep
    pytest.fail("mcp is not declared in pyproject dependencies")


def test_pyproject_pins_mcp_below_2():
    assert "<2" in _mcp_constraint()


def test_pyproject_still_allows_1_30():
    assert ">=1.30" in _mcp_constraint()


def test_requirements_matches_pyproject():
    reqs = (ROOT / "requirements.txt").read_text(encoding="utf-8")
    assert "mcp>=1.30,<2" in reqs


def test_lockfile_matches_pyproject():
    """uv.lock records the declared specifier; a stale lock silently ships 2.x.

    CI runs `uv sync`, which re-locks from pyproject, so a stale lock does not
    fail the build on its own -- it just means the committed lock no longer
    describes what gets installed.
    """
    lock = ROOT / "uv.lock"
    if not lock.exists():
        pytest.skip("no uv.lock in this checkout")
    locked = re.findall(
        r'\{ name = "mcp", specifier = "([^"]+)" \}',
        lock.read_text(encoding="utf-8"),
    )
    assert locked, "uv.lock does not record an mcp specifier"
    for spec in locked:
        assert "<2" in spec, f"uv.lock is stale: mcp specifier is {spec!r}"


def test_installed_mcp_is_v1():
    assert int(version("mcp").split(".")[0]) == 1


def test_fastmcp_v1_api_importable():
    from mcp.server.fastmcp import FastMCP  # noqa: F401
