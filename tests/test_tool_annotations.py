# -*- coding: utf-8 -*-
"""
Tests for MCP tool annotations -- the "locked-down by design" claim made
machine-readable. Clients surface readOnlyHint/destructiveHint in
permission prompts, so every tool declares its class deliberately and the
matrix below covers all of them.

Run with: uv run python -m pytest tests/test_tool_annotations.py -v
"""

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from screaming_frog_mcp.server import mcp

READ_ONLY = dict(readOnlyHint=True, openWorldHint=False)
LOCAL_WRITE = dict(readOnlyHint=False, destructiveHint=False, openWorldHint=False)
DESTRUCTIVE = dict(readOnlyHint=False, destructiveHint=True, idempotentHint=True,
                   openWorldHint=False)

EXPECTED = {
    "sf_capabilities": READ_ONLY,
    "sf_check": READ_ONLY,
    "list_crawl_files": READ_ONLY,
    "read_crawl_data": READ_ONLY,
    "aggregate_crawl_data": READ_ONLY,
    "storage_summary": READ_ONLY,
    # export writes files, and loading a crawl with a newer SF migrates it
    "export_crawl_file": LOCAL_WRITE,
    "compare_crawl_files": LOCAL_WRITE,
    # it fetches the external web
    # terminates a crawl process / deletes a crawl; calling again changes nothing
}


def _tools_by_name():
    tools = asyncio.run(mcp.list_tools())
    return {t.name: t for t in tools}


def test_exactly_the_eight_community_tools():
    assert len(EXPECTED) == 8
    assert set(_tools_by_name()) == set(EXPECTED)


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_annotations(name):
    ann = _tools_by_name()[name].annotations
    assert ann is not None, f"{name} has no annotations"
    for hint, value in EXPECTED[name].items():
        assert getattr(ann, hint) is value, f"{name}.{hint} should be {value}"
