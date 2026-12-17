"""Architecture guards for the Phase 19C shared query core."""

import subprocess
import sys

import screaming_frog_mcp.server as server
from screaming_frog_mcp.core import query


def test_server_reexports_shared_query_primitives():
    """Existing server observation points must remain compatibility aliases."""
    assert server.FILTER_MODES is query.FILTER_MODES
    assert server._NUMERIC_FILTER_OPS is query.NUMERIC_FILTER_OPS
    assert server._PLAIN_NUMBER_HINT is query.PLAIN_NUMBER_HINT
    assert server._CompiledFilter is query.CompiledFilter
    assert server._compile_filter is query.compile_filter
    assert server._filter_matches is query.filter_matches
    assert server._normalize_sort_text is query.normalize_sort_text
    assert server._parse_plain_number is query.parse_plain_number
    assert server._sort_key is query.sort_key
    assert server._disambiguate_headers is query.disambiguate_headers
    assert server._dict_reader is query.dict_reader
    assert server._row_matches is query.row_matches


def test_core_query_import_does_not_load_mcp_adapter():
    """A future Hub must be able to import core query logic without FastMCP."""
    code = (
        "import sys; "
        "import screaming_frog_mcp.core.query; "
        "assert 'screaming_frog_mcp.server' not in sys.modules; "
        "assert 'mcp.server.fastmcp' not in sys.modules"
    )
    completed = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
