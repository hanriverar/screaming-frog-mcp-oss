"""Phase 19C3: characterization + architecture guards for record classification.

The characterization tests pin the CURRENT behavior of the server-level snapshot
record classifiers (quirks included). They were written and proven green against
the unmodified implementation before any code moved, and they exercise the
server compatibility names, so they keep certifying the MCP-facing surface.
"""

import ast
import subprocess
import sys

import pytest

import screaming_frog_mcp.server as server
from screaming_frog_mcp.core import classification


def _chain(n):
    """n redirect edges: u0 -> u1 -> ... -> un (un is not itself a redirect)."""
    return {f"u{i}": f"u{i + 1}" for i in range(n)}


def _cycle(n):
    """n redirect edges forming one cycle: c0 -> c1 -> ... -> c(n-1) -> c0."""
    return {f"c{i}": f"c{(i + 1) % n}" for i in range(n)}


# --- HTTP status classes --------------------------------------------------------

@pytest.mark.parametrize("code, error, redirect, success", [
    (None, False, False, False),
    (0, True, False, False),       # no response counts as an HTTP error
    (199, False, False, False),
    (200, False, False, True),
    (299, False, False, True),
    (300, False, True, False),
    (399, False, True, False),
    (400, True, False, False),
    (599, True, False, False),
    (600, False, False, False),
])
def test_http_status_class_boundaries(code, error, redirect, success):
    assert server._is_http_error(code) is error
    assert server._is_redirect(code) is redirect
    assert server._is_success(code) is success


# --- _compare_int ---------------------------------------------------------------

@pytest.mark.parametrize("value, expected", [
    (None, None), ("", None), (" ", None),
    ("12", 12), (" 12 ", 12), ("\t7\n", 7), ("-5", -5), ("+7", 7),
    ("3.0", None), ("abc", None), ("12abc", None), ("0x10", None),
    ("1_000", 1000),               # int() accepts digit-group underscores
    ("٣", 3),                 # int() accepts non-ASCII Unicode digits
    ("\x1c12\x1f", 12),            # str.strip() removes separators int() alone rejects
    (5, 5), (3.7, None),
])
def test_compare_int_parsing(value, expected):
    assert server._compare_int(value) == expected


# --- noindex --------------------------------------------------------------------

@pytest.mark.parametrize("directive, expected", [
    ("noindex", True), ("NOINDEX", True), ("NoIndex", True),
    ("noindex, nofollow", True), ("nofollow,noindex", True),
    ("googlebot: noindex", True), ("(noindex)", True),
    ("x-noindex", False), ("noindex-x", False), ("noindexed", False),
    ("Xnoindex", False), ("noindex1", False), ("none", False), ("no index", False),
])
@pytest.mark.parametrize("channel", ["meta_robots", "x_robots"])
def test_noindex_token_per_robots_channel(channel, directive, expected):
    assert server._has_noindex({channel: directive}) is expected


def test_noindex_absent_or_on_an_unrelated_field():
    assert server._has_noindex({}) is False
    assert server._has_noindex({"title": "noindex", "meta_robots": "", "x_robots": "all"}) is False


def test_noindex_does_not_tolerate_a_none_directive():
    with pytest.raises(TypeError):
        server._has_noindex({"meta_robots": None})


# --- near duplicates ------------------------------------------------------------

@pytest.mark.parametrize("record, fields, expected", [
    ({"near_duplicates": "1"}, {"near_duplicates"}, True),
    ({"near_duplicates": " 2 "}, {"near_duplicates"}, True),
    ({"near_duplicates": "0"}, {"near_duplicates"}, False),
    ({"near_duplicates": "-1"}, {"near_duplicates"}, False),
    ({"near_duplicates": ""}, {"near_duplicates"}, False),
    ({"near_duplicates": "abc"}, {"near_duplicates"}, False),
    ({}, {"near_duplicates"}, False),
    ({"similarity": "95%"}, {"similarity"}, True),
    ({"similarity": ""}, {"similarity"}, False),
    ({"similarity": None}, {"similarity"}, False),
    ({"near_duplicates": "0", "similarity": "x"}, {"near_duplicates", "similarity"}, True),
    ({"near_duplicates": "3", "similarity": "90%"}, set(), False),   # gated by fields
    ({"similarity": "90%"}, ["similarity"], True),                     # any container works
])
def test_near_duplicate_evidence(record, fields, expected):
    assert server._is_near_duplicate(record, fields) is expected


# --- exact duplicates -----------------------------------------------------------

def test_exact_duplicate_members():
    records = {
        "a": {"hash": "h1"}, "b": {"hash": "h1"},                   # group of 2
        "c": {"hash": "h2"}, "d": {"hash": "h2"}, "e": {"hash": "h2"},  # group of 3
        "f": {"hash": "solo"},                                       # singleton
        "g": {"hash": ""}, "h": {"hash": ""},                        # blank never groups
        "i": {}, "j": {},                                            # missing never groups
        "k": {"hash": None}, "l": {"hash": None},                    # None never groups
    }
    members = server._exact_duplicate_members(records)
    assert type(members) is set
    assert members == {"a", "b", "c", "d", "e"}
    assert server._exact_duplicate_members({}) == set()


# --- redirect graph -------------------------------------------------------------

def test_redirect_edges_selection_and_order():
    records = {
        "z": {"status_code": "301", "redirect_url": "t1"},
        "a": {"status_code": " 302 ", "redirect_url": "t2"},
        "m": {"status_code": "200", "redirect_url": "t3"},   # not a redirect
        "n": {"status_code": "301", "redirect_url": ""},     # no target
        "o": {"status_code": "abc", "redirect_url": "t4"},   # unparseable status
        "p": {"redirect_url": "t5"},                          # no status
        "q": {"status_code": "300", "redirect_url": "t6"},
        "r": {"status_code": "399", "redirect_url": "t7"},
        "s": {"status_code": "400", "redirect_url": "t8"},
    }
    edges = server._redirect_edges(records)
    assert type(edges) is dict
    assert list(edges.items()) == [("z", "t1"), ("a", "t2"), ("q", "t6"), ("r", "t7")]


def test_single_redirect_is_neither_chain_nor_loop():
    assert server._redirect_chains_and_loops(_chain(1)) == (set(), set())
    assert server._redirect_chains_and_loops({}) == (set(), set())


@pytest.mark.parametrize("n", [2, 9, 10, 11, 12])
def test_linear_chain_starts_are_chains_around_the_hop_bound(n):
    chains, loops = server._redirect_chains_and_loops(_chain(n))
    assert chains == {f"u{i}" for i in range(n - 1)}      # every start with >= 2 hops
    assert loops == set()


@pytest.mark.parametrize("n", [1, 2, 9])
def test_cycles_shorter_than_the_hop_bound_are_loops(n):
    chains, loops = server._redirect_chains_and_loops(_cycle(n))
    assert (chains, loops) == (set(), set(_cycle(n)))


@pytest.mark.parametrize("n", [10, 11, 12, 25])
def test_cycles_at_or_beyond_the_hop_bound_are_reported_as_chains(n):
    """Current behavior, pinned: the bounded walk stops before revisiting a node."""
    chains, loops = server._redirect_chains_and_loops(_cycle(n))
    assert (chains, loops) == (set(_cycle(n)), set())


def test_tail_into_a_loop_marks_the_tail_start_as_a_loop():
    assert server._redirect_chains_and_loops({"t": "a", "a": "b", "b": "a"}) == (set(), {"t", "a", "b"})


def test_redirect_graph_return_types():
    result = server._redirect_chains_and_loops(_chain(3))
    assert type(result) is tuple and all(type(part) is set for part in result)


# --- dynamic COMPARE_MAX_HOPS (server observation point) ------------------------

def test_default_hop_bound_is_ten():
    assert server.COMPARE_MAX_HOPS == 10


def test_patching_server_hop_bound_changes_traversal(monkeypatch):
    assert server._redirect_chains_and_loops(_cycle(5)) == (set(), set(_cycle(5)))
    monkeypatch.setattr(server, "COMPARE_MAX_HOPS", 3)
    assert server._redirect_chains_and_loops(_cycle(5)) == (set(_cycle(5)), set())


def _loop_snapshots(n):
    """AFTER has an n-URL redirect cycle that BEFORE did not have."""
    urls = [f"https://example.com/{i}" for i in range(n)]
    before = {u: {"address": u, "status_code": "200", "redirect_url": ""} for u in urls}
    after = {u: {"address": u, "status_code": "301", "redirect_url": urls[(i + 1) % n]}
             for i, u in enumerate(urls)}
    fields = {"address", "status_code", "redirect_url"}
    return before, after, fields, fields


def test_patching_server_hop_bound_changes_compare_snapshots(monkeypatch):
    """The server call site (_compare_snapshots) honours the patched bound too."""
    regressions = server._compare_snapshots(*_loop_snapshots(5), 10)[0]
    assert "  New redirect loops: 5" in regressions
    assert "  New redirect chains: 0" in regressions
    monkeypatch.setattr(server, "COMPARE_MAX_HOPS", 3)
    regressions = server._compare_snapshots(*_loop_snapshots(5), 10)[0]
    assert "  New redirect chains: 5" in regressions
    assert "  New redirect loops: 0" in regressions


# --- _ROBOTS_FIELDS is one shared mapping, observed by reference ----------------

def test_robots_fields_mapping_is_shared_by_reference(monkeypatch):
    """_has_noindex and _compare_snapshots's noindex gating read the same object."""
    assert server._ROBOTS_FIELDS == {"meta_robots": "Meta Robots 1", "x_robots": "X-Robots-Tag 1"}
    monkeypatch.setitem(server._ROBOTS_FIELDS, "extra_robots", "Extra Robots 1")
    assert server._has_noindex({"extra_robots": "noindex"}) is True
    fields = {"address", "meta_robots", "x_robots"}          # lacks the new channel
    unavailable = server._compare_snapshots({}, {}, fields, fields, 10)[3]
    assert any("before lacks Extra Robots 1" in line for line in unavailable)


# --- architecture guards (added after the extraction) ---------------------------

IDENTITY_ALIASES = {
    "_classify_indexability": "classify_indexability",
    "_compare_int": "compare_int",
    "_is_http_error": "is_http_error",
    "_is_redirect": "is_redirect",
    "_is_success": "is_success",
    "_has_noindex": "has_noindex",
    "_is_near_duplicate": "is_near_duplicate",
    "_exact_duplicate_members": "exact_duplicate_members",
    "_redirect_edges": "redirect_edges",
    "_NOINDEX_TOKEN": "NOINDEX_TOKEN",
    "_ROBOTS_FIELDS": "ROBOTS_FIELDS",
}


@pytest.mark.parametrize("server_name, core_name", sorted(IDENTITY_ALIASES.items()))
def test_server_names_are_identity_aliases_of_core(server_name, core_name):
    assert getattr(server, server_name) is getattr(classification, core_name)


def test_hop_bound_default_comes_from_core():
    assert server.COMPARE_MAX_HOPS == classification.MAX_REDIRECT_HOPS == 10


def test_robots_fields_is_one_shared_mapping_object(monkeypatch):
    assert server._ROBOTS_FIELDS is classification.ROBOTS_FIELDS
    monkeypatch.setitem(server._ROBOTS_FIELDS, "extra_robots", "Extra Robots 1")
    assert classification.has_noindex({"extra_robots": "noindex"}) is True


def test_redirect_walk_is_a_compatibility_wrapper_not_an_alias(monkeypatch):
    """Documented 19C3 exception: identity would freeze the bound at import time."""
    assert server._redirect_chains_and_loops is not classification.redirect_chains_and_loops
    seen = []

    def spy(edges, max_hops=classification.MAX_REDIRECT_HOPS):
        seen.append(max_hops)
        return classification.redirect_chains_and_loops(edges, max_hops)

    monkeypatch.setattr(server, "redirect_chains_and_loops", spy)
    server._redirect_chains_and_loops(_cycle(5))
    monkeypatch.setattr(server, "COMPARE_MAX_HOPS", 4)
    server._redirect_chains_and_loops(_cycle(5))
    assert seen == [10, 4]                      # the server bound is read at call time


def test_core_redirect_walk_defaults_and_explicit_bound():
    assert classification.redirect_chains_and_loops(_cycle(10)) == (set(_cycle(10)), set())
    assert classification.redirect_chains_and_loops(_cycle(10), 11) == (set(), set(_cycle(10)))
    for edges in (_chain(12), _cycle(9), _cycle(25), {"t": "a", "a": "b", "b": "a"}):
        assert classification.redirect_chains_and_loops(edges) == server._redirect_chains_and_loops(edges)


def test_compare_snapshots_calls_every_classifier_through_server_names(monkeypatch):
    """Server call sites keep resolving the compatibility names at call time."""
    fields = {"address", "status_code", "redirect_url", "meta_robots", "x_robots", "hash",
              "near_duplicates", "similarity"}
    before = {"https://example.net/a": {"status_code": "200", "redirect_url": "", "meta_robots": "",
                                  "x_robots": "", "hash": "h", "near_duplicates": "0", "similarity": ""},
              "https://example.net/b": {"status_code": "404", "redirect_url": "", "meta_robots": "",
                                  "x_robots": "", "hash": "h", "near_duplicates": "0", "similarity": ""}}
    after = {"https://example.net/a": {"status_code": "301", "redirect_url": "https://example.net/b",
                                 "meta_robots": "noindex", "x_robots": "", "hash": "h",
                                 "near_duplicates": "1", "similarity": "90%"},
             "https://example.net/b": {"status_code": "200", "redirect_url": "", "meta_robots": "",
                                 "x_robots": "", "hash": "h", "near_duplicates": "0", "similarity": ""}}
    calls = {}
    for name in ("_compare_int", "_is_http_error", "_is_redirect", "_is_success", "_has_noindex",
                 "_is_near_duplicate", "_exact_duplicate_members", "_redirect_edges",
                 "_redirect_chains_and_loops"):
        real = getattr(server, name)

        def spy(*args, _real=real, _name=name):
            calls[_name] = calls.get(_name, 0) + 1
            return _real(*args)

        monkeypatch.setattr(server, name, spy)
    server._compare_snapshots(before, after, fields, fields, 10)
    # Exact counts (current _compare_snapshots wiring, frozen in 19C3): a bypass of ANY
    # call site, BEFORE- or AFTER-side, changes a count. Intra-core calls (e.g. core
    # redirect_edges -> is_redirect) do not pass through the server names.
    assert calls == {"_compare_int": 7, "_is_http_error": 5, "_is_redirect": 5, "_is_success": 3,
                     "_has_noindex": 4, "_is_near_duplicate": 4, "_exact_duplicate_members": 2,
                     "_redirect_edges": 2, "_redirect_chains_and_loops": 2}


def test_core_classification_import_does_not_load_mcp_adapter():
    """A future Hub must be able to import record classification without FastMCP."""
    code = (
        "import sys; "
        "import screaming_frog_mcp.core.classification; "
        "assert 'screaming_frog_mcp.server' not in sys.modules; "
        "assert 'mcp.server.fastmcp' not in sys.modules"
    )
    completed = subprocess.run([sys.executable, "-c", code], capture_output=True,
                               text=True, timeout=10, check=False)
    assert completed.returncode == 0, completed.stderr


def test_core_classification_depends_only_on_stdlib_re():
    tree = ast.parse(open(classification.__file__, encoding="utf-8").read())
    imported = {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import)
                for alias in node.names}
    imported |= {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
    assert imported == {"__future__", "re"}


# --- Phase 19G1 characterization: compare's indexability tri-state ---------------
# Written against the unextracted server closure; they must stay green unchanged
# after the vocabulary classifier moves to core.

def _indexability_compare(before_value, after_value):
    before = {"https://example.net/a": {"indexability": before_value}}
    after = {"https://example.net/a": {"indexability": after_value}}
    return server._compare_snapshots(
        before, after, {"address", "indexability"}, {"address", "indexability"}, 10
    )


@pytest.mark.parametrize("before_value, after_value", [
    ("Indexable", "Non-Indexable"),
    ("  INDEXABLE  ", "No indexable"),
    ("Indexable", " no   indexable "),
])
def test_indexability_regression_characterization(before_value, after_value):
    regressions, resolved, _neutral, unavailable = _indexability_compare(before_value, after_value)
    assert "  Indexable -> non-indexable: 1" in regressions
    assert "  Non-indexable -> indexable: 0" in resolved
    assert not any(line.startswith("  Indexability:") for line in unavailable)


@pytest.mark.parametrize("before_value, after_value", [
    ("Non-indexable", "Indexable"),
    ("No indexable", "  INDEXABLE "),
])
def test_indexability_resolution_characterization(before_value, after_value):
    regressions, resolved, _neutral, unavailable = _indexability_compare(before_value, after_value)
    assert "  Non-indexable -> indexable: 1" in resolved
    assert "  Indexable -> non-indexable: 0" in regressions
    assert not any(line.startswith("  Indexability:") for line in unavailable)


@pytest.mark.parametrize("blank", ["", "   "])
def test_blank_indexability_is_neither_classified_nor_unknown_characterization(blank):
    regressions, resolved, _neutral, unavailable = _indexability_compare("Indexable", blank)
    assert "  Indexable -> non-indexable: 0" in regressions
    assert "  Non-indexable -> indexable: 0" in resolved
    assert not any(line.startswith("  Indexability:") for line in unavailable)


def test_unknown_indexability_fails_the_section_closed_characterization():
    regressions, resolved, _neutral, unavailable = _indexability_compare("Indexable", "Maybe indexable")
    assert not any("Indexable -> non-indexable" in line for line in regressions)
    assert not any("Non-indexable -> indexable" in line for line in resolved)
    line = next(line for line in unavailable if line.startswith("  Indexability:"))
    assert "unrecognised Indexability values" in line and "Maybe indexable" in line


# --- Phase 19G1: the vocabulary classifier takes an already-normalized value ------

@pytest.mark.parametrize("normalized, expected", [
    ("indexable", True),
    ("non-indexable", False),
    ("no indexable", False),
    ("maybe indexable", None),
    ("", None),
])
def test_classify_indexability_classifies_normalized_vocabulary(normalized, expected):
    assert classification.classify_indexability(normalized) is expected


@pytest.mark.parametrize("unnormalized", ["Indexable", " indexable ", "NON-INDEXABLE", "No  indexable"])
def test_classify_indexability_does_not_normalize(unnormalized):
    """Normalization stays with the caller (server alias or core.headers)."""
    assert classification.classify_indexability(unnormalized) is None


def test_compare_snapshots_hands_the_classifier_server_normalized_values(monkeypatch):
    seen = []
    real = server._classify_indexability
    monkeypatch.setattr(server, "_classify_indexability", lambda value: (seen.append(value), real(value))[1])
    _indexability_compare("  INDEXABLE ", "No   Indexable")
    assert seen == ["indexable", "no indexable"]
