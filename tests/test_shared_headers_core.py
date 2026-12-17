"""Phase 19C4: characterization + architecture guards for SF header
normalization and Internal:All header resolution.

The characterization tests pin the CURRENT behavior of the server-level
`_normalize_header` / `_COMPARE_FIELDS` / `_resolve_header_indexes` (quirks
included). They were written and proven green against the unmodified
implementation before any code moved, and they exercise the server
compatibility names, so they keep certifying the MCP-facing surface.
"""

import subprocess
import sys
from pathlib import Path

import pytest

import screaming_frog_mcp.server as server
from screaming_frog_mcp.core import headers


# --- normalize_header --------------------------------------------------------

@pytest.mark.parametrize("raw, expected", [
    ("Dirección", "direccion"),
    ("Código", "codigo"),
    ("Título", "titulo"),
    ("ADDRESS", "address"),
    ("address", "address"),
    ("straße", "strasse"),          # casefold special: ß -> ss
    ("a\tb", "a b"),                # tab collapsed
    ("a\nb", "a b"),                # newline collapsed
    ("a  b", "a b"),                # repeated whitespace collapsed
    ("  a  ", "a"),                 # leading/trailing whitespace trimmed
    ("a b", "a b"),            # NBSP counts as whitespace for str.split()
    ("ＡＢＣ", "abc"),  # full-width compatibility chars fold via NFKD
    ("ﬁle", "file"),           # "fi" ligature decomposes under NFKD
    (None, ""),
    ("", ""),
])
def test_normalize_header_folding(raw, expected):
    assert server._normalize_header(raw) == expected


@pytest.mark.parametrize("raw", [
    "Dirección", "ADDRESS", "straße", "a\tb\nc  d", "", None,
    "ＡＢＣ", "ﬁle",
])
def test_normalize_header_is_idempotent(raw):
    once = server._normalize_header(raw)
    assert server._normalize_header(once) == once


# --- _COMPARE_FIELDS ----------------------------------------------------------

EXPECTED_COMPARE_FIELDS = {
    "address": ("address", "direccion"),
    "status_code": ("status code", "codigo de respuesta"),
    "indexability": ("indexability", "indexabilidad"),
    "title": ("title 1", "titulo 1"),
    "meta_description": ("meta description 1",),
    "h1": ("h1-1",),
    "meta_robots": ("meta robots 1", "meta robots"),
    "x_robots": ("x-robots-tag 1", "x-robots-tag"),
    "canonical": ("canonical link element 1", "elemento de enlace canonico 1"),
    "depth": ("crawl depth", "nivel de profundidad"),
    "hash": ("hash",),
    "redirect_url": ("redirect url", "url de redireccion"),
    "similarity": ("closest similarity match", "coincidencia de similitud mas cercana"),
    "near_duplicates": ("no. near duplicates", "near duplicates",
                        "semiduplicados (n.o)", "semiduplicados"),
}


def test_compare_fields_exact_content_and_key_order():
    assert server._COMPARE_FIELDS == EXPECTED_COMPARE_FIELDS
    assert list(server._COMPARE_FIELDS) == list(EXPECTED_COMPARE_FIELDS)


def test_compare_fields_aliases_are_already_normalized():
    for aliases in server._COMPARE_FIELDS.values():
        for alias in aliases:
            assert server._normalize_header(alias) == alias


def test_compare_fields_alias_sets_are_disjoint_across_fields():
    seen = set()
    for field, aliases in server._COMPARE_FIELDS.items():
        for alias in aliases:
            assert alias not in seen, f"{alias!r} reused across fields (in {field!r})"
            seen.add(alias)


# --- resolve_header_indexes ---------------------------------------------------

EN_HEADER = [
    "Address", "Content Type", "Status Code", "Status", "Indexability",
    "Indexability Status", "Title 1", "Title 1 Length", "Meta Description 1",
    "H1-1", "Meta Robots 1", "X-Robots-Tag 1", "Canonical Link Element 1",
    "Crawl Depth", "Inlinks", "Closest Similarity Match",
    "No. Near Duplicates", "Hash", "Redirect URL", "Redirect Type",
    "Crawl Timestamp",
]

ES_HEADER = [
    "Dirección", "Tipo de contenido", "Código de respuesta",
    "Indexabilidad", "Estado de indexabilidad", "Título 1",
    "Meta description 1", "H1-1", "Meta robots 1",
    "X-Robots-Tag 1", "Elemento de enlace canónico 1",
    "Nivel de profundidad", "Enlaces internos",
    "Coincidencia de similitud más cercana", "Semiduplicados (N.º)",
    "Hash", "URL de redirección", "Tipo de redirección",
    "Marca temporal del rastreo",
]

EN_EXPECTED = {
    "address": 0, "status_code": 2, "indexability": 4, "title": 6,
    "meta_description": 8, "h1": 9, "meta_robots": 10, "x_robots": 11,
    "canonical": 12, "depth": 13, "hash": 17, "redirect_url": 18,
    "similarity": 15, "near_duplicates": 16,
}

ES_EXPECTED = {
    "address": 0, "status_code": 2, "indexability": 3, "title": 5,
    "meta_description": 6, "h1": 7, "meta_robots": 8, "x_robots": 9,
    "canonical": 10, "depth": 11, "hash": 15, "redirect_url": 16,
    "similarity": 13, "near_duplicates": 14,
}


def test_resolve_header_indexes_full_english_internal_all():
    assert server._resolve_header_indexes(EN_HEADER) == EN_EXPECTED


def test_resolve_header_indexes_full_es_ni_internal_all():
    assert server._resolve_header_indexes(ES_HEADER) == ES_EXPECTED


def test_resolve_header_indexes_es_ni_look_alike_columns():
    # Real es_NI SF 19.4 export shape, incl. look-alike length/width/second-heading
    # columns (pinned end-to-end by test_crawl_comparison.py L568-580).
    header = ["Dirección", "Tipo de contenido", "Código de respuesta",
              "Título 1", "Longitud del título 1",
              "Ancho de píxeles del título 1", "Meta description 1",
              "Longitud de la meta description 1", "H1-1", "Longitud de H1-1", "H1-2"]
    resolved = server._resolve_header_indexes(header)
    assert resolved["address"] == 0
    assert resolved["status_code"] == 2
    assert resolved["title"] == 3
    assert resolved["meta_description"] == 6
    assert resolved["h1"] == 8


def test_resolve_header_indexes_accent_case_whitespace_variants():
    header = ["  ADDRESS  ", "código de respuesta", "H1-1\t"]
    assert server._resolve_header_indexes(header) == {
        "address": 0, "status_code": 1, "h1": 2,
    }


def test_resolve_header_indexes_duplicate_normalized_headers_first_wins():
    header = ["Address", "H1-1", "h1-1"]
    assert server._resolve_header_indexes(header) == {"address": 0, "h1": 1}


def test_resolve_header_indexes_alias_priority_over_column_order():
    # "Meta Robots" (the bare alias) appears BEFORE "Meta Robots 1" in the row,
    # but the alias tuple checks "meta robots 1" first, so it wins regardless
    # of column position.
    header = ["Meta Robots", "Meta Robots 1"]
    assert server._resolve_header_indexes(header) == {"meta_robots": 1}


def test_resolve_header_indexes_missing_and_unsupported_columns():
    resolved = server._resolve_header_indexes(["Some Column", "Another Column"])
    assert resolved == {}
    assert "address" not in resolved


def test_resolve_header_indexes_empty_header():
    assert server._resolve_header_indexes([]) == {}


def test_resolve_header_indexes_empty_and_none_cells_not_matched():
    header = ["", "Address", None]
    assert server._resolve_header_indexes(header) == {"address": 1}


def test_resolve_header_indexes_result_key_order_follows_compare_fields():
    resolved = server._resolve_header_indexes(EN_HEADER)
    expected_order = [f for f in server._COMPARE_FIELDS if f in resolved]
    assert list(resolved) == expected_order


def test_resolve_header_indexes_observes_in_place_mutation_of_compare_fields():
    header = ["Address", "Brand New Column"]
    assert "custom" not in server._resolve_header_indexes(header)
    server._COMPARE_FIELDS["custom"] = ("brand new column",)
    try:
        assert server._resolve_header_indexes(header)["custom"] == 1
    finally:
        del server._COMPARE_FIELDS["custom"]


# ---------------------------------------------------------------------------
# Architecture guards (Phase 19C4 extraction)
# ---------------------------------------------------------------------------

IDENTITY_ALIASES = {
    "_normalize_header": "normalize_header",
    "_resolve_header_indexes": "resolve_header_indexes",
}


@pytest.mark.parametrize("server_name, core_name", sorted(IDENTITY_ALIASES.items()))
def test_server_names_are_identity_aliases_of_core(server_name, core_name):
    assert getattr(server, server_name) is getattr(headers, core_name)


def test_compare_fields_is_the_core_dict_object():
    assert server._COMPARE_FIELDS is headers.INTERNAL_ALL_FIELD_ALIASES


def test_core_headers_import_does_not_load_mcp_adapter():
    """A future Hub must be able to import header resolution without FastMCP."""
    code = (
        "import sys; "
        "import screaming_frog_mcp.core.headers; "
        "assert 'screaming_frog_mcp.server' not in sys.modules; "
        "assert 'mcp.server.fastmcp' not in sys.modules"
    )
    completed = subprocess.run([sys.executable, "-c", code], capture_output=True,
                               text=True, timeout=10, check=False)
    assert completed.returncode == 0, completed.stderr


def test_core_headers_depends_only_on_stdlib_unicodedata():
    import ast
    tree = ast.parse(open(headers.__file__, encoding="utf-8").read())
    imported = {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import)
                for alias in node.names}
    imported |= {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
    assert imported == {"__future__", "unicodedata"}


class _Spy:
    """Wraps a real callable, counts calls, and always delegates to it."""

    def __init__(self, real):
        self.real, self.calls = real, 0

    def __call__(self, *args):
        self.calls += 1
        return self.real(*args)


def test_read_internal_all_resolves_header_indexes_through_server_alias(monkeypatch, tmp_path):
    csv_path = tmp_path / "internal_all.csv"
    csv_path.write_text("Address,Status Code\nhttps://x/a,200\n", encoding="utf-8")
    spy = _Spy(server._resolve_header_indexes)
    monkeypatch.setattr(server, "_resolve_header_indexes", spy)
    records, fields, reason = server._read_internal_all(csv_path)
    assert reason is None
    assert records == {"https://x/a": {"address": "https://x/a", "status_code": "200"}}
    assert spy.calls == 1


def test_orphan_metric_witness_normalizes_header_cells_through_server_alias(monkeypatch, tmp_path):
    csv_path = tmp_path / "search_console_all.csv"
    csv_path.write_text("Address,Clicks,Impressions,,CTR\nhttps://x/a,1,2,,3%\n", encoding="utf-8")
    spy = _Spy(server._normalize_header)
    monkeypatch.setattr(server, "_normalize_header", spy)
    assert server._orphan_all_has_metric_witness(csv_path, "Search Console") is True
    assert spy.calls == 4  # "Address", "Clicks", "Impressions", "CTR" (blank cell skipped)


def test_compare_snapshots_indexability_normalizes_through_server_alias(monkeypatch):
    before = {"u1": {"indexability": "Indexable"}, "u2": {"indexability": "Non-indexable"}}
    after = {"u1": {"indexability": "Indexable"}, "u2": {"indexability": "No indexable"}}
    spy = _Spy(server._normalize_header)
    monkeypatch.setattr(server, "_normalize_header", spy)
    server._compare_snapshots(before, after, {"indexability"}, {"indexability"}, 10)
    assert spy.calls == 4  # 2 URLs x (before + after)


def test_read_sf_summary_report_normalizes_query_and_records_through_server_alias(
    monkeypatch, tmp_path
):
    export_dir = tmp_path
    target = export_dir / "crawl_overview.csv"
    records = [
        {"section": None, "title": None, "columns": [],
         "text": "Site Crawled: https://example.com/"},
        {"section": 0, "title": "Response Codes", "columns": [],
         "text": "Response Codes: 5 (100%)"},
    ]
    monkeypatch.setattr(server, "_parse_sf_summary_report", lambda f: records)
    spy = _Spy(server._normalize_header)
    monkeypatch.setattr(server, "_normalize_header", spy)
    output = server._read_sf_summary_report(None, target, export_dir, 100, 0, "response")
    assert "Response Codes: 5 (100%)" in output
    assert "Site Crawled" not in output  # title is None, so only the text side matched or not
    # 1 (query fold) + 1 (record 1: title is None, AND short-circuits to text) +
    # 1 (record 2: title matches, OR short-circuits before text) = 3
    assert spy.calls == 3
