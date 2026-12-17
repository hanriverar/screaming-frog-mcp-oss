# -*- coding: utf-8 -*-
"""
Tests for duplicate CSV header names in read_crawl_data / aggregate_crawl_data.

SF 19.4 in Spanish exports Links:All Inlinks with two "Destino" columns: the
link's destination URL, then its HTML target attribute (_blank). Rows used to
be dicts keyed by header name, so the second overwrote the first and the URL
was lost. Repeated names now resolve to "Destino", "Destino [2]", ...

Run with: uv run python -m pytest tests/test_duplicate_headers.py -v
"""

import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sf_mcp import _export_dirs, aggregate_crawl_data, read_crawl_data
from screaming_frog_mcp.server import _disambiguate_headers

DUPLICATE_CSV = (
    "Origen,Destino,Código de respuesta,Destino,Posición\n"
    "https://source.example/,https://target.example/,404,_blank,Footer\n"
)

# Synthetic Links:All Inlinks export shaped like SF 19.4 es_NI output: BOM,
# quoted cells, and the repeated "Destino" (URL, then HTML target).
SPANISH_INLINKS_CSV = (
    '"Tipo","Origen","Destino","Texto alternativo","Anclaje","Código de respuesta",'
    '"Estado","Seguir","Destino","Rel","Posición del enlace"\n'
    '"Hipervínculo","https://www.example.com/","https://www.example.com/contacto/","",'
    '"Contacto","200","OK","true","","","Navegación"\n'
    '"Hipervínculo","https://www.example.com/","https://www.example.com/pagina-rota/","",'
    '"Ver más","404","Not Found","true","_blank","noopener","Contenido"\n'
    '"Hipervínculo","https://www.example.com/blog/","https://www.example.com/pagina-rota/","",'
    '"Leer","404","Not Found","true","_blank","noopener","Contenido"\n'
    '"Hipervínculo","https://www.example.com/blog/","https://partner.example.org/","",'
    '"Socio","200","OK","true","_blank","nofollow","Pie de página"\n'
)


def _make_export(tmp_path, export_id, name, text):
    export_dir = tmp_path / export_id
    export_dir.mkdir()
    (export_dir / name).write_text(text, encoding="utf-8-sig")
    _export_dirs[export_id] = {"path": export_dir, "created": time.time(), "db_id": "test"}
    return export_id


@pytest.fixture
def dup_export(tmp_path):
    yield _make_export(tmp_path, "test-dup-headers", "all_inlinks.csv", DUPLICATE_CSV)
    _export_dirs.pop("test-dup-headers", None)


@pytest.fixture
def spanish_export(tmp_path):
    yield _make_export(tmp_path, "test-dup-es", "enlaces_todos_los_enlaces_entrantes.csv",
                       SPANISH_INLINKS_CSV)
    _export_dirs.pop("test-dup-es", None)


def _table(result):
    """Header line and data lines of a read_crawl_data table."""
    lines = result.split("\n\n", 1)[1].splitlines()
    return lines[0], [ln for ln in lines[2:] if ln and not ln.startswith("...")]


class TestDuplicateHeaders:
    def test_both_values_preserved(self, dup_export):
        header, rows = _table(read_crawl_data(dup_export, "all_inlinks.csv"))
        assert header == "Origen | Destino | Código de respuesta | Destino [2] | Posición"
        assert rows == ["https://source.example/ | https://target.example/ | 404 | _blank | Footer"]

    def test_filter_first_duplicate(self, dup_export):
        result = read_crawl_data(dup_export, "all_inlinks.csv", filter_column="Destino",
                                 filter_value="https://target.example/", filter_mode="exact")
        assert "https://source.example/" in result
        # "Destino" is the first column only; _blank lives in "Destino [2]".
        assert "No matching rows" in read_crawl_data(
            dup_export, "all_inlinks.csv", filter_column="Destino",
            filter_value="_blank", filter_mode="exact")

    def test_filter_second_duplicate(self, dup_export):
        result = read_crawl_data(dup_export, "all_inlinks.csv", filter_column="Destino [2]",
                                 filter_value="_blank", filter_mode="exact")
        assert "https://source.example/" in result

    def test_select_both_duplicates(self, dup_export):
        header, rows = _table(read_crawl_data(dup_export, "all_inlinks.csv",
                                              columns="Destino,Destino [2]"))
        assert header == "Destino | Destino [2]"
        assert rows == ["https://target.example/ | _blank"]

    def test_group_by_first_duplicate(self, dup_export):
        result = aggregate_crawl_data(dup_export, "all_inlinks.csv", group_by="Destino")
        assert "https://target.example/: 1 (100.0%)" in result
        assert "_blank" not in result

    def test_group_by_second_duplicate(self, dup_export):
        result = aggregate_crawl_data(dup_export, "all_inlinks.csv", group_by="Destino [2]")
        assert "_blank: 1 (100.0%)" in result
        assert "https://target.example/" not in result


class TestDisambiguateHeaders:
    def test_three_duplicates(self):
        assert _disambiguate_headers(["X", "X", "X"]) == ["X", "X [2]", "X [3]"]

    def test_generic_names_and_positions(self):
        assert _disambiguate_headers(["A", "B", "A", "C", "B", "A"]) == [
            "A", "B", "A [2]", "C", "B [2]", "A [3]"]

    def test_suffix_never_takes_an_existing_header_name(self):
        # A literal "X [2]" header keeps its name; the duplicate "X" skips to [3].
        assert _disambiguate_headers(["X", "X", "X [2]"]) == ["X", "X [3]", "X [2]"]

    def test_unique_and_empty_names_unchanged(self):
        headers = ["Address", "Status Code", "", "Title 1", ""]
        assert _disambiguate_headers(headers) == headers


class TestUniqueHeaderRegression:
    def test_unique_header_output_identical(self, tmp_path):
        export_id = _make_export(tmp_path, "test-unique", "internal_all.csv",
                                 "Address,Status Code\nhttps://example.com/,200\n")
        try:
            assert read_crawl_data(export_id, "internal_all.csv") == (
                "File: internal_all.csv\n"
                "Showing rows 1-1\n\n"
                "Address | Status Code\n"
                + "-" * 7 + "-+-" + "-" * 11 + "\n"
                "https://example.com/ | 200\n"
            )
            assert aggregate_crawl_data(export_id, "internal_all.csv", group_by="Status Code") == (
                "File: internal_all.csv\n"
                "Total: 1 row\n"
                "Breakdown by Status Code:\n"
                "  200: 1 (100.0%)\n"
            )
        finally:
            _export_dirs.pop(export_id, None)


class TestSpanishInlinksFixture:
    FILE = "enlaces_todos_los_enlaces_entrantes.csv"

    def test_broken_link_rows_keep_destination_url(self, spanish_export):
        header, rows = _table(read_crawl_data(
            spanish_export, self.FILE, columns="Origen,Destino,Destino [2]",
            filter_column="Código de respuesta", filter_value="404", filter_mode="exact"))
        assert header == "Origen | Destino | Destino [2]"
        assert rows == [
            "https://www.example.com/ | https://www.example.com/pagina-rota/ | _blank",
            "https://www.example.com/blog/ | https://www.example.com/pagina-rota/ | _blank",
        ]

    def test_group_by_destination_url(self, spanish_export):
        result = aggregate_crawl_data(spanish_export, self.FILE, group_by="Destino")
        assert "https://www.example.com/pagina-rota/: 2 (50.0%)" in result
        assert "_blank" not in result

    def test_group_by_target_attribute(self, spanish_export):
        result = aggregate_crawl_data(spanish_export, self.FILE, group_by="Destino [2]")
        assert "_blank: 3 (75.0%)" in result
        assert "(empty): 1 (25.0%)" in result

    def test_available_columns_list_resolved_names(self, spanish_export):
        result = read_crawl_data(spanish_export, self.FILE, columns="Nope")
        assert "Available columns: Tipo, Origen, Destino," in result
        assert "Seguir, Destino [2], Rel" in result
