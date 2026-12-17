# -*- coding: utf-8 -*-
"""
Structured row filters (AND) and numeric filter modes for read_crawl_data and
aggregate_crawl_data.

- filters: a list of up to MAX_FILTERS {column, value, mode} objects that must
  all match, ANDed with the legacy filter_column/filter_value/filter_mode.
- gt/gte/lt/lte compare plain ASCII decimal numbers with Decimal. An empty or
  non-numeric cell never matches; a bad threshold is an error before any row
  is read.
- The legacy filter arguments behave exactly as before: their output is
  compared byte for byte with tests/legacy_filter_outputs.json, which was
  captured from main (76d4a2c) by running the calls in LEGACY_CALLS there.

Everything runs on synthetic CSVs under tmp_path: no SF, no crawl, no network.

Run with: uv run python -m pytest tests/test_query_filters.py -v
"""

import asyncio
import json
import sys
import time
from decimal import Decimal
from pathlib import Path

import pytest
from mcp.server.fastmcp.exceptions import ToolError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from screaming_frog_mcp import server
from screaming_frog_mcp.server import (MAX_FILTERS, RowFilter, _export_dirs,
                                       _parse_plain_number, aggregate_crawl_data,
                                       read_crawl_data)
from tests.test_duplicate_headers import DUPLICATE_CSV, SPANISH_INLINKS_CSV

EXPORT = "export-filters"

SIZES_CSV = (
    "Address,Status Code,Size (bytes),Response Time,Content Type\n"
    "https://example.com/,200,102400,0.5,text/html\n"
    "https://example.com/a,200,354123.5,1.25,text/html\n"
    "https://example.com/b,301,0,,text/html\n"
    "https://example.com/c,404,,n/a,text/html\n"
    'https://example.com/d,200,"1,670,000",2,image/png\n'
    "https://example.com/e,500,-3,.5,text/html\n"
    "https://example.com/f,200,1e6,1E+6,application/pdf\n"
    "https://example.com/g,200, 250 ,x,text/html\n"
)
SUMMARY_CSV = (
    '"Site Crawled","https://example.com/"\n'
    '"Date","2026-09-16"\n'
    '\n'
    '"Summary","URLs","% of Total"\n'
    '"Total URLs Encountered","8","100%"\n'
)
INLINKS = "enlaces_todos_los_enlaces_entrantes.csv"
PLAIN_NUMBER_HINT = ("requires a plain number such as 102400 or 354123.5 "
                     "(no thousands separators or units)")


@pytest.fixture(autouse=True)
def export(tmp_path):
    export_dir = tmp_path / EXPORT
    export_dir.mkdir()
    (export_dir / "sizes.csv").write_text(SIZES_CSV, encoding="utf-8")
    (export_dir / "crawl_overview.csv").write_text(SUMMARY_CSV, encoding="utf-8")
    (export_dir / INLINKS).write_text(SPANISH_INLINKS_CSV, encoding="utf-8-sig")
    (export_dir / "all_inlinks.csv").write_text(DUPLICATE_CSV, encoding="utf-8-sig")
    _export_dirs[EXPORT] = {"path": export_dir, "created": time.time(), "db_id": "test"}
    yield EXPORT
    _export_dirs.pop(EXPORT, None)


def _read(file="sizes.csv", **kwargs):
    return read_crawl_data(EXPORT, file, **kwargs)


def _agg(file="sizes.csv", **kwargs):
    return aggregate_crawl_data(EXPORT, file, **kwargs)


def _addresses(result):
    """The Address (first) cell of every data row of a read_crawl_data table."""
    if "\n\n" not in result:
        return []
    lines = result.split("\n\n", 1)[1].splitlines()[2:]
    return [ln.split(" | ")[0] for ln in lines if ln and not ln.startswith("...")]


def _sizes(**flt):
    return _addresses(_read(filters=[dict(column="Size (bytes)", **flt)]))


U = "https://example.com/"


# ---------------------------------------------------------------------------
# Structured filters
# ---------------------------------------------------------------------------

class TestStructuredFilters:

    def test_one_filter(self):
        out = _read(filters=[{"column": "Status Code", "value": "301", "mode": "exact"}])
        assert _addresses(out) == [U + "b"]
        assert "(filtered: Status Code exact '301')" in out

    def test_mode_defaults_to_contains(self):
        assert _addresses(_read(filters=[{"column": "Content Type", "value": "PDF"}])) == [U + "f"]

    def test_two_filters_are_anded(self):
        out = _read(file=INLINKS, filters=[
            {"column": "Tipo", "value": "Hipervínculo", "mode": "exact"},
            {"column": "Código de respuesta", "value": 404, "mode": "exact"},
        ])
        assert _addresses(out) == ["Hipervínculo", "Hipervínculo"]
        assert "(filtered: Tipo exact 'Hipervínculo' AND Código de respuesta exact '404')" in out
        assert "pagina-rota" in out and "contacto" not in out

    def test_three_filters_are_anded(self):
        out = _read(file=INLINKS, columns="Origen,Destino", filters=[
            {"column": "Tipo", "value": "Hipervínculo", "mode": "exact"},
            {"column": "Código de respuesta", "value": 404, "mode": "exact"},
            {"column": "Origen", "value": "/blog/", "mode": "contains"},
        ])
        assert _addresses(out) == ["https://www.example.com/blog/"]
        assert out.count(" AND ") == 2

    def test_first_matches_second_fails(self):
        out = _read(filters=[{"column": "Status Code", "value": "200", "mode": "exact"},
                             {"column": "Content Type", "value": "video", "mode": "contains"}])
        assert out == "No matching rows in sizes.csv."

    def test_empty_filters_list_does_nothing(self):
        assert _read(filters=[]) == _read()
        assert _agg(group_by="Status Code", filters=[]) == _agg(group_by="Status Code")
        # ...including the legacy label.
        legacy = dict(filter_column="Status Code", filter_value="200", filter_mode="exact")
        assert _read(filters=[], **legacy) == _read(**legacy)

    def test_accepts_rowfilter_instances(self):
        out = _read(filters=[RowFilter(column="Status Code", value=404, mode="exact")])
        assert _addresses(out) == [U + "c"]

    def test_unknown_filter_column(self):
        out = _read(filters=[{"column": "Status Code", "value": "200"},
                             {"column": "Nope", "value": "x"},
                             {"column": "Also nope", "value": "y"}])
        assert out.startswith("ERROR: filters[1]: column 'Nope' not found.\nAvailable columns: ")
        assert "Address, Status Code, Size (bytes)" in out
        assert _agg(filters=[{"column": "Nope", "value": "x"}]).startswith(
            "ERROR: filters[0]: column 'Nope' not found.")

    def test_more_than_max_filters(self):
        too_many = [{"column": "Status Code", "value": "2"}] * (MAX_FILTERS + 1)
        assert MAX_FILTERS == 10
        for out in (_read(filters=too_many), _agg(filters=too_many)):
            assert out == "ERROR: At most 10 filters are allowed (got 11)."
        assert _addresses(_read(filters=too_many[:MAX_FILTERS]))  # exactly 10 is fine

    def test_invalid_mode(self):
        out = _read(filters=[{"column": "Status Code", "value": "2", "mode": "startswith"}])
        assert out == ("ERROR: filters[0]: mode must be one of: "
                       "contains, exact, regex, gt, gte, lt, lte")

    def test_invalid_regex(self):
        out = _read(filters=[{"column": "Status Code", "value": "2"},
                             {"column": "Status Code", "value": "[x", "mode": "regex"}])
        assert out.startswith("ERROR: filters[1]: invalid regex pattern:")

    def test_regex_mode(self):
        out = _read(filters=[{"column": "Status Code", "value": "^[45]", "mode": "regex"}])
        assert _addresses(out) == [U + "c", U + "e"]

    def test_unknown_object_key_rejected(self):
        out = _read(filters=[{"column": "Size (bytes)", "value": 1, "operator": "gt"}])
        assert out.startswith("ERROR: filters[0]: operator: Extra inputs are not permitted")

    def test_missing_required_value_rejected(self):
        # A filter still needs a comparison source; since compare_column exists
        # it may be either one. See tests/test_column_comparisons.py.
        out = _read(filters=[{"column": "Status Code", "mode": "exact"}])
        assert out.startswith("ERROR: filters[0]:")
        assert "needs either value or compare_column" in out

    @pytest.mark.parametrize("value", [True, False])
    def test_boolean_value_rejected(self, value):
        for out in (_read(filters=[{"column": "Status Code", "value": value}]),
                    _agg(filters=[{"column": "Status Code", "value": value}])):
            assert out.startswith("ERROR: filters[0]: value")
        with pytest.raises(ValueError):
            RowFilter(column="Status Code", value=value)

    def test_filters_must_be_a_list(self):
        for bad in ("Status Code=200", {"column": "Status Code", "value": "200"}, 5):
            assert _read(filters=bad) == ("ERROR: filters must be a list of "
                                          "{column, value, mode} objects.")

    def test_aggregate_with_filters(self):
        out = _agg(file=INLINKS, group_by="Origen", filters=[
            {"column": "Código de respuesta", "value": "404", "mode": "exact"},
            {"column": "Destino [2]", "value": "_blank", "mode": "exact"},
        ])
        assert out.startswith("File: " + INLINKS + "\nTotal: 2 rows (filtered: "
                              "Código de respuesta exact '404' AND Destino [2] exact '_blank')")
        assert "https://www.example.com/: 1 (50.0%)" in out
        assert "https://www.example.com/blog/: 1 (50.0%)" in out

    def test_aggregate_total_with_filters(self):
        out = _agg(filters=[{"column": "Status Code", "value": 200, "mode": "exact"},
                            {"column": "Size (bytes)", "value": 1000, "mode": "gt"}])
        assert out == ("File: sizes.csv\n3 matching rows (filtered: Status Code exact '200' "
                       "AND Size (bytes) gt '1000')")

    def test_label_clips_long_values(self):
        value = "x" * 500
        out = _read(filters=[{"column": "Content Type", "value": value}])
        assert out == "No matching rows in sizes.csv."
        out = _agg(filters=[{"column": "Content Type", "value": value}])
        assert f"'{'x' * 77}...'" in out and value not in out

    def test_offset_and_limit_apply_after_filters(self):
        out = _read(limit=2, offset=1, filters=[{"column": "Status Code", "value": "200",
                                                 "mode": "exact"}])
        assert _addresses(out) == [U + "a", U + "d"]
        assert "Showing rows 2-3 (filtered: Status Code exact '200')" in out


# ---------------------------------------------------------------------------
# Legacy compatibility
# ---------------------------------------------------------------------------

LEGACY_CALLS = {
    "read_plain": (read_crawl_data, "sizes.csv", {}),
    "read_contains": (read_crawl_data, "sizes.csv", dict(filter_column="Content Type", filter_value="HTML")),
    "read_exact": (read_crawl_data, "sizes.csv", dict(filter_column="Status Code", filter_value="200", filter_mode="exact")),
    "read_exact_int": (read_crawl_data, "sizes.csv", dict(filter_column="Status Code", filter_value=301, filter_mode="EXACT")),
    "read_regex": (read_crawl_data, "sizes.csv", dict(filter_column="Status Code", filter_value="^[45]", filter_mode="regex")),
    "read_empty_value": (read_crawl_data, "sizes.csv", dict(filter_column="Status Code", filter_value="")),
    "read_none_value": (read_crawl_data, "sizes.csv", dict(filter_column="Status Code")),
    "read_value_no_column": (read_crawl_data, "sizes.csv", dict(filter_value="404")),
    "read_no_match": (read_crawl_data, "sizes.csv", dict(filter_column="Status Code", filter_value="999")),
    "read_offset": (read_crawl_data, "sizes.csv", dict(limit=2, offset=1, filter_column="Status Code", filter_value="200", filter_mode="exact")),
    "read_columns": (read_crawl_data, "sizes.csv", dict(columns="Address,Size (bytes)", filter_column="Content Type", filter_value="text")),
    "read_unknown_column": (read_crawl_data, "sizes.csv", dict(filter_column="Nope", filter_value="x")),
    "read_unknown_column_empty_value": (read_crawl_data, "sizes.csv", dict(filter_column="Nope", filter_value="")),
    "read_bad_regex": (read_crawl_data, "sizes.csv", dict(filter_column="Status Code", filter_value="[x", filter_mode="regex")),
    "read_bad_regex_no_column": (read_crawl_data, "sizes.csv", dict(filter_value="[x", filter_mode="regex")),
    "read_summary_rejects": (read_crawl_data, "crawl_overview.csv", dict(filter_column="Summary", filter_value="x")),
    "read_summary_plain": (read_crawl_data, "crawl_overview.csv", {}),
    "agg_total": (aggregate_crawl_data, "sizes.csv", {}),
    "agg_contains": (aggregate_crawl_data, "sizes.csv", dict(filter_column="Content Type", filter_value="html")),
    "agg_group_regex": (aggregate_crawl_data, "sizes.csv", dict(group_by="Status Code", filter_column="Status Code", filter_value=r"^(?!200)\d+", filter_mode="regex")),
    "agg_group_exact": (aggregate_crawl_data, "sizes.csv", dict(group_by="Content Type", filter_column="Status Code", filter_value=200, filter_mode="exact")),
    "agg_empty_value": (aggregate_crawl_data, "sizes.csv", dict(group_by="Status Code", filter_column="Status Code", filter_value="")),
    "agg_unknown_column": (aggregate_crawl_data, "sizes.csv", dict(filter_column="Nope", filter_value="x")),
    "agg_summary_with_legacy_filter": (aggregate_crawl_data, "crawl_overview.csv", dict(filter_column="Summary", filter_value="x")),
}
LEGACY_EXPECTED = json.loads((Path(__file__).parent / "legacy_filter_outputs.json")
                             .read_text(encoding="utf-8"))


class TestLegacyCompatibility:

    def test_every_captured_case_is_run(self):
        assert set(LEGACY_CALLS) == set(LEGACY_EXPECTED)

    @pytest.mark.parametrize("case", sorted(LEGACY_CALLS))
    def test_legacy_output_is_byte_for_byte_unchanged(self, case):
        tool, file, kwargs = LEGACY_CALLS[case]
        assert tool(EXPORT, file, **kwargs) == LEGACY_EXPECTED[case]

    def test_legacy_contains(self):
        assert _addresses(_read(filter_column="Content Type", filter_value="PDF")) == [U + "f"]

    def test_legacy_exact(self):
        assert _addresses(_read(filter_column="Status Code", filter_value="404",
                                filter_mode="exact")) == [U + "c"]

    def test_legacy_regex(self):
        assert _addresses(_read(filter_column="Status Code", filter_value="^[45]",
                                filter_mode="regex")) == [U + "c", U + "e"]

    def test_legacy_empty_value_disables_the_filter(self):
        assert len(_addresses(_read(filter_column="Status Code", filter_value=""))) == 8
        # ...even in a numeric mode, where "" is not a number.
        assert len(_addresses(_read(filter_column="Size (bytes)", filter_value="",
                                    filter_mode="gt"))) == 8

    def test_legacy_invalid_mode_lists_every_mode(self):
        out = _read(filter_column="Status Code", filter_value="200", filter_mode="invalid")
        assert out == "ERROR: filter_mode must be one of: contains, exact, regex, gt, gte, lt, lte"
        assert _read(filter_mode="startswith").startswith("ERROR: filter_mode must be")

    def test_legacy_and_structured_are_anded(self):
        out = _read(filter_column="Content Type", filter_value="html",
                    filters=[{"column": "Status Code", "value": "200", "mode": "exact"},
                             {"column": "Size (bytes)", "value": 200000, "mode": "lt"}])
        assert _addresses(out) == [U, U + "g"]
        assert ("(filtered: Content Type contains 'html' AND Status Code exact '200' "
                "AND Size (bytes) lt '200000')") in out

    def test_inactive_legacy_filter_is_left_out_of_a_mixed_label(self):
        out = _read(filter_column="Content Type", filter_value="",
                    filters=[{"column": "Status Code", "value": "301", "mode": "exact"}])
        assert "(filtered: Status Code exact '301')" in out

    def test_legacy_unknown_column_is_reported_first(self):
        out = _read(filter_column="Nope", filter_value="x",
                    filters=[{"column": "Also nope", "value": "y"}])
        assert out.startswith("Column 'Nope' not found.")


# ---------------------------------------------------------------------------
# Numeric modes
# ---------------------------------------------------------------------------

class TestNumericModes:

    def test_gt_integer(self):
        assert _sizes(value=102400, mode="gt") == [U + "a", U + "f"]

    def test_gte_boundary(self):
        assert _sizes(value=102400, mode="gte") == [U, U + "a", U + "f"]

    def test_lt_integer(self):
        assert _sizes(value=1000, mode="lt") == [U + "b", U + "e", U + "g"]

    def test_lte_boundary(self):
        assert _sizes(value=0, mode="lte") == [U + "b", U + "e"]
        assert _sizes(value=0, mode="lt") == [U + "e"]

    def test_decimal_threshold(self):
        assert _sizes(value=354123.4, mode="gt") == [U + "a", U + "f"]
        assert _sizes(value=354123.5, mode="gt") == [U + "f"]
        assert _sizes(value="354123.5", mode="gte") == [U + "a", U + "f"]

    def test_negative_threshold(self):
        assert _sizes(value=-3.5, mode="lt") == []
        assert _sizes(value="-2", mode="lt") == [U + "e"]

    @pytest.mark.parametrize("threshold", ["1e6", "1E+6", 1e6, "1000000"])
    def test_scientific_notation(self, threshold):
        assert _sizes(value=threshold, mode="gte") == [U + "f"]

    def test_scientific_notation_cells(self):
        out = _read(filters=[{"column": "Response Time", "value": 1000, "mode": "gt"}])
        assert _addresses(out) == [U + "f"]  # cell "1E+6"

    def test_whitespace_around_threshold_and_cell(self):
        assert _sizes(value="  250 ", mode="lte") == [U + "b", U + "e", U + "g"]
        assert _sizes(value=250, mode="gte") == [U, U + "a", U + "f", U + "g"]  # cell " 250 "

    def test_empty_cell_does_not_match(self):
        everything = _sizes(value="-1e9", mode="gt")
        assert U + "c" not in everything  # empty Size (bytes)
        out = _read(filters=[{"column": "Response Time", "value": 0, "mode": "gte"}])
        assert U + "b" not in _addresses(out)  # empty Response Time

    def test_non_numeric_cell_does_not_match(self):
        everything = _sizes(value="-1e9", mode="gt")
        assert U + "d" not in everything  # "1,670,000"
        assert everything == [U, U + "a", U + "b", U + "e", U + "f", U + "g"]
        out = _read(filters=[{"column": "Response Time", "value": 0, "mode": "gte"}])
        assert U + "c" not in _addresses(out) and U + "g" not in _addresses(out)  # n/a, x

    def test_numeric_label_and_aggregate(self):
        out = _agg(group_by="Content Type", filters=[{"column": "Size (bytes)",
                                                      "value": 102400, "mode": "gte"}])
        assert out.startswith("File: sizes.csv\nTotal: 3 rows (filtered: "
                              "Size (bytes) gte '102400')\n")
        assert "text/html: 2 (66.7%)" in out and "application/pdf: 1 (33.3%)" in out

    def test_legacy_numeric_modes(self):
        legacy = dict(filter_column="Size (bytes)")
        assert _addresses(_read(filter_value="102400", filter_mode="gt", **legacy)) == [U + "a", U + "f"]
        assert _addresses(_read(filter_value=102400, filter_mode="GTE", **legacy)) == [U, U + "a", U + "f"]
        assert _addresses(_read(filter_value=0, filter_mode="lte", **legacy)) == [U + "b", U + "e"]
        out = _agg(filter_value=1000, filter_mode="lt", **legacy)
        assert out == "File: sizes.csv\n3 matching rows (filtered: Size (bytes) lt '1000')"

    @pytest.mark.parametrize("threshold", ["abc", "1,000", "1.000,50", "354123,5", "100KB",
                                           "12%", "1_000", "nan", "NaN", "inf", "-Infinity",
                                           "", "  ", "1e", "e6", "--3", "٣", "１２３"])
    def test_invalid_structured_threshold(self, threshold):
        for out in (_read(filters=[{"column": "Status Code", "value": "200"},
                                   {"column": "Size (bytes)", "value": threshold, "mode": "gt"}]),
                    _agg(filters=[{"column": "Status Code", "value": "200"},
                                  {"column": "Size (bytes)", "value": threshold, "mode": "gt"}])):
            assert out == f"ERROR: filters[1]: mode 'gt' {PLAIN_NUMBER_HINT}"

    @pytest.mark.parametrize("threshold", ["abc", "1,000", "100KB", "nan", "inf",
                                           float("inf"), float("nan")])
    def test_invalid_legacy_threshold(self, threshold):
        out = _read(filter_column="Size (bytes)", filter_value=threshold, filter_mode="lte")
        assert out == f"ERROR: filter_mode 'lte' {PLAIN_NUMBER_HINT}"

    @pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
    def test_non_finite_structured_value_rejected(self, value):
        out = _read(filters=[{"column": "Size (bytes)", "value": value, "mode": "gt"}])
        assert out.startswith("ERROR: filters[0]: value: Value error, must be a finite number")

    def test_threshold_is_checked_before_the_file_is_read(self):
        out = read_crawl_data("export-does-not-exist", "sizes.csv",
                              filters=[{"column": "x", "value": "1,000", "mode": "gt"}])
        assert out == f"ERROR: filters[0]: mode 'gt' {PLAIN_NUMBER_HINT}"

    def test_compiled_once_not_per_row(self, monkeypatch):
        compiled = []
        real = server._compile_filter

        def spy(*args):
            compiled.append(args)
            return real(*args)

        monkeypatch.setattr(server, "_compile_filter", spy)
        _read(filters=[{"column": "Size (bytes)", "value": 1, "mode": "gt"},
                       {"column": "Status Code", "value": "^2", "mode": "regex"}])
        assert len(compiled) == 2


class TestPlainNumberParser:

    @pytest.mark.parametrize("text,expected", [
        ("102400", "102400"), ("1670000", "1670000"), ("354123.5", "354123.5"),
        ("-3", "-3"), (".5", "0.5"), ("1.", "1"), ("1e6", "1000000"), ("1E+6", "1000000"),
        ("  42\t", "42"), ("+7", "7"), ("0", "0"),
    ])
    def test_accepted(self, text, expected):
        assert _parse_plain_number(text) == Decimal(expected)

    @pytest.mark.parametrize("text", [
        "1,000", "1.000,50", "354123,5", "100KB", "12%", "1_000", "nan", "NaN", "inf",
        "-Infinity", "Infinity", "", " ", ".", "-", "1e", "1e+", "1.2.3", "0x10", "1 000",
        "1 000", "٣", "１２３", "²", "1e999999999999999999999",
    ])
    def test_rejected(self, text):
        assert _parse_plain_number(text) is None


# ---------------------------------------------------------------------------
# Duplicate headers (Phase 17A)
# ---------------------------------------------------------------------------

class TestDuplicateHeaders:

    def test_structured_filter_on_first_duplicate(self):
        out = _read(file="all_inlinks.csv",
                    filters=[{"column": "Destino", "value": "https://target.example/",
                              "mode": "exact"}])
        assert "https://source.example/" in out
        assert _read(file="all_inlinks.csv",
                     filters=[{"column": "Destino", "value": "_blank", "mode": "exact"}]
                     ) == "No matching rows in all_inlinks.csv."

    def test_structured_filter_on_second_duplicate(self):
        out = _read(file="all_inlinks.csv",
                    filters=[{"column": "Destino [2]", "value": "_blank", "mode": "exact"}])
        assert "https://source.example/" in out
        assert "(filtered: Destino [2] exact '_blank')" in out

    def test_both_duplicates_in_one_and(self):
        out = _agg(file=INLINKS, filters=[
            {"column": "Destino", "value": "pagina-rota"},
            {"column": "Destino [2]", "value": "_blank", "mode": "exact"},
        ])
        assert out.startswith(f"File: {INLINKS}\n2 matching rows")

    def test_legacy_text_and_numeric_after_header_resolution(self):
        text = _read(file="all_inlinks.csv", filter_column="Destino [2]",
                     filter_value="_BLANK", filter_mode="exact")
        assert "https://source.example/" in text
        numeric = _read(file="all_inlinks.csv", filter_column="Código de respuesta",
                        filter_value=400, filter_mode="gte")
        assert "https://source.example/" in numeric
        assert _read(file="all_inlinks.csv", filter_column="Código de respuesta",
                     filter_value=404, filter_mode="gt") == "No matching rows in all_inlinks.csv."


# ---------------------------------------------------------------------------
# Summary reports
# ---------------------------------------------------------------------------

class TestSummaryReports:

    def test_read_rejects_structured_filters(self):
        out = _read(file="crawl_overview.csv", filters=[{"column": "Summary", "value": "x"}])
        assert out == (
            "ERROR: crawl_overview.csv is a Screaming Frog summary report: sections of "
            "'label: count (percent)' records, not a table with one set of named columns. "
            "filter_column, filter_value, filters and columns do not apply to it. "
            "Use limit and offset to page through its records.")

    def test_aggregate_rejects_structured_filters(self):
        out = _agg(file="crawl_overview.csv", filters=[{"column": "Summary", "value": "x"}])
        assert out.startswith("ERROR: crawl_overview.csv is a Screaming Frog summary report")
        assert "filters do not apply to it" in out
        assert "Total URLs Encountered" not in out

    def test_empty_filters_list_keeps_summary_behaviour(self):
        assert _read(file="crawl_overview.csv", filters=[]) == _read(file="crawl_overview.csv")
        assert _agg(file="crawl_overview.csv", filters=[]) == _agg(file="crawl_overview.csv")


# ---------------------------------------------------------------------------
# FastMCP contract
# ---------------------------------------------------------------------------

def _schema(tool):
    tools = {t.name: t for t in asyncio.run(server.mcp.list_tools())}
    return tools[tool].inputSchema


def _call(tool, arguments):
    content, structured = asyncio.run(server.mcp.call_tool(tool, arguments))
    assert structured["classification"] == "untrusted_crawl_data"
    assert structured["truncated"] is False
    assert json.loads(content[0].text) == structured
    return structured["data"]


class TestFastMCPContract:

    @pytest.mark.parametrize("tool", ["read_crawl_data", "aggregate_crawl_data"])
    def test_schema_exposes_filters_array_of_strict_objects(self, tool):
        schema = _schema(tool)
        props = schema["properties"]
        assert "filters" in props  # order: test_existing_parameters_keep_their_order
        array = next(s for s in props["filters"]["anyOf"] if s.get("type") == "array")
        assert array["items"] == {"$ref": "#/$defs/RowFilter"}
        row = schema["$defs"]["RowFilter"]
        assert row["type"] == "object"
        assert row["additionalProperties"] is False
        # value and compare_column are the two comparison sources: each is
        # optional on its own, and exactly one is required by RowFilter's
        # model validator (tests/test_column_comparisons.py).
        assert set(row["properties"]) == {"column", "value", "compare_column", "mode"}
        assert set(row["required"]) == {"column"}
        assert row["properties"]["mode"]["default"] == "contains"
        assert {s["type"] for s in row["properties"]["value"]["anyOf"]} == \
            {"string", "integer", "number", "null"}
        assert {s["type"] for s in row["properties"]["compare_column"]["anyOf"]} == \
            {"string", "null"}
        assert "filters" not in schema.get("required", [])

    def test_existing_parameters_keep_their_order(self):
        assert list(_schema("read_crawl_data")["properties"]) == [
            "export_id", "file", "limit", "offset", "filter_column", "filter_value",
            "filter_mode", "columns", "filters", "max_cell_chars", "sort_by",
            "sort_order", "sort_type", "summary_query"]
        assert list(_schema("aggregate_crawl_data")["properties"]) == [
            "export_id", "file", "group_by", "top", "filter_column", "filter_value",
            "filter_mode", "filters", "max_cell_chars"]

    def test_community_tool_count(self):
        assert len(asyncio.run(server.mcp.list_tools())) == 8

    def test_call_with_a_structured_filters_list(self):
        out = _call("read_crawl_data", {
            "export_id": EXPORT, "file": INLINKS, "columns": "Origen",
            "filters": [{"column": "Tipo", "value": "Hipervínculo", "mode": "exact"},
                        {"column": "Código de respuesta", "value": 301, "mode": "exact"}]})
        assert out == f"No matching rows in {INLINKS}."
        out = _call("aggregate_crawl_data", {
            "export_id": EXPORT, "file": "sizes.csv", "group_by": "Status Code",
            "filters": [{"column": "Size (bytes)", "value": 102400, "mode": "gte"}]})
        assert "Total: 3 rows (filtered: Size (bytes) gte '102400')" in out

    def test_call_with_a_json_stringified_filters_list(self):
        filters = json.dumps([{"column": "Size (bytes)", "value": 0, "mode": "lte"}])
        out = _call("read_crawl_data", {"export_id": EXPORT, "file": "sizes.csv",
                                        "columns": "Address", "filters": filters})
        assert _addresses(out) == [U + "b", U + "e"]

    @pytest.mark.parametrize("filters", [
        [{"column": "Size (bytes)", "value": 1, "operator": "gt"}],
        json.dumps([{"column": "Size (bytes)", "value": 1, "operator": "gt"}]),
    ], ids=["list", "json-string"])
    def test_unknown_key_fails_instead_of_falling_back_to_contains(self, filters):
        with pytest.raises(ToolError, match="extra_forbidden|Extra inputs are not permitted"):
            _call("read_crawl_data", {"export_id": EXPORT, "file": "sizes.csv",
                                      "filters": filters})

    @pytest.mark.parametrize("value", [True, False])
    def test_boolean_value_fails_through_fastmcp(self, value):
        with pytest.raises(ToolError, match="value"):
            _call("aggregate_crawl_data", {"export_id": EXPORT, "file": "sizes.csv",
                                           "filters": [{"column": "Status Code", "value": value}]})

    def test_missing_value_fails_through_fastmcp(self):
        with pytest.raises(ToolError, match="needs either value or compare_column"):
            _call("read_crawl_data", {"export_id": EXPORT, "file": "sizes.csv",
                                      "filters": [{"column": "Status Code"}]})

    def test_legacy_payload_is_preserved_inside_untrusted_envelope(self):
        out = _call("read_crawl_data", {"export_id": EXPORT, "file": "sizes.csv",
                                        "filter_column": "Status Code", "filter_value": "200",
                                        "filter_mode": "exact"})
        assert out == LEGACY_EXPECTED["read_exact"]
