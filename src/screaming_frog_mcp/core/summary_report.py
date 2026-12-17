"""Deterministic Screaming Frog summary-report parsing shared by adapters.

Summary reports (crawl_overview.csv and similar) are vertical key-value /
section layouts, not tabular CSVs. The functions here only detect and parse
them from supplied text; they avoid FastMCP, filesystem ownership, export
registries, and rendered MCP output.

``iter_summary_report_rows`` is the one CSV state machine: it classifies each
non-blank row (preamble pair, section header, or data row) and yields the
original, unformatted cells alongside that classification.
``parse_sf_summary_report`` is a thin renderer built on top of it, producing
the same ``{section, title, columns, text}`` records as before -- ``text`` is
rendered display prose, never re-parsed back into numbers by any other
consumer.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from typing import Optional


def is_sf_summary_report(first_line: str) -> bool:
    """Detect whether a CSV file is an SF summary report (e.g. crawl_overview.csv).

    SF summary reports are vertical key-value layouts, not tabular CSVs.
    The first row is always a two-cell pair whose value is the crawled site:
    "Site Crawled","https://..." -- but the key is localized by the SF UI
    language ("Sitio rastreado" on an es_NI install), so we match on the
    structure (two cells, second one a URL) instead of the English label.
    A tabular export's header row is column names, never a URL.
    """
    try:
        cells = next(csv.reader([first_line]))
    except (csv.Error, StopIteration):
        return False
    return (
        len(cells) == 2
        and bool(cells[0].strip())
        and cells[1].strip().lower().startswith(("http://", "https://"))
    )


def is_number_cell(cell: str) -> bool:
    return cell.replace(",", "").replace(".", "").replace("%", "").isdigit()


@dataclass(frozen=True)
class SummaryReportRow:
    """One non-blank record from a summary report, before any rendering.

    ``kind`` is ``"preamble"`` (a key-value pair before the first section),
    ``"header"`` (the row that opened a section: 1-cell or multi-column), or
    ``"data"`` (a row inside a section). ``cells`` is the original, unformatted,
    whitespace-stripped cell list -- never reconstructed from rendered text.
    ``parse_sf_summary_report`` skips ``"header"`` rows (section headers are
    not records); ``core.crawl_overview`` uses them to see a section even when
    it has zero data rows.
    """

    kind: str
    section: Optional[int]
    title: Optional[str]
    columns: list
    cells: tuple


def iter_summary_report_rows(f):
    """Yield one ``SummaryReportRow`` per non-blank record, structure matched only.

    See ``parse_sf_summary_report`` for the row-shape rules this classifies
    (key-value preamble, 1-cell section header, multi-column table header,
    data row, blank separator). Structure is matched, never labels, so any SF
    UI language parses the same.
    """
    section = None
    title = None
    columns = []

    for row in csv.reader(f):
        if not row or all(cell.strip() == "" for cell in row):
            continue

        cells = [cell.strip() for cell in row]

        # Key-value pairs only appear before the first section.
        if len(cells) == 2 and cells[0] and cells[1] and section is None:
            yield SummaryReportRow("preamble", None, None, [], tuple(cells))
            continue

        is_label_only = all(c == "" for c in cells[1:])
        is_table_header = (
            len(cells) >= 3
            and len([c for c in cells if c]) >= 2
            and not any(is_number_cell(c) for c in cells if c)
        )
        if cells[0] and not is_number_cell(cells[0]) and (is_label_only or is_table_header):
            section = 0 if section is None else section + 1
            title = cells[0]
            columns = [c for c in cells[1:] if c] if is_table_header else []
            yield SummaryReportRow("header", section, title, columns, tuple(cells))
            continue

        yield SummaryReportRow("data", section, title, columns, tuple(cells))


def parse_sf_summary_report(f) -> list:
    """Parse an SF summary report (crawl_overview.csv and similar) into records.

    These files have:
    - Header key-value pairs (2 cells): "Site Crawled","https://example.com/"
    - Section headers (1 cell): "Internal"
    - Table headers (3+ text cells): "Response Time (Seconds)","URLs","% of Total"
      The first cell names the table, the rest name its columns. It opens a
      new table exactly like a 1-cell section header does.
    - Data rows (3-5 cells): "label","count","percent","total","description"
    - Blank rows separating sections

    Structure is matched, never labels, so any SF UI language parses the same.
    Returns one dict per record (a key-value pair or a data row):
    {"section": int or None, "title": str, "columns": list, "text": str}.
    `section` is a sequence number identifying which table the record is in.
    """
    records = []
    for row in iter_summary_report_rows(f):
        if row.kind == "header":
            continue
        cells = row.cells
        if row.kind == "preamble":
            records.append({"section": None, "title": None, "columns": [],
                            "text": f"{cells[0]}: {cells[1]}"})
            continue
        if len(cells) >= 3:
            text = f"{cells[0]}: {cells[1]} ({cells[2]})"
        else:
            text = " | ".join(cells)
        records.append({"section": row.section, "title": row.title, "columns": row.columns, "text": text})

    return records
