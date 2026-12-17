"""Deterministic CSV query semantics shared by adapters.

The functions here deliberately avoid FastMCP, filesystem ownership, export
registries, and rendered MCP output. They operate only on supplied values,
rows, and file-like CSV streams.
"""

from __future__ import annotations

import csv
import operator
import re
import time
import regex as bounded_regex
import unicodedata
from decimal import Decimal, InvalidOperation
from typing import NamedTuple, Optional

FILTER_MODES = ("contains", "exact", "regex", "gt", "gte", "lt", "lte")
NUMERIC_FILTER_OPS = {
    "gt": operator.gt,
    "gte": operator.ge,
    "lt": operator.lt,
    "lte": operator.le,
}
PLAIN_NUMBER_HINT = (
    "requires a plain number such as 102400 or 354123.5 "
    "(no thousands separators or units)"
)

_PLAIN_NUMBER = re.compile(
    r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?",
    re.ASCII,
)


def parse_plain_number(text) -> Optional[Decimal]:
    """Return a Decimal for a plain ASCII decimal number, else None."""
    text = str(text).strip()
    if not _PLAIN_NUMBER.fullmatch(text):
        return None
    try:
        return Decimal(text)
    except (InvalidOperation, ValueError):
        return None


class CompiledFilter(NamedTuple):
    column: str
    mode: str
    value: str
    regex: Optional[bounded_regex.Pattern]
    threshold: Optional[Decimal]
    compare_column: Optional[str] = None
    regex_deadline: Optional[float] = None


def compile_filter(column, value, mode, where: str, compare_column=None):
    """Compile one filter while preserving the existing validation contract."""
    legacy = where == "filter_mode"
    mode = (mode or "contains").lower()
    if mode not in FILTER_MODES:
        allowed = ", ".join(FILTER_MODES)
        return None, (
            f"ERROR: filter_mode must be one of: {allowed}"
            if legacy
            else f"ERROR: {where}: mode must be one of: {allowed}"
        )

    if compare_column is not None:
        if mode == "regex":
            return None, (
                f"ERROR: {where}: mode 'regex' does not support compare_column: "
                f"the compared column holds data, not a regular-expression "
                f"pattern. Use value for a regex, or mode "
                f"{', '.join(m for m in FILTER_MODES if m != 'regex')}."
            )
        return CompiledFilter(column, mode, "", None, None, compare_column), None

    value = str(value)
    regex = threshold = deadline = None
    if mode == "regex":
        try:
            if len(value) > 512 or any(
                len(number) > 4 or int(number) > 1000
                for match in re.findall(r"\{(\d*)(?:,(\d*))?\}", value)
                for number in match if number
            ):
                raise bounded_regex.error("pattern exceeds complexity limits")
            re.compile(value, re.IGNORECASE)  # retain standard Python syntax and diagnostic compatibility
            regex = bounded_regex.compile(value, bounded_regex.VERSION0 | bounded_regex.IGNORECASE)
            deadline = time.monotonic() + 2.0
        except (re.error, bounded_regex.error, OverflowError, RecursionError) as exc:
            return None, (
                f"ERROR: Invalid regex pattern: {exc}"
                if legacy
                else f"ERROR: {where}: invalid regex pattern: {exc}"
            )
    elif mode in NUMERIC_FILTER_OPS:
        threshold = parse_plain_number(value)
        if threshold is None:
            return None, (
                f"ERROR: filter_mode '{mode}' {PLAIN_NUMBER_HINT}"
                if legacy
                else f"ERROR: {where}: mode '{mode}' {PLAIN_NUMBER_HINT}"
            )

    return CompiledFilter(column, mode, value, regex, threshold, regex_deadline=deadline), None


def filter_matches(row, flt: CompiledFilter) -> bool:
    """Return whether one row matches one compiled filter."""
    cell = row.get(flt.column) or ""

    if flt.compare_column is not None:
        other = row.get(flt.compare_column) or ""
        if flt.mode in NUMERIC_FILTER_OPS:
            left, right = parse_plain_number(cell), parse_plain_number(other)
            return (
                left is not None
                and right is not None
                and NUMERIC_FILTER_OPS[flt.mode](left, right)
            )
        if flt.mode == "exact":
            return cell.lower() == other.lower()
        return other.lower() in cell.lower()

    if flt.threshold is not None:
        number = parse_plain_number(cell)
        return (
            number is not None
            and NUMERIC_FILTER_OPS[flt.mode](number, flt.threshold)
        )
    if flt.mode == "exact":
        return cell.lower() == flt.value.lower()
    if flt.mode == "regex":
        remaining = flt.regex_deadline - time.monotonic()
        if remaining <= 0 or len(cell) > 16_384:
            raise TimeoutError("regex query resource limit")
        return bool(flt.regex.search(cell, timeout=min(0.025, remaining)))
    return flt.value.lower() in cell.lower()


def normalize_sort_text(text: str) -> str:
    """Normalize text sort keys exactly as the legacy adapter does."""
    decomposed = unicodedata.normalize("NFD", text.strip())
    return "".join(
        c for c in decomposed if not unicodedata.combining(c)
    ).casefold()


def sort_key(cell: str, sort_type: str):
    """Return the sort key for a cell, or None when it has no usable key."""
    if sort_type == "numeric":
        return parse_plain_number(cell)
    return normalize_sort_text(cell) or None


def disambiguate_headers(headers: list) -> list:
    """Rename repeated CSV headers by position without losing any cell."""
    taken = set(headers)
    seen = set()
    resolved = []
    for name in headers:
        if name and name in seen:
            n = 2
            while f"{name} [{n}]" in taken:
                n += 1
            resolved.append(f"{name} [{n}]")
            taken.add(resolved[-1])
        else:
            resolved.append(name)
        seen.add(name)
    return resolved


def dict_reader(file_obj) -> csv.DictReader:
    """Create a DictReader whose duplicate headers have unique names."""
    reader = csv.DictReader(file_obj)
    if reader.fieldnames:
        reader.fieldnames = disambiguate_headers(reader.fieldnames)
    return reader


def row_matches(row, compiled) -> bool:
    """Apply every compiled filter with AND semantics."""
    legacy, structured = compiled
    if legacy and not filter_matches(row, legacy):
        return False
    return all(filter_matches(row, flt) for flt in structured)


__all__ = [
    "FILTER_MODES",
    "NUMERIC_FILTER_OPS",
    "PLAIN_NUMBER_HINT",
    "CompiledFilter",
    "compile_filter",
    "dict_reader",
    "disambiguate_headers",
    "filter_matches",
    "normalize_sort_text",
    "parse_plain_number",
    "row_matches",
    "sort_key",
]
