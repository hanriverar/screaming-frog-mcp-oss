"""MVP-5: resolve a crawl to its local Crawl Board link only after the running Crawl Hub vouches for it.

The Crawl Board selects a crawl only when the Hub's History (``GET /api/v1/history``: the latest run of each
crawl_id, completed, recorded in PostgreSQL) lists it. This module applies the same rule from the MCP side, over
the same loopback transport the MVP-3 archive trust uses (``127.0.0.1:$SF_HUB_PORT``, no proxy, no redirect,
bounded responses), so Claude and the Board agree on one crawl identity:

1. ``crawl_id`` must be canonical (``crawl-`` + 8 hex) before anything is asked.
2. History is paged to its end (newest first) until the id is found; absence on page 1 is not absence.
3. A recorded crawl's evidence state comes from ``GET /api/v1/crawls/{id}/issues`` and ``/overview`` (the
   Board's own reads).
4. An unrecorded id is classified from ``GET /api/v1/jobs`` (running, cancelled, interrupted...) or is unknown.
5. Links are built only from the fixed host ``127.0.0.1``, the validated ``SF_BOARD_PORT`` and the verified id,
   in exactly the format the Board's ``boardHref`` / ``pagesHref`` produce. Nothing stored (an origin, a
   locator) ever becomes part of a URL, and no credential or token is ever included.

Read-only: GET requests only, no database driver or store is imported, nothing is written, no browser is opened.
"""

from __future__ import annotations

import json
import os
import re
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request

from .export_trust import _MAX_RESPONSE_BYTES, _OPENER, _PORT, _TIMEOUT_SECONDS, HUB_PORT_ENV
from .source_provenance import parse_provenance

# The closed issue-rule registry, spelled out: core/issues.py may be imported only by core/internal_snapshot.py
# (tests/test_issue_engine_core.py), so tests/test_19l_parity.py pins this set to ISSUE_RULES instead.
_RULE_IDS = frozenset({"http_4xx", "http_5xx", "non_indexable", "noindex",
                       "derived_redirect_chain_start", "derived_redirect_loop_start"})

BOARD_PORT_ENV = "SF_BOARD_PORT"
BOARD_HOST = "127.0.0.1"
CRAWL_ID = re.compile(r"crawl-[0-9a-f]{8}")
_HISTORY_PAGE = 100  # the Hub's MAX_LIMIT
_HISTORY_MAX_OFFSET = 10_000  # the Hub's MAX_OFFSET
_REASON = re.compile(r"[a-z0-9_]{1,64}")
_EXPORT_ID = re.compile(r"export-[0-9a-f]{8}")


class HubUnavailable(Exception):
    """The Hub could not answer. ``reason`` is one fixed token; no address, body or driver text."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _port(name: str) -> Optional[int]:
    raw = os.environ.get(name, "")
    return int(raw) if _PORT.fullmatch(raw) is not None and int(raw) <= 65535 else None


def board_port() -> Optional[int]:
    """The configured Board port (canonical ASCII 1..65535), or ``None``. Never guessed."""
    return _port(BOARD_PORT_ENV)


def board_links(port: int, crawl_id: str) -> dict:
    """The Board deep links of one verified crawl. Mirrors apps/web ``boardHref`` / ``pagesHref`` output exactly."""
    if CRAWL_ID.fullmatch(crawl_id) is None or type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("invalid board link input")
    base = f"http://{BOARD_HOST}:{port}/?"
    return {
        "overview": base + urlencode({"view": "complete", "crawl_id": crawl_id}),
        "issues": base + urlencode({"view": "issues", "crawl_id": crawl_id}),
        "pages": base + urlencode({"view": "pages", "offset": "0", "crawl_id": crawl_id}),
        "projects": base + urlencode({"view": "projects"}),
        "report": f"http://{BOARD_HOST}:{port}/report?" + urlencode({"crawl_id": crawl_id}),
    }


def _get(path: str):
    """``(status, body)`` from the loopback Hub: 200 with parsed JSON, or 404 with ``None``. Else HubUnavailable."""
    port = _port(HUB_PORT_ENV)
    if port is None:
        raise HubUnavailable("hub_not_configured")
    request = Request(f"http://127.0.0.1:{port}{path}", headers={"accept": "application/json"})
    try:
        with _OPENER.open(request, timeout=_TIMEOUT_SECONDS) as response:
            data = response.read(_MAX_RESPONSE_BYTES + 1)
    except HTTPError as exc:
        if exc.code == 404:
            return 404, None
        # 503 is the Hub's fixed answer when PostgreSQL is not configured or not reachable behind it.
        raise HubUnavailable("database_unavailable" if exc.code == 503 else "hub_refused") from None
    except (URLError, OSError, ValueError):
        raise HubUnavailable("hub_unreachable") from None
    if len(data) > _MAX_RESPONSE_BYTES:
        raise HubUnavailable("hub_malformed")
    try:
        return 200, json.loads(data)
    except (ValueError, UnicodeError):
        raise HubUnavailable("hub_malformed") from None


def _count(value) -> bool:
    return type(value) is int and 0 <= value <= 2**53 - 1  # the Board's safe-integer bound


def _history_page(offset: int, limit: int) -> tuple:
    """``(total, rows)`` of one History page; each row is shape-checked, or the whole answer is malformed."""
    status, body = _get("/api/v1/history?" + urlencode({"limit": str(limit), "offset": str(offset)}))
    if status != 200 or type(body) is not dict or body.get("available") is not True:
        raise HubUnavailable("hub_malformed")
    total, rows = body.get("total"), body.get("crawls")
    if not _count(total) or type(rows) is not list or len(rows) > limit:
        raise HubUnavailable("hub_malformed")
    for row in rows:
        if (type(row) is not dict or type(row.get("crawl_id")) is not str
                or CRAWL_ID.fullmatch(row["crawl_id"]) is None or not _count(row.get("recorded_export_count"))):
            raise HubUnavailable("hub_malformed")
    return total, rows


def latest_recorded(limit: int = 5) -> tuple:
    """``(total, newest rows)`` from History page 1."""
    return _history_page(0, limit)


def find_recorded(crawl_id: str) -> Optional[dict]:
    """The History row of ``crawl_id`` (any page), or ``None`` when History does not list it.

    The Hub serves offsets up to ``_HISTORY_MAX_OFFSET``, so the last readable window starts there and may overlap
    the one before it. A crawl still unseen beyond that window can be neither shown nor denied: HubUnavailable.
    """
    offset = 0
    # ponytail: offset paging; a crawl recorded mid-walk only shifts rows later (seen twice, never skipped).
    while True:
        total, rows = _history_page(offset, _HISTORY_PAGE)
        for row in rows:
            if row["crawl_id"] == crawl_id:
                return row
        end = offset + len(rows)
        if not rows or end >= total:
            return None
        if offset >= _HISTORY_MAX_OFFSET:
            raise HubUnavailable("history_beyond_limit")
        offset = min(end, _HISTORY_MAX_OFFSET)


def evidence(crawl_id: str, part: str = "issues") -> dict:
    """The Board's own evidence read for one panel: ``issues`` (verified Internal:All rules, which also back Pages)
    or ``overview`` (distributions). ``{"available": True, export_id, captured_at, provenance}`` or
    ``{"available": False, "reason": token}``. ``provenance`` is the Hub's contracted two-key claim, ``None`` when an
    older Hub reports none (never inferred); a present but malformed one is contradictory evidence: hub_malformed."""
    if part not in ("issues", "overview"):
        raise ValueError("unknown evidence part")
    status, body = _get(f"/api/v1/crawls/{crawl_id}/{part}")
    if status == 404:
        return {"available": False, "reason": "not_recorded"}
    if type(body) is not dict or body.get("crawl_id") != crawl_id or type(body.get("available")) is not bool:
        raise HubUnavailable("hub_malformed")
    if body["available"]:
        source = body.get("source")
        if (type(source) is not dict or type(source.get("export_id")) is not str
                or _EXPORT_ID.fullmatch(source["export_id"]) is None or type(source.get("captured_at")) is not str
                or len(source["captured_at"]) > 40 or not source["captured_at"].isprintable()):
            raise HubUnavailable("hub_malformed")
        provenance = None
        if "provenance" in source:
            if parse_provenance(source["provenance"]) is None:
                raise HubUnavailable("hub_malformed")
            provenance = source["provenance"]
        return {"available": True, "export_id": source["export_id"], "captured_at": source["captured_at"],
                "provenance": provenance, "rows": _rows(body, part)}
    reason = body.get("reason")
    return {"available": False, "reason": reason if type(reason) is str and _REASON.fullmatch(reason) else "unknown"}


_ROW_KEYS = {"issues": ("issues", ("rule_id", "state", "evaluated_count", "affected_count")),
             "overview": ("composition", ("label", "count", "total"))}


def _rows(body: dict, part: str) -> Optional[list]:
    """The stored rows the Board draws (issue rules / composition), as the Hub served them: ``None`` when an older
    Hub sends none, a shape-checked list otherwise. Never recomputed here, so MCP and Board show one set of numbers."""
    key, fields = _ROW_KEYS[part]
    if key not in body:
        return None
    rows = body[key]
    if type(rows) is not list or len(rows) > 200:
        raise HubUnavailable("hub_malformed")
    out = []
    for row in rows:
        if type(row) is not dict:
            raise HubUnavailable("hub_malformed")
        label = row.get(fields[0])
        # 200 = the Hub's MAX_LABEL_CHARS and the Board's bound; a localized overview label can exceed 64.
        if type(label) is not str or not 0 < len(label) <= 200 or not label.isprintable():
            raise HubUnavailable("hub_malformed")
        if part == "issues":
            # Same closed registry the Board enforces: a rule id the Hub invents never reaches a prompt.
            if label not in _RULE_IDS:
                raise HubUnavailable("hub_malformed")
            if (row.get("state") not in ("available", "unavailable") or not _count(row.get("evaluated_count"))
                    or not _count(row.get("affected_count")) or row["affected_count"] > row["evaluated_count"]):
                raise HubUnavailable("hub_malformed")
            out.append({"id": label, "state": row["state"], "evaluated": row["evaluated_count"],
                        "affected": row["affected_count"]})
        else:
            # The Hub serves total=null for a row whose export table has no total column (e.g. CSS); that is
            # valid evidence, not a malformed body.
            total = row.get("total")
            if not _count(row.get("count")) or (total is not None and not _count(total)):
                raise HubUnavailable("hub_malformed")
            out.append({"id": label, "count": row["count"], "total": total})
    return out


def job_state(crawl_id: str) -> Optional[str]:
    """The Hub job snapshot's state of ``crawl_id`` (job metadata only, never proof of an export), or ``None``."""
    status, body = _get("/api/v1/jobs")
    if status != 200 or type(body) is not dict or type(body.get("jobs")) is not list:
        raise HubUnavailable("hub_malformed")
    for job in body["jobs"]:
        if type(job) is dict and job.get("crawl_id") == crawl_id:
            state = job.get("state")
            return state if type(state) is str and _REASON.fullmatch(state) else "unknown"
    return None


def board_reachable(url: str) -> bool:
    """Whether the local Board answered HTTP 200 for ``url`` now. Says nothing about any browser."""
    try:
        with _OPENER.open(Request(url, headers={"accept": "text/html"}), timeout=_TIMEOUT_SECONDS) as response:
            return response.status == 200
    except (URLError, OSError, ValueError):
        return False


_REPORT_TIMEOUT_SECONDS = 30  # the Board reads the Hub several times to build one report
_MAX_REPORT_BYTES = 5_000_000  # apps/web seo-report.ts MAX_REPORT_BYTES


def report_check(url: str, crawl_id: str, export_id: str) -> Optional[int]:
    """Size in bytes of an HTML report the Board generated just now for exactly this crawl and export, else None.

    MVP-6: proves the download works at render time; the bytes are discarded, nothing is written.
    """
    try:
        with _OPENER.open(Request(url, headers={"accept": "text/html"}), timeout=_REPORT_TIMEOUT_SECONDS) as response:
            disposition = response.headers.get("content-disposition", "")
            if (response.status != 200 or not disposition.startswith("attachment;")
                    or not response.headers.get("content-type", "").startswith("text/html")):
                return None
            data = response.read(_MAX_REPORT_BYTES + 1)
    except (URLError, OSError, ValueError):
        return None
    if len(data) > _MAX_REPORT_BYTES:
        return None
    text = data.decode("utf-8", "replace")
    return len(data) if crawl_id in text and export_id in text else None


def display_origin(value) -> str:
    """A recorded origin as inert display text (never a URL component): printable ASCII, bounded, else withheld."""
    if type(value) is str and 0 < len(value) <= 200 and value.isascii() and value.isprintable():
        return value
    return "(origin withheld: not plain printable ASCII)"
