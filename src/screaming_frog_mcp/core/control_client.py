"""Opt-in localhost-only control transport for the existing legacy MCP tools.

No trusted credentials or Hub URL are inferred. If SF_MVP2_HUB_URL is present
but invalid, requests FAIL; they never silently fall back to direct crawling.

A request can outlast its caller's patience while the Hub keeps working. Each operation therefore has its
own timeout, and an answer that never arrived is reported as UNKNOWN, never as a refusal: a start is
recovered by asking again with the same approval (the Hub never starts a second crawler for it), and a
stop by reading the crawl's status (MVP-7/L15).
"""
from __future__ import annotations

import asyncio
import json
import os
import re
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


_OPENER = build_opener(ProxyHandler({}), _NoRedirect)

_HUB_URL = re.compile(r"^http://127\.0\.0\.1:([1-9][0-9]{0,4})$")
_APPROVAL = re.compile(r"^[A-Za-z0-9_-]{12,64}$")
_CRAWL_ID = re.compile(r"^crawl-[0-9a-f]{8}$")
_SAFE_DETAIL = re.compile(r"^[A-Za-z0-9 .,:;'()_/-]{1,160}$")

# Longer than the Hub's own wait for the operation it answers: a start waits up to 20s (then answers
# "launching"), a stop is bounded by the process layer at about 31s, a status read by one log read.
_TIMEOUTS = {"POST": 30, "DELETE": 45, "GET": 15}


class HubAnswerUnknown(ValueError):
    """No answer arrived in time (or the connection dropped): the operation may or may not have happened."""


class HubRefused(ValueError):
    """The Hub answered with a refusal; detail is one of its short fixed texts, or empty."""

    def __init__(self, status: int, detail: str):
        super().__init__("Hub coordinator refused the request")
        self.status = status
        self.detail = detail


def proxy_selected() -> bool:
    return "SF_MVP2_HUB_URL" in os.environ


def _refusal_detail(error: HTTPError) -> str:
    try:
        detail = json.loads(error.read(2048)).get("detail")
    except (OSError, ValueError, UnicodeError, AttributeError):
        return ""
    return detail if detail in ("approval already consumed", "coordinator already owns one active crawl") else ""


def _post(method: str, route: str, data: dict | None) -> dict:
    base = os.environ.get("SF_MVP2_HUB_URL", "")
    token = os.environ.get("SF_MVP2_HUB_TOKEN", "")
    match = _HUB_URL.fullmatch(base)
    if match is None or int(match.group(1)) > 65535 or len(token) < 32:
        raise ValueError("coordinator transport not configured")
    body = json.dumps(data).encode("utf-8") if data is not None else None
    req = Request(base + route, data=body, method=method, headers={
        "x-sf-mvp2-token": token,
        "accept": "application/json",
        **({"content-type": "application/json"} if data is not None else {}),
    })
    try:
        with _OPENER.open(req, timeout=_TIMEOUTS.get(method, 8)) as r:
            if r.status != 200:
                raise HubAnswerUnknown("coordinator returned unexpected status")
            result = json.loads(r.read(16_384))
    except HTTPError as exc:
        # Never leak network addresses, bearer token or response body to users: only a vetted fixed text.
        if exc.code not in (400, 401, 403, 404, 409, 422):
            raise HubAnswerUnknown("coordinator returned an ambiguous HTTP status") from exc
        raise HubRefused(exc.code, _refusal_detail(exc)) from exc
    except (URLError, OSError, HTTPException) as exc:  # HTTPException: e.g. IncompleteRead, a cut-off answer
        if isinstance(getattr(exc, "reason", None), ConnectionRefusedError) or isinstance(exc, ConnectionRefusedError):
            raise ValueError("Hub coordinator unavailable or request rejected") from exc  # nothing was sent
        raise HubAnswerUnknown("no answer from the Hub coordinator") from exc
    except (ValueError, UnicodeError, json.JSONDecodeError) as exc:
        raise HubAnswerUnknown("coordinator returned an unreadable response") from exc
    if not isinstance(result, dict):
        raise HubAnswerUnknown("coordinator returned malformed data")
    return result


def _refusal_text(exc: HubRefused, what: str) -> str:
    detail = f": {exc.detail}" if exc.detail else ""
    hint = ""
    if exc.detail in ("approval already consumed", "coordinator already owns one active crawl"):
        hint = (" If an earlier request for this approval timed out, that crawl may have started: "
                "call list_crawl_jobs to find it.")
    return f"ERROR: Hub coordinator refused to {what}{detail}.{hint}"


async def proxy_start(url: str) -> str:
    approval_id = os.environ.get("SF_MVP2_APPROVAL_ID", "")
    if not _APPROVAL.fullmatch(approval_id):
        return "ERROR: Coordinator authorization is not configured."
    try:
        body = await asyncio.to_thread(
            _post, "POST", "/api/v1/jobs",
            {"approval_id": approval_id, "url": url},
        )
        crawl_id = body.get("crawl_id")
        if body.get("state") == "launching" and crawl_id is None:
            return ("The Hub coordinator is still starting this crawl; it has no Crawl ID yet.\n"
                    
                    "Next: call crawl_site again with the same URL in a few seconds. The Hub never starts a "
                    "second crawl for the same approval: it returns this crawl's Crawl ID once it exists.")
        if not isinstance(crawl_id, str) or not _CRAWL_ID.fullmatch(crawl_id):
            raise HubAnswerUnknown("crawl identity missing")
        again = ("This approval had already started this crawl; no second crawl was started.\n"
                 if body.get("replayed") is True else "")
        return (f"Crawl started under the central Hub coordinator.\n{again}"
                f"Crawl ID: {crawl_id}\n"
                f"Next: call crawl_status(crawl_id='{crawl_id}').")
    except HubAnswerUnknown:
        return ("ERROR: The Hub coordinator did not answer in time, so it is UNKNOWN whether the crawl "
                "started. Call crawl_site again with the same URL: the Hub never starts a second crawl for "
                "the same approval and returns the Crawl ID if one exists. Do not assume it failed.")
    except HubRefused as exc:
        return _refusal_text(exc, "start this crawl")
    except ValueError:
        return "ERROR: Hub coordinator rejected or could not start this crawl."


async def proxy_status(crawl_id: str) -> str:
    if not _CRAWL_ID.fullmatch(crawl_id):
        return "ERROR: Malformed crawl ID."
    try:
        body = await asyncio.to_thread(_post, "GET", "/api/v1/jobs/" + crawl_id, None)
        content = body.get("detail")
        if not isinstance(content, str) or not content:
            raise ValueError("status missing")
        return "Coordinator responded; detailed status is withheld in Community Edition. Consult the coordinator locally."
    except HubAnswerUnknown:
        return ("ERROR: The Hub coordinator did not answer in time; the crawl's state is unknown. "
                f"Call crawl_status(crawl_id='{crawl_id}') again.")
    except ValueError:
        return "ERROR: Hub crawl status unavailable or not owned by this coordinator."


async def proxy_stop(crawl_id: str) -> str:
    if not _CRAWL_ID.fullmatch(crawl_id):
        return "ERROR: Malformed crawl ID."
    try:
        body = await asyncio.to_thread(_post, "DELETE", "/api/v1/jobs/" + crawl_id, None)
        content = body.get("detail")
        if not isinstance(content, str) or not content:
            raise HubAnswerUnknown("stop outcome missing")
        return "Coordinator responded; cancellation outcome must be confirmed in the coordinator locally."
    except HubAnswerUnknown:
        return ("ERROR: The Hub coordinator did not answer in time; the stop outcome is UNKNOWN and the crawl "
                f"may already be stopping or stopped. Call crawl_status(crawl_id='{crawl_id}') to see its "
                "state; do not assume it was cancelled.")
    except ValueError:  # includes HubRefused: the Hub refused, so nothing it does not own was stopped
        return "ERROR: Hub cancellation request was rejected or could not be submitted. Check the coordinator for the outcome."
