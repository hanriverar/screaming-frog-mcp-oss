"""MVP-3: the running Crawl Hub vouches for an archived export before the MCP read tools may open it.

The archive directory alone proves nothing: a self-consistent manifest and matching artifact digests can be
written by anyone with file access. ``trusted_archived_export`` asks the Hub -- the PostgreSQL authority the
Crawl Board already reads, at ``127.0.0.1:$SF_HUB_PORT`` -- for the export's crawl-associated record
(``GET /api/v1/exports/{export_id}``), then binds the archived directory to that record's manifest SHA-256 and
complete artifact inventory (``verify_recorded_export``, the Hub readers' own rule). The caller still
byte-verifies each artifact it reads.

Fail closed: no or malformed ``SF_HUB_PORT``, a Hub that is down, answers with an error, redirects or returns
anything malformed raises ``ArchiveTrustUnavailable``; no matching record, or a directory that does not bind
to it, is ``None``. Nothing ever falls back to the directory's own manifest. Loopback only, no proxy, no
redirect, bounded response. No database driver or store is imported here.
"""

from __future__ import annotations

import json
import os
import re
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from . import export_archive
from .export_manifest import _EXPORT_ID, ExportArtifact, ManifestError, verify_recorded_export

HUB_PORT_ENV = "SF_HUB_PORT"
_PORT = re.compile(r"[1-9][0-9]{0,4}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_TIMEOUT_SECONDS = 5
_MAX_RESPONSE_BYTES = 1024 * 1024
_MAX_RECORDS = 50


class ArchiveTrustUnavailable(Exception):
    """The Hub could not vouch either way (not configured, unreachable, failing, malformed). Fixed text."""


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None  # a redirect becomes an HTTPError: the record must come from the loopback Hub itself


_OPENER = build_opener(ProxyHandler({}), _NoRedirect)


def _fetch_record(export_id: str) -> Optional[dict]:
    port = os.environ.get(HUB_PORT_ENV, "")
    if _PORT.fullmatch(port) is None or int(port) > 65535:
        raise ArchiveTrustUnavailable("hub not configured")
    request = Request(f"http://127.0.0.1:{port}/api/v1/exports/{export_id}", headers={"accept": "application/json"})
    try:
        with _OPENER.open(request, timeout=_TIMEOUT_SECONDS) as response:
            data = response.read(_MAX_RESPONSE_BYTES + 1)
    except HTTPError as exc:
        if exc.code == 404:
            return None  # the Hub answered: no crawl-associated record of this export
        raise ArchiveTrustUnavailable("hub refused") from None
    except (URLError, OSError, ValueError):
        raise ArchiveTrustUnavailable("hub unreachable") from None
    if len(data) > _MAX_RESPONSE_BYTES:
        raise ArchiveTrustUnavailable("hub response too large")
    try:
        return json.loads(data)
    except (ValueError, UnicodeError):
        raise ArchiveTrustUnavailable("hub response malformed") from None


def _records(body, export_id: str) -> list:
    """``[(manifest_sha256, artifacts)]`` from the exact response shape, or ``ArchiveTrustUnavailable``."""
    try:
        if type(body) is not dict or set(body) != {"export_id", "records"} or body["export_id"] != export_id:
            raise ValueError
        raw = body["records"]
        if type(raw) is not list or not 1 <= len(raw) <= _MAX_RECORDS:
            raise ValueError
        records = []
        for item in raw:
            if type(item) is not dict or set(item) != {"manifest_sha256", "artifacts"}:
                raise ValueError
            digest, artifacts = item["manifest_sha256"], item["artifacts"]
            if type(digest) is not str or _SHA256.fullmatch(digest) is None or type(artifacts) is not list:
                raise ValueError
            parsed = []
            for a in artifacts:
                if type(a) is not dict or set(a) != {"locator", "size_bytes", "sha256"}:
                    raise ValueError
                parsed.append(ExportArtifact(a["locator"], a["size_bytes"], a["sha256"]))  # validates every field
            records.append((digest, tuple(parsed)))
        return records
    except (ValueError, TypeError, ManifestError):
        raise ArchiveTrustUnavailable("hub response malformed") from None


def trusted_archived_export(export_id: str) -> Optional[tuple]:
    """``(export_dir, manifest)`` when the Hub's PostgreSQL record binds the archived export, else ``None``.

    Raises ``ArchiveTrustUnavailable`` when the Hub cannot be consulted or answers malformed data.
    """
    if type(export_id) is not str or _EXPORT_ID.fullmatch(export_id) is None:
        return None
    body = _fetch_record(export_id)
    if body is None:
        return None
    for digest, artifacts in _records(body, export_id):
        outcome, export_dir, manifest = verify_recorded_export(
            export_archive.ARCHIVE_EXPORT_ROOT, export_id, digest, artifacts
        )
        if outcome == "verified":
            return export_dir, manifest
    return None


__all__ = ["ArchiveTrustUnavailable", "HUB_PORT_ENV", "trusted_archived_export"]
