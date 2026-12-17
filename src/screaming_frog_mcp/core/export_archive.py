"""MVP-3: durable retention of PostgreSQL-recorded exports (the archive every reader binds first).

The MCP's temp export root is swept after its TTL, so a recorded export read ``expired`` an hour later.
``archive_recorded_export`` copies ONE recorded export, only after the certified binding
(``verify_recorded_export`` against the recorded manifest SHA-256 and artifact inventory, then every
artifact byte-verified), into ``archive_root / export_id``. The copy is written from the verified bytes,
staged under a non-candidate name and renamed into place once; an existing archive entry is never
replaced or repaired. The archive authorises nothing by itself: the Hub readers and the MCP read tools
(through ``core.export_trust`` and the Hub) bind it to its crawl-associated PostgreSQL record again on every read.

No database, HTTP, process or Screaming Frog is touched here.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from pathlib import Path

from .export_manifest import (
    _EXPORT_ID,
    MANIFEST_NAME,
    ArtifactDigestError,
    _candidate_names,
    canonical_manifest_bytes,
    is_link,
    verify_artifact_digest,
    verify_recorded_export,
)

# ponytail: retained until removed by the owner; add a retention policy when archive size matters.
ARCHIVE_EXPORT_ROOT = Path.home() / ".local" / "share" / "sf-mcp-legacy" / "exports"
MAX_ARCHIVE_EXPORT_BYTES = 64 * 1024 * 1024  # all artifacts of one export, checked before any byte is read
STAGE_PREFIX = ".stage-"  # never an export-id candidate name: readers and scanners ignore it

OUTCOMES = ("archived", "exists", "expired", "tampered", "too_large")


def _write_new(path: Path, data: bytes) -> None:
    with open(path, "xb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())


def archive_recorded_export(source_root, archive_root, export) -> str:
    """Copy one recorded export (``RecordedExport``-shaped) into the archive. Returns one of ``OUTCOMES``.

    ``expired`` / ``tampered`` mean the source no longer binds to its record and nothing is written.
    An unexpected filesystem failure propagates; a failed copy leaves no archive entry behind.
    """
    outcome, export_dir, manifest = verify_recorded_export(
        source_root, export.export_id, export.manifest_sha256, export.artifacts
    )
    if outcome != "verified":
        return outcome
    archive_root = Path(archive_root)
    target = archive_root / export.export_id  # export_id is canonical: verify_recorded_export checked it
    if os.path.lexists(target):
        return "exists"
    if sum(artifact.size_bytes for artifact in manifest.artifacts) > MAX_ARCHIVE_EXPORT_BYTES:
        return "too_large"
    payload = []
    for artifact in manifest.artifacts:
        try:
            payload.append((artifact.locator, verify_artifact_digest(export_dir, artifact, MAX_ARCHIVE_EXPORT_BYTES)))
        except ArtifactDigestError as exc:
            if exc.reason == "unreadable":
                raise OSError("artifact unreadable") from None
            return "expired" if exc.reason == "missing" else "tampered"
    data = canonical_manifest_bytes(
        manifest.export_id, manifest.created, manifest.source, manifest.artifacts,
        schema_version=manifest.schema_version, request=manifest.request,
    )
    if hashlib.sha256(data).hexdigest() != export.manifest_sha256:
        return "tampered"

    archive_root.mkdir(parents=True, exist_ok=True)
    if is_link(archive_root) or not archive_root.is_dir():
        raise OSError("archive root is not a plain directory")
    # ponytail: a hard crash can leave a .stage-* directory; it is inert (never a candidate name).
    stage = Path(tempfile.mkdtemp(prefix=STAGE_PREFIX, dir=archive_root))
    try:
        for locator, raw in payload:
            path = stage.joinpath(*locator.split("/"))
            path.parent.mkdir(parents=True, exist_ok=True)
            _write_new(path, raw)
        _write_new(stage / MANIFEST_NAME, data)
        try:
            os.rename(stage, target)
        except OSError:
            if os.path.lexists(target):
                return "exists"  # a concurrent archiver won; its entry is bound on read like any other
            raise
    finally:
        if os.path.lexists(stage):
            shutil.rmtree(stage, ignore_errors=True)
    return "archived"


def pending_archive_ids(source_root, archive_root) -> tuple:
    """Export-id names present in the temp root and not yet in the archive (bounded scans, sorted)."""
    return tuple(sorted(set(_candidate_names(Path(source_root))) - set(_candidate_names(Path(archive_root)))))


def is_archived(archive_root, export_id) -> bool:
    """Whether a canonical ``export_id`` has an archive entry at all. Presence only: it vouches for nothing
    (``core.export_trust`` binds an entry to the Hub's PostgreSQL record before anything is read)."""
    if type(export_id) is not str or _EXPORT_ID.fullmatch(export_id) is None:
        return False
    return os.path.lexists(Path(archive_root) / export_id)


__all__ = [
    "ARCHIVE_EXPORT_ROOT",
    "MAX_ARCHIVE_EXPORT_BYTES",
    "OUTCOMES",
    "STAGE_PREFIX",
    "archive_recorded_export",
    "is_archived",
    "pending_archive_ids",
]
