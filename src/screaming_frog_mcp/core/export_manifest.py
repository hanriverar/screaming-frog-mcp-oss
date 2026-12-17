"""Shared, stdlib-only export manifest core (Phase 19E3-A).

Owns the safe, reusable filesystem mechanics behind the durable export inventory:
the shared export root, the canonical manifest, source identity, safe CSV artifact
validation, exact binary SHA-256 hashing, export-directory identity pinning,
create-once publication, a bounded reader/validator and a bounded root scanner.

It has no database, MCP or server dependency and reads no environment variable.

What this module does NOT claim. Hostile concurrent mutation of the export cache is
not made impossible. The hash describes the object that was actually opened; the
directory checks, the artifact checks and the final ``os.link`` are separate
operations, not one atomic step. Python offers no atomic no-follow open (nor a
directory-relative open) on Windows, so a same-user process with write access to the
cache could still race a junction or directory swap between a check and the next
operation. An edit that preserves both the size and ``mtime_ns`` cannot be detected.
On POSIX a pathname replacement is possible and is caught by the post-hash identity
comparison; on Windows the sharing rules block replacing an open file. A filesystem
without reliable file identity (``st_dev``/``st_ino``) or without hard links publishes
nothing. The threat model is a same-user process; a consumer that needs byte-level
trust re-verifies the recorded hash on demand.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import stat
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional, Sequence

from .crawl_inventory import CRAWL_FILE_EXTENSIONS, path_is_contained

# One shared root for the MCP and the Hub. No environment/config behaviour in 19E3.
DEFAULT_EXPORT_ROOT = Path.home() / ".cache" / "sf-mcp-community-edition" / "exports"

MANIFEST_NAME = ".export-manifest.json"
TEMP_MANIFEST_PREFIX = ".export-manifest-"
TEMP_MANIFEST_SUFFIX = ".tmp"

# Phase 19G2-A: v1 (19E3) and v2 (v1 + the executed export request) are both read and re-serialised
# with the version they were read as, never upgraded. Every builder default stays LEGACY_SCHEMA_VERSION,
# so only an explicit ExportRequest yields v2.
# Phase 19I2-S S1 (S-D1): v3 is the source-bound request-bearing ``crawl_file`` manifest (v2 plus
# ``source.sha256``). SCHEMA_VERSION stays 2, the request-bearing default; v3 is written only from an
# explicit bound source (S-D18). The supported set is this explicit tuple, never ">= 2" or "latest".
LEGACY_SCHEMA_VERSION = 1
SCHEMA_VERSION = 2
SOURCE_BOUND_SCHEMA_VERSION = 3
SUPPORTED_SCHEMA_VERSIONS = (LEGACY_SCHEMA_VERSION, SCHEMA_VERSION, SOURCE_BOUND_SCHEMA_VERSION)
MAX_REQUEST_VALUE = 2000  # equal to the server's MAX_INPUT_LENGTH for these CLI values (pinned by a test)

MAX_MANIFEST_BYTES = 1024 * 1024
MAX_ARTIFACTS = 1000
MAX_ARTIFACT_LOCATOR = 512
MAX_SOURCE_LOCATOR = 2000
MAX_LOCATOR_DEPTH = 8
MAX_LOCATOR_COMPONENT = 255
MAX_ENUMERATED_ENTRIES = 10_000
BIGINT_MAX = 2**63 - 1

HASH_CHUNK_BYTES = 1024 * 1024

MAX_SCAN_CANDIDATES = 1000
MAX_SCAN_ENTRIES = 10_000

# The retry window mirrors the bounded PermissionError pattern of the crawl-jobs
# file replacement (CRAWL_JOBS_REPLACE_SECONDS / LOCK_POLL_SECONDS in server.py).
LINK_RETRY_SECONDS = 0.5
LINK_RETRY_POLL_SECONDS = 0.025

logger = logging.getLogger(__name__)

_EXPORT_ID = re.compile(r"export-[0-9a-f]{8}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_DATABASE_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_DRIVE_PREFIX = re.compile(r"[A-Za-z]:")
_BOM = b"\xef\xbb\xbf"
_V1_KEYS = frozenset({"schema_version", "export_id", "created", "source", "artifacts"})
_TOP_KEYS = {  # S-D2: v3 has exactly the v2 key set; its digest lives inside ``source``
    LEGACY_SCHEMA_VERSION: _V1_KEYS,
    SCHEMA_VERSION: _V1_KEYS | {"request"},
    SOURCE_BOUND_SCHEMA_VERSION: _V1_KEYS | {"request"},
}
_ARTIFACT_KEYS = frozenset({"locator", "size_bytes", "sha256"})
_REQUEST_OPTIONS = (("--export-tabs", "export_tabs"), ("--bulk-export", "bulk_export"), ("--save-report", "save_report"))
_REQUEST_KEYS = frozenset(field for _, field in _REQUEST_OPTIONS)


class ManifestError(Exception):
    """A manifest (or one of its parts) is invalid. ``reason`` is a fixed safe token."""

    def __init__(self, reason: str = "manifest_invalid"):
        super().__init__(reason)
        self.reason = reason


class ExportScanError(Exception):
    """The export root cannot be scanned. The text is fixed and never contains a path."""


class ExportScanLimitExceeded(ExportScanError):
    """A hard scan cap was exceeded. Nothing was processed."""

    def __init__(self):
        super().__init__("export scan limit exceeded")


class _Abort(Exception):
    """Internal: publication fails closed for the whole manifest (fixed reason token)."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


# --- platform seams (thin on purpose: they exist so tests can observe or perturb them) ---


def _lstat(path):
    return os.lstat(path)


def _fstat(fd):
    return os.fstat(fd)


def _link(source, destination):
    os.link(source, destination)


def _is_link_stat(st) -> bool:
    return stat.S_ISLNK(st.st_mode) or bool(
        getattr(st, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def is_link(path) -> bool:
    """True for a symlink or a Windows reparse point; False when the path does not exist."""
    try:
        st = _lstat(path)
    except FileNotFoundError:
        return False
    return _is_link_stat(st)


def _identity(st) -> tuple:
    """(st_dev, st_ino), or fail closed when the filesystem does not expose a usable one."""
    dev, ino = st.st_dev, st.st_ino
    if not dev or not ino:
        raise _Abort("identity_unreliable")
    return (dev, ino)


def _open_readonly(path) -> int:
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    return os.open(path, flags)


# --- model ---------------------------------------------------------------------------------


def is_canonical_database_id(value) -> bool:
    """Full-match test for a canonical lowercase hyphenated UUID (no newline slack)."""
    return type(value) is str and _DATABASE_ID.fullmatch(value) is not None


def _valid_created(value) -> bool:
    if type(value) not in (int, float):
        return False
    try:
        return math.isfinite(value) and value > 0
    except OverflowError:
        return False


def _validate_locator(value, *, max_length: int, suffix_ok) -> str:
    """Validate a POSIX locator. Runs BEFORE any join or normalisation of the text."""
    if type(value) is not str or not 1 <= len(value) <= max_length or not value.isprintable():
        raise ManifestError()
    if (
        "\\" in value
        or value.startswith("/")
        or value.endswith("/")
        or "//" in value
        or _DRIVE_PREFIX.match(value)
    ):
        raise ManifestError()
    parts = value.split("/")
    if len(parts) > MAX_LOCATOR_DEPTH:
        raise ManifestError()
    for part in parts:
        if (
            not part
            or part in (".", "..")
            or ":" in part
            or part.endswith((".", " "))
            or len(part) > MAX_LOCATOR_COMPONENT
        ):
            raise ManifestError()
    if not suffix_ok(value):
        raise ManifestError()
    return value


def validate_artifact_locator(value) -> str:
    return _validate_locator(value, max_length=MAX_ARTIFACT_LOCATOR, suffix_ok=lambda v: v.endswith(".csv"))


def validate_source_locator(value) -> str:
    return _validate_locator(
        value,
        max_length=MAX_SOURCE_LOCATOR,
        suffix_ok=lambda v: v.lower().endswith(tuple(CRAWL_FILE_EXTENSIONS)),
    )


def locator_from_parts(parts: Iterable[str]) -> str:
    """Join host-native relative path components into a POSIX locator (not yet validated).

    Each component is checked on its own: a component that already contains a separator
    (a POSIX filename holding a backslash, for example) fails closed rather than being
    reinterpreted.
    """
    parts = tuple(parts)
    for part in parts:
        if type(part) is not str or "/" in part or "\\" in part:
            raise ManifestError()
    return "/".join(parts)


def artifact_locator_from_parts(parts: Iterable[str]) -> str:
    return validate_artifact_locator(locator_from_parts(parts))


def source_locator_from_parts(parts: Iterable[str]) -> str:
    return validate_source_locator(locator_from_parts(parts))


@dataclass(frozen=True)
class ExportSource:
    """Where an export came from: a saved crawl file OR a Screaming Frog database crawl.

    ``sha256`` (manifest v3, ``crawl_file`` only) is the source digest the manifest DECLARES: for a manifest the
    producing MCP published, the digest of the staged INPUT bytes Screaming Frog was allowed to load (S-D11). It
    is input-binding evidence, never proof of who produced the export's artifacts (19I2-R verdict C). v1 / v2
    sources carry none, and ``None`` is never serialised.
    """

    kind: str
    locator: Optional[str] = None
    database_id: Optional[str] = None
    sha256: Optional[str] = None

    def __post_init__(self):
        if self.kind == "crawl_file" and self.database_id is None:
            validate_source_locator(self.locator)
            if self.sha256 is not None and (type(self.sha256) is not str or _SHA256.fullmatch(self.sha256) is None):
                raise ManifestError()
        elif self.kind == "database_crawl" and self.locator is None and self.sha256 is None:  # S-D4: no digest
            if not is_canonical_database_id(self.database_id):
                raise ManifestError()
        else:
            raise ManifestError()

    def as_json(self) -> dict:
        if self.kind == "crawl_file":
            document = {"kind": self.kind, "locator": self.locator}
            if self.sha256 is not None:
                document["sha256"] = self.sha256
            return document
        return {"kind": self.kind, "database_id": self.database_id}


@dataclass(frozen=True)
class ExportArtifact:
    locator: str
    size_bytes: int
    sha256: str

    def __post_init__(self):
        validate_artifact_locator(self.locator)
        if type(self.size_bytes) is not int or not 0 <= self.size_bytes <= BIGINT_MAX:
            raise ManifestError()
        if type(self.sha256) is not str or _SHA256.fullmatch(self.sha256) is None:
            raise ManifestError()

    def as_json(self) -> dict:
        return {"locator": self.locator, "size_bytes": self.size_bytes, "sha256": self.sha256}


def _valid_request_value(value) -> bool:
    return value is None or (type(value) is str and 1 <= len(value) <= MAX_REQUEST_VALUE and value.isprintable())


@dataclass(frozen=True)
class ExportRequest:
    """The export operations an export actually executed (manifest v2, Phase 19G2-A).

    Execution provenance, not a logical role: the exact values that followed ``--export-tabs``,
    ``--bulk-export`` and ``--save-report``. Nothing here trims, folds or interprets them.
    """

    export_tabs: Optional[str] = None
    bulk_export: Optional[str] = None
    save_report: Optional[str] = None

    def __post_init__(self):
        values = (self.export_tabs, self.bulk_export, self.save_report)
        if not all(_valid_request_value(value) for value in values) or all(value is None for value in values):
            raise ManifestError()

    def as_json(self) -> dict:
        return {"export_tabs": self.export_tabs, "bulk_export": self.bulk_export, "save_report": self.save_report}


def _check_version(schema_version, request, source) -> None:
    """v1 carries no request; v2 and v3 carry exactly one ExportRequest; nothing else is a schema.

    A source digest is present exactly in v3, so a v1 / v2 source never carries one and a v3 source is always a
    ``crawl_file`` (the source model refuses a ``database_crawl`` digest, S-D4).
    """
    if type(schema_version) is not int or schema_version not in SUPPORTED_SCHEMA_VERSIONS:
        raise ManifestError()
    if type(request) is not (type(None) if schema_version == LEGACY_SCHEMA_VERSION else ExportRequest):
        raise ManifestError()
    if (schema_version == SOURCE_BOUND_SCHEMA_VERSION) != (source.sha256 is not None):
        raise ManifestError()


def _check_artifacts(artifacts) -> None:
    if type(artifacts) is not tuple or not 1 <= len(artifacts) <= MAX_ARTIFACTS:
        raise ManifestError()
    if any(type(item) is not ExportArtifact for item in artifacts):
        raise ManifestError()
    locators = [item.locator for item in artifacts]
    if any(a >= b for a, b in zip(locators, locators[1:])):  # strictly ascending => unique
        raise ManifestError()
    if len({locator.casefold() for locator in locators}) != len(locators):
        raise ManifestError()


@dataclass(frozen=True)
class ExportManifest:
    """A validated, immutable manifest observation (the store layer's input).

    ``schema_version`` is the version the manifest was read (or built) as, never inferred; the two
    trailing fields default to v1 so the 19E3 positional form stays a v1 manifest. A v3 manifest is
    a v2 manifest whose ``crawl_file`` source carries ``sha256``.
    """

    export_id: str
    created: float
    source: ExportSource
    artifacts: tuple
    manifest_sha256: str
    schema_version: int = LEGACY_SCHEMA_VERSION
    request: Optional[ExportRequest] = None

    def __post_init__(self):
        if type(self.export_id) is not str or _EXPORT_ID.fullmatch(self.export_id) is None:
            raise ManifestError()
        if not _valid_created(self.created):
            raise ManifestError()
        if type(self.source) is not ExportSource:
            raise ManifestError()
        _check_artifacts(self.artifacts)
        if type(self.manifest_sha256) is not str or _SHA256.fullmatch(self.manifest_sha256) is None:
            raise ManifestError()
        _check_version(self.schema_version, self.request, self.source)


def canonical_manifest_bytes(
    export_id,
    created,
    source: ExportSource,
    artifacts: Iterable[ExportArtifact],
    *,
    schema_version: int = LEGACY_SCHEMA_VERSION,
    request: Optional[ExportRequest] = None,
) -> bytes:
    """The canonical serialisation of ONE schema version: sorted keys, compact, UTF-8, no BOM, no newline.

    The default is v1, byte-identical to the 19E3 contract whatever ``SCHEMA_VERSION`` is; v2 is only
    produced when asked for explicitly, together with its ``ExportRequest``, and v3 only with an
    ``ExportRequest`` and a digest-bearing ``crawl_file`` source, whose digest these bytes (and therefore
    ``manifest_sha256``) cover.
    """
    try:
        ordered = tuple(sorted(artifacts, key=lambda item: item.locator))
    except (AttributeError, TypeError):
        raise ManifestError() from None
    ExportManifest(export_id, created, source, ordered, "0" * 64, schema_version, request)  # validates every field
    document = {
        "schema_version": schema_version,
        "export_id": export_id,
        "created": created,
        "source": source.as_json(),
        "artifacts": [item.as_json() for item in ordered],
    }
    if request is not None:
        document["request"] = request.as_json()
    text = json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    data = text.encode("utf-8")  # strict: a lone surrogate raises UnicodeEncodeError
    if len(data) > MAX_MANIFEST_BYTES:
        raise ManifestError()
    return data


# --- reader --------------------------------------------------------------------------------


def _reject_duplicate_keys(pairs):
    keys = [key for key, _ in pairs]
    if len(keys) != len(set(keys)):
        raise ValueError("duplicate key")
    return dict(pairs)


def _reject_constant(_name):
    raise ValueError("non-finite number")


def _parse_source(raw) -> ExportSource:
    if type(raw) is not dict:
        raise ManifestError()
    kind = raw.get("kind")
    if kind == "crawl_file" and set(raw) == {"kind", "locator"}:
        return ExportSource("crawl_file", locator=raw["locator"])
    # The v3 shape (the version check decides where it may appear). A present digest must be a string: an
    # explicit null is malformed, never read as "absent".
    if kind == "crawl_file" and set(raw) == {"kind", "locator", "sha256"} and type(raw["sha256"]) is str:
        return ExportSource("crawl_file", locator=raw["locator"], sha256=raw["sha256"])
    if kind == "database_crawl" and set(raw) == {"kind", "database_id"}:
        return ExportSource("database_crawl", database_id=raw["database_id"])
    raise ManifestError()


def _parse_artifact(raw) -> ExportArtifact:
    if type(raw) is not dict or set(raw) != _ARTIFACT_KEYS:
        raise ManifestError()
    return ExportArtifact(raw["locator"], raw["size_bytes"], raw["sha256"])


def _parse_request(raw) -> ExportRequest:
    if type(raw) is not dict or set(raw) != _REQUEST_KEYS:
        raise ManifestError()
    return ExportRequest(raw["export_tabs"], raw["bulk_export"], raw["save_report"])


def parse_manifest(data: bytes) -> ExportManifest:
    """Validate manifest bytes. Hostile JSON is rejected, never normalised.

    The version read selects the exact key set, and the document must re-serialise byte-identically
    AS THAT VERSION: a v1 manifest stays v1 (and may not carry ``request``), a v2 one must carry it, and
    a v3 one must carry it plus a ``crawl_file`` source digest that v1 / v2 may never carry.
    """
    if type(data) is not bytes or len(data) > MAX_MANIFEST_BYTES or data.startswith(_BOM):
        raise ManifestError()
    try:
        text = data.decode("utf-8")
        document = json.loads(text, object_pairs_hook=_reject_duplicate_keys, parse_constant=_reject_constant)
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise ManifestError() from None
    if type(document) is not dict:
        raise ManifestError()
    version = document.get("schema_version")
    if type(version) is int and version not in SUPPORTED_SCHEMA_VERSIONS:
        raise ManifestError("unsupported_schema")
    if type(version) is not int or set(document) != _TOP_KEYS[version]:
        raise ManifestError()
    raw_artifacts = document["artifacts"]
    if type(raw_artifacts) is not list:
        raise ManifestError()
    manifest = ExportManifest(
        export_id=document["export_id"],
        created=document["created"],
        source=_parse_source(document["source"]),
        artifacts=tuple(_parse_artifact(item) for item in raw_artifacts),
        manifest_sha256=hashlib.sha256(data).hexdigest(),
        schema_version=version,
        request=None if version == LEGACY_SCHEMA_VERSION else _parse_request(document["request"]),
    )
    # Non-canonical spelling (key order, whitespace, escapes, number forms) is rejected too, always
    # against the canonical bytes of the SAME version that was read.
    canonical = canonical_manifest_bytes(
        manifest.export_id, manifest.created, manifest.source, manifest.artifacts,
        schema_version=manifest.schema_version, request=manifest.request,
    )
    if canonical != data:
        raise ManifestError()
    return manifest


def read_manifest(export_dir) -> ExportManifest:
    """Bounded read + validation of ``<export_dir>/.export-manifest.json`` (read-only)."""
    path = Path(export_dir) / MANIFEST_NAME
    try:
        if is_link(path):
            raise ManifestError("manifest_link")
        fd = _open_readonly(path)
    except FileNotFoundError:
        raise ManifestError("manifest_missing") from None
    except OSError:
        raise ManifestError() from None
    try:
        # POSIX lets os.open succeed on a directory, so the type is checked on the descriptor first.
        st = _fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > MAX_MANIFEST_BYTES:
            raise ManifestError()
        handle = os.fdopen(fd, "rb")
    except ManifestError:
        os.close(fd)
        raise
    except OSError:
        os.close(fd)
        raise ManifestError() from None
    with handle:
        try:
            data = handle.read(MAX_MANIFEST_BYTES + 1)
        except OSError:
            raise ManifestError() from None
    return parse_manifest(data)


# --- source identity -----------------------------------------------------------------------


def derive_source(load_value, crawl_root) -> Optional[ExportSource]:
    """Source identity from the already validated export load value; None publishes nothing.

    A canonical lowercase UUID is a Screaming Frog database crawl. An absolute path safely
    contained beneath ``crawl_root`` is a saved crawl file, kept only as a relative POSIX
    locator (the absolute host path is never persisted). Nothing else is accepted: no label,
    origin, timestamp, crawl id or free text is consulted.
    """
    if type(load_value) is not str:
        return None
    if is_canonical_database_id(load_value):
        return ExportSource("database_crawl", database_id=load_value)
    try:
        path = Path(load_value)
        if not path.is_absolute():
            return None
        relative = path.resolve().relative_to(Path(crawl_root).resolve())
        return ExportSource("crawl_file", locator=source_locator_from_parts(relative.parts))
    except (ValueError, OSError, RuntimeError, ManifestError):  # RuntimeError: symlink loop on old Pythons
        return None


def export_request_from_argv(argv) -> Optional[ExportRequest]:
    """The export operations an EXECUTED Screaming Frog argv requested, exactly as executed.

    Only the value directly following ``--export-tabs``, ``--bulk-export`` or ``--save-report`` is
    read; nothing is trimmed, folded or interpreted. None whenever the argv cannot be read safely
    and unambiguously: not a list/tuple of str, an option repeated, an option without a value or
    followed by another option, a value the request model refuses, or no export operation at all.
    """
    if type(argv) not in (list, tuple) or any(type(item) is not str for item in argv):
        return None
    values = {}
    for option, field in _REQUEST_OPTIONS:
        positions = [index for index, item in enumerate(argv) if item == option]
        if not positions:
            continue
        if len(positions) > 1 or positions[0] + 1 >= len(argv) or argv[positions[0] + 1].startswith("-"):
            return None
        values[field] = argv[positions[0] + 1]
    try:
        return ExportRequest(**values)  # no operation at all is refused by the model
    except ManifestError:
        return None


# --- safe CSV predicate (shared with the future server.py resolver hunk) --------------------


def _no_links_below(base: Path, parts: Sequence[str]) -> bool:
    current = base
    for part in parts:
        current = current / part
        if is_link(current):
            return False
    return True


def is_safe_export_csv(path, export_dir) -> bool:
    """True only for a regular, non-link, lowercase ``.csv`` file inside ``export_dir``.

    Rejects the manifest and its temporary files, JSON, logs and other metadata, directories,
    symlinks and reparse-backed objects (also as a parent component), uppercase extensions
    and anything outside the export directory.

    It also enforces the shared artifact-locator contract: the path relative to ``export_dir``
    must be a valid ``ExportArtifact.locator`` (depth, component and total length, no colon,
    no control or non-printable character, no trailing dot or space, ...). It is therefore
    never True for a path that ``validate_artifact_locator`` rejects; it may only be
    stricter, because of the link and file-type checks.
    """
    try:
        path, export_dir = Path(path), Path(export_dir)
        name = path.name
        if not name.endswith(".csv") or name.startswith(TEMP_MANIFEST_PREFIX):
            return False
        parts = path.relative_to(export_dir).parts
        if not parts or any(part in ("", ".", "..") for part in parts):
            return False
        artifact_locator_from_parts(parts)  # the SAME rules a manifest artifact must satisfy
        if is_link(export_dir) or not _no_links_below(export_dir, parts):
            return False
        if not path_is_contained(path, export_dir):
            return False
        return stat.S_ISREG(_lstat(path).st_mode)
    except (ValueError, OSError, ManifestError):
        return False


# --- directory pinning, enumeration, hashing -----------------------------------------------


def _pin_directory(path) -> tuple:
    st = _lstat(path)
    if _is_link_stat(st) or not stat.S_ISDIR(st.st_mode):
        raise _Abort("directory_unsafe")
    return _identity(st)


def _revalidate_directory(path, pinned: tuple) -> None:
    """Re-lstat the export directory and require the very same object (fresh, every time)."""
    if _pin_directory(path) != pinned:
        raise _Abort("directory_replaced")


def _check_no_links(base: Path, parts: Sequence[str]) -> None:
    if not _no_links_below(base, parts):
        raise _Abort("link_entry")


@dataclass(frozen=True)
class _Record:
    locator: str
    parts: tuple
    size: int
    sha256: str
    identity: tuple
    mtime_ns: int
    data: Optional[bytes] = None


def _enumerate_csv_artifacts(export_dir: Path) -> list:
    """Lowercase ``.csv`` regular files only; any link/reparse entry fails the whole manifest."""
    found, seen = [], 0
    stack = [(export_dir, ())]
    while stack:
        directory, parts = stack.pop()
        with os.scandir(directory) as entries:
            names = sorted(entry.name for entry in entries)
        for name in names:
            seen += 1
            if seen > MAX_ENUMERATED_ENTRIES:
                raise _Abort("enumeration_limit")
            child_parts = parts + (name,)
            child = directory / name
            st = _lstat(child)
            if _is_link_stat(st):
                raise _Abort("link_entry")
            if stat.S_ISDIR(st.st_mode):
                if len(child_parts) >= MAX_LOCATOR_DEPTH:  # anything below would exceed the depth bound
                    raise _Abort("enumeration_limit")
                stack.append((child, child_parts))
                continue
            if not name.lower().endswith(".csv"):
                continue  # not an artifact (manifest, temp file, log, metadata, ...)
            if not name.endswith(".csv") or not stat.S_ISREG(st.st_mode):
                raise _Abort("unsafe_artifact")
            found.append((artifact_locator_from_parts(child_parts), child_parts))
            if len(found) > MAX_ARTIFACTS:
                raise _Abort("artifact_count")
    return sorted(found)


def _hash_artifact(export_dir: Path, locator: str, parts: tuple, *, collect_max: Optional[int] = None) -> _Record:
    """Hash one artifact under the full link/identity discipline.

    ``collect_max`` (19F-1, read path only): also return the very bytes that were hashed, refusing
    (``too_large``) before opening or while streaming when they exceed the cap. ``None`` keeps the
    publication behaviour exactly: hash only, no byte retention.
    """
    path = export_dir.joinpath(*parts)
    _check_no_links(export_dir, parts)                           # 1-2 locator/path/parents, link checks
    pre = _lstat(path)                                           # 3
    if _is_link_stat(pre) or not stat.S_ISREG(pre.st_mode):
        raise _Abort("unsafe_artifact")
    if collect_max is not None and pre.st_size > collect_max:
        raise _Abort("too_large")
    expected = _identity(pre)
    fd = _open_readonly(path)                                    # 4
    try:
        first = _fstat(fd)                                       # 5
        if not stat.S_ISREG(first.st_mode) or _identity(first) != expected:   # 6
            raise _Abort("artifact_replaced")
        digest = hashlib.sha256()
        counted = 0
        chunks = []
        while True:                                              # 7-8 bounded streaming, counted
            chunk = os.read(fd, HASH_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
            counted += len(chunk)
            if collect_max is not None:
                if counted > collect_max:
                    raise _Abort("too_large")
                chunks.append(chunk)
        hexdigest = digest.hexdigest()
        second = _fstat(fd)                                      # 9
    finally:
        os.close(fd)
    stable = (expected, first.st_size, first.st_mtime_ns)
    if (_identity(second), second.st_size, second.st_mtime_ns) != stable:   # 10
        raise _Abort("artifact_unstable")
    if counted != second.st_size:                                # 11
        raise _Abort("artifact_unstable")
    after = _lstat(path)                                         # 12
    if _is_link_stat(after) or not stat.S_ISREG(after.st_mode):
        raise _Abort("artifact_replaced")
    if (_identity(after), after.st_size, after.st_mtime_ns) != stable:      # 13
        raise _Abort("artifact_replaced")
    _check_no_links(export_dir, parts)                           # 14
    data = b"".join(chunks) if collect_max is not None else None
    return _Record(locator, parts, counted, hexdigest, expected, first.st_mtime_ns, data)


def _revalidate_artifacts(export_dir: Path, records: Sequence[_Record]) -> None:
    for record in records:
        _check_no_links(export_dir, record.parts)
        st = _lstat(export_dir.joinpath(*record.parts))
        if _is_link_stat(st) or not stat.S_ISREG(st.st_mode):
            raise _Abort("artifact_changed")
        if (_identity(st), st.st_size, st.st_mtime_ns) != (record.identity, record.size, record.mtime_ns):
            raise _Abort("artifact_changed")


# --- create-once publication ---------------------------------------------------------------


def _log_not_published(reason: str) -> None:
    logger.debug("export manifest not published: %s", reason)  # fixed token, never a path


def _link_final(temp: str, final: Path, export_dir: Path, pinned: tuple) -> bool:
    deadline = time.monotonic() + LINK_RETRY_SECONDS
    while True:
        # Fresh on EVERY attempt: a check made before an earlier failed attempt is never reused.
        _revalidate_directory(export_dir, pinned)
        try:
            _link(temp, final)
            return True
        except FileExistsError:
            _log_not_published("manifest_exists")  # someone else won; theirs is left untouched
            return False
        except PermissionError:
            if time.monotonic() >= deadline:
                raise _Abort("link_permission") from None
            time.sleep(LINK_RETRY_POLL_SECONDS)
        except (OSError, NotImplementedError):
            raise _Abort("link_failed") from None


def _publish(export_dir: Path, export_id, created, load_value, crawl_root: Path, export_root: Path,
             request: Optional[ExportRequest], source: Optional[ExportSource]) -> bool:
    if type(export_id) is not str or _EXPORT_ID.fullmatch(export_id) is None or export_dir.name != export_id:
        raise _Abort("export_id")
    if not _valid_created(created):
        raise _Abort("created")
    if request is not None and type(request) is not ExportRequest:
        raise _Abort("request")  # before any hashing: only an explicit ExportRequest makes a v2 manifest
    if source is not None and (type(source) is not ExportSource or source.sha256 is None or request is None):
        raise _Abort("source")  # before any hashing: an explicit source is only ever a v3 bound source (S-D18)
    pinned = _pin_directory(export_dir)  # actual directory, not a link, reliable identity
    if export_dir.resolve().parent != export_root.resolve():
        raise _Abort("outside_export_root")
    final = export_dir / MANIFEST_NAME
    if os.path.lexists(final):  # existence test only: never read, never overwritten
        _log_not_published("manifest_exists")
        return False
    if source is None:  # the v1 / v2 derivation, unchanged; an explicit source never consults load_value
        source = derive_source(load_value, crawl_root)
        if source is None:
            raise _Abort("source_invalid")

    _revalidate_directory(export_dir, pinned)
    candidates = _enumerate_csv_artifacts(export_dir)
    if not 1 <= len(candidates) <= MAX_ARTIFACTS:
        raise _Abort("artifact_count")
    records = [_hash_artifact(export_dir, locator, parts) for locator, parts in candidates]
    artifacts = [ExportArtifact(record.locator, record.size, record.sha256) for record in records]
    if source.sha256 is not None:
        schema_version = SOURCE_BOUND_SCHEMA_VERSION
    else:
        schema_version = LEGACY_SCHEMA_VERSION if request is None else SCHEMA_VERSION
    data = canonical_manifest_bytes(export_id, created, source, artifacts, schema_version=schema_version, request=request)

    # Two separate barriers by design: D is re-pinned BEFORE the artifacts are re-verified (P5), so the
    # artifact check can never run against a replaced directory, and again BEFORE the temp file is
    # created (P6). A further one precedes every link attempt (P7, in _link_final).
    _revalidate_directory(export_dir, pinned)  # P5
    _revalidate_artifacts(export_dir, records)
    _revalidate_directory(export_dir, pinned)  # P6
    temp = None
    try:
        fd, temp = tempfile.mkstemp(dir=export_dir, prefix=TEMP_MANIFEST_PREFIX, suffix=TEMP_MANIFEST_SUFFIX)
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        return _link_final(temp, final, export_dir, pinned)
    finally:
        if temp is not None:
            try:
                os.unlink(temp)
            except OSError:
                pass


def publish_export_manifest(export_dir, export_id, created, load_value, crawl_root, export_root,
                            *, request: Optional[ExportRequest] = None,
                            source: Optional[ExportSource] = None) -> bool:
    """Create-once publication of ``<export_dir>/.export-manifest.json``.

    True only when the hard link succeeded, i.e. this caller is the unique winner. Every
    other outcome (a manifest already exists, any unsafe or changed condition, a filesystem
    without identity or hard links) publishes nothing and returns False. The caller decides
    whether a False matters; it never turns a successful export into a failure.

    Without ``request`` the manifest is v1, exactly as in 19E3. An explicit ``ExportRequest``
    publishes v2; that must not happen while a pre-19G2-A scanner can read the export root.

    Phase 19I2-S S-D18: an explicit ``source`` is the producer's frozen LOGICAL ``crawl_file`` source
    carrying its staged-input digest. It is published as given, as v3 (``request`` is then required),
    and ``load_value`` is never consulted, so a physical staged path can never become the locator. Any
    other ``source`` (no digest, no request, another type) publishes nothing. No producer passes it in
    S1, and v3 must not be emitted while a pre-S1 reader can read the export root (S-D6, S-D28).
    """
    try:
        return _publish(Path(export_dir), export_id, created, load_value, Path(crawl_root), Path(export_root),
                        request, source)
    except _Abort as exc:
        _log_not_published(exc.reason)
    except ManifestError as exc:
        _log_not_published(exc.reason)
    except (OSError, UnicodeError, ValueError):
        _log_not_published("io_error")
    return False


# --- bounded scanner (read-only) -----------------------------------------------------------


@dataclass(frozen=True)
class ScannedExport:
    """One manifest-bearing candidate directory, ready for the store layer.

    Exactly one of ``manifest`` / ``skip_reason`` is set. ``artifacts_verified`` is only
    meaningful for a manifest and is consumed by the store for a not-yet-captured export.
    """

    export_id: str
    manifest: Optional[ExportManifest]
    skip_reason: Optional[str]
    artifacts_verified: bool


def verify_artifacts(export_dir, manifest: ExportManifest) -> bool:
    """Each listed artifact currently exists as a regular non-link file of the recorded size.

    No hashing, no writes: a cheap shape/size check only.
    """
    export_dir = Path(export_dir)
    try:
        for artifact in manifest.artifacts:
            parts = artifact.locator.split("/")
            if not _no_links_below(export_dir, parts):
                return False
            st = _lstat(export_dir.joinpath(*parts))
            if _is_link_stat(st) or not stat.S_ISREG(st.st_mode) or st.st_size != artifact.size_bytes:
                return False
    except OSError:
        return False
    return True


class ArtifactDigestError(Exception):
    """A recorded artifact failed byte-level verification. ``reason`` is a fixed token, never a path."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def verify_artifact_digest(export_dir, artifact: ExportArtifact, max_bytes: int) -> bytes:
    """The artifact's bytes, only if they match the recorded size AND SHA-256 (Phase 19F-1).

    Unlike ``verify_artifacts`` this reads the file: link/reparse entries are rejected, the open file
    is pinned by identity before and after a bounded streaming read, and the returned bytes are the
    very bytes that were hashed (no second read). ``max_bytes`` is a hard cap, enforced before the
    file is opened and again while streaming; it must be a plain non-negative ``int`` (``bool``,
    ``float``, ``None`` and negatives are ``invalid_limit``, never a raw ``TypeError``).
    """
    if type(artifact) is not ExportArtifact:
        raise ArtifactDigestError("unsafe_artifact")
    if type(max_bytes) is not int or max_bytes < 0:
        raise ArtifactDigestError("invalid_limit")
    parts = tuple(artifact.locator.split("/"))
    try:
        record = _hash_artifact(Path(export_dir), artifact.locator, parts, collect_max=max_bytes)
    except _Abort as exc:
        raise ArtifactDigestError(exc.reason) from None
    except FileNotFoundError:
        raise ArtifactDigestError("missing") from None
    except OSError:
        raise ArtifactDigestError("unreadable") from None
    if record.size != artifact.size_bytes:
        raise ArtifactDigestError("size_mismatch")
    if record.sha256 != artifact.sha256:
        raise ArtifactDigestError("digest_mismatch")
    return record.data


_EXPIRED = ("expired", None, None)
_TAMPERED = ("tampered", None, None)


def verify_recorded_export(export_root, export_id, manifest_sha256, recorded_artifacts) -> tuple:
    """Bind a durable export record to the export on disk (Phase 19G2-A; the 19F-1 trust prefix).

    Returns ``("verified", export_dir, manifest)``, ``("expired", None, None)`` or
    ``("tampered", None, None)``. Database metadata is never file authority: the id must be canonical
    before anything is touched, the directory is ONLY ``export_root / export_id`` and may not be a
    link/reparse point, and the canonical manifest must carry that id, the recorded manifest SHA-256 and
    exactly the recorded ``(locator, size_bytes, sha256)`` inventory. A missing directory or manifest is
    ``expired``; anything else that disagrees is ``tampered``. No artifact byte is read here (callers use
    ``verify_artifact_digest``); an unexpected ``OSError`` propagates.

    MVP-3: ``export_root`` may be a tuple of roots (the durable archive, then the TTL temp root). Each is
    bound with the same rules; only an ``expired`` (absent) export falls through to the next root, so a
    tampered archived copy is never masked by the temporary one.
    """
    if type(export_root) is tuple:
        outcome = _EXPIRED
        for root in export_root:
            outcome = verify_recorded_export(root, export_id, manifest_sha256, recorded_artifacts)
            if outcome[0] != "expired":
                break
        return outcome
    if type(export_id) is not str or _EXPORT_ID.fullmatch(export_id) is None:
        return _TAMPERED
    export_dir = Path(export_root) / export_id
    if is_link(export_dir):
        return _TAMPERED
    if not os.path.lexists(export_dir):
        return _EXPIRED
    if not export_dir.is_dir():
        return _TAMPERED
    try:
        manifest = read_manifest(export_dir)
    except ManifestError as exc:
        return _EXPIRED if exc.reason == "manifest_missing" else _TAMPERED
    if manifest.export_id != export_id or manifest.manifest_sha256 != manifest_sha256:
        return _TAMPERED
    recorded = {(a.locator, a.size_bytes, a.sha256) for a in recorded_artifacts}
    if recorded != {(a.locator, a.size_bytes, a.sha256) for a in manifest.artifacts}:
        return _TAMPERED
    return "verified", export_dir, manifest


def _candidate_names(export_root: Path) -> list:
    """Candidate names, listed under two hard caps BEFORE anything is processed."""
    names, seen = [], 0
    try:
        with os.scandir(export_root) as entries:
            for entry in entries:
                seen += 1
                if seen > MAX_SCAN_ENTRIES:
                    raise ExportScanLimitExceeded()
                if _EXPORT_ID.fullmatch(entry.name):
                    names.append(entry.name)
                    if len(names) > MAX_SCAN_CANDIDATES:
                        raise ExportScanLimitExceeded()
    except FileNotFoundError:
        return []
    except ExportScanError:
        raise
    except OSError:
        raise ExportScanError("export root unreadable") from None
    return sorted(names)


def scan_export_root(export_root) -> tuple:
    """Manifest-bearing candidates under the export root, in sorted ``export_id`` order.

    Read-only: nothing is hashed, written or deleted. Candidates are real directories named
    ``export-[0-9a-f]{8}``; everything else (``compare-*``, ``crawl-*-logs``, links, files) is
    ignored. A directory without a manifest is not observed; a link/reparse manifest is
    observed as ``manifest_link``. Exceeding either hard cap raises ``ExportScanLimitExceeded``
    BEFORE any manifest is read: no partial result, no silent truncation.
    """
    export_root = Path(export_root)
    observed = []
    for name in _candidate_names(export_root):
        directory = export_root / name
        try:
            st = _lstat(directory)
        except OSError:
            continue
        if _is_link_stat(st) or not stat.S_ISDIR(st.st_mode):
            continue
        try:
            manifest = read_manifest(directory)
            if manifest.export_id != name:
                raise ManifestError()
        except ManifestError as exc:
            if exc.reason == "manifest_missing":
                continue
            observed.append(ScannedExport(name, None, exc.reason, False))
            continue
        observed.append(ScannedExport(name, manifest, None, verify_artifacts(directory, manifest)))
    return tuple(observed)


__all__ = [
    "ArtifactDigestError",
    "DEFAULT_EXPORT_ROOT",
    "ExportArtifact",
    "ExportManifest",
    "ExportRequest",
    "ExportScanError",
    "ExportScanLimitExceeded",
    "ExportSource",
    "MANIFEST_NAME",
    "ManifestError",
    "ScannedExport",
    "artifact_locator_from_parts",
    "canonical_manifest_bytes",
    "derive_source",
    "export_request_from_argv",
    "is_canonical_database_id",
    "is_link",
    "is_safe_export_csv",
    "locator_from_parts",
    "parse_manifest",
    "publish_export_manifest",
    "read_manifest",
    "scan_export_root",
    "source_locator_from_parts",
    "validate_artifact_locator",
    "validate_source_locator",
    "verify_artifact_digest",
    "verify_artifacts",
    "verify_recorded_export",
]
