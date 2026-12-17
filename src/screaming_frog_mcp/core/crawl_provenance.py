"""Shared, stdlib-only crawl provenance core and historical scanner (Phase 19E4-A).

Owns the trusted, root-aware reading of a crawl provenance sidecar and the bounded scan that turns
saved crawl folders into TRUSTED SOURCE OBSERVATIONS. It has no database, MCP, store, Hub or
``server.py`` dependency, reads no environment variable and never calls ``Path.home()``: the
authoritative crawl root is always passed in.

Boundary. This module stops at ``crawl_jobs.valid_job_record``. It creates no database
representation: no ``PreparedObservation``, no ``timestamp_utc`` value, no ``saved_crawl_root_key``
and no canonical database locator. A later slice hands ``HistoricalObservation.record`` and the
authoritative root to the existing store mapping.

What this does NOT claim. A sidecar is validated LOCAL provenance: it is not signed and anyone with
write access to the crawl root can author one. Hostile concurrent mutation of the crawl tree is not
made impossible: the link checks, the ``lstat`` and the open are separate operations, so a same-user
process could still race a directory swap between them. The open uses ``O_NOFOLLOW`` where the
platform has it and compares the opened file's identity with the ``lstat`` taken just before.
"""

from __future__ import annotations

import errno
import json
import math
import os
import re
import stat
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Mapping, Optional
from urllib.parse import urlparse

from .crawl_inventory import CRAWL_FILE_EXTENSIONS
from .crawl_jobs import (
    CRAWL_ID_PATTERN,
    MAX_INPUT_LENGTH,
    _crawl_folder_prefix,
    _url_origin,
    valid_job_record,
)
from .export_manifest import _is_link_stat, is_link

CRAWL_PROVENANCE_FILE = ".sf-mcp-provenance.json"
CRAWL_PROVENANCE_SCHEMA_VERSION = 1
MAX_CRAWL_PROVENANCE_BYTES = 16 * 1024
KNOWN_INTEGRATIONS = ("ga4", "search_console")

# Four HARD scan-wide limits. Exceeding any one raises CrawlScanLimitExceeded: no partial result.
MAX_HISTORY_ROOT_ENTRIES = 50_000
MAX_HISTORY_FOLDERS = 10_000
MAX_FOLDER_ENTRIES = 1_000
MAX_TOTAL_CANDIDATE_CHILD_ENTRIES = 100_000

MAX_VERSION_LENGTH = 64
_CANDIDATE_FOLDER = re.compile(r"[A-Za-z0-9_-]+__crawl-[0-9a-f]{8}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_GIT_REVISION = re.compile(r"[0-9a-f]{40}")
_FINAL_STATES = ("completed", "failed", "cancelled")
_CONFIG_KINDS = ("explicit_file", "user_settings", "implicit_defaults")
_SOURCE_STATES = ("clean", "modified", "unavailable")
_OPTIONAL_EVIDENCE = ("start_target_is_origin_root", "config_bound_to_launch", "saved_crawl_sha256")
_ABSENT = object()

# Fixed, safe provenance reasons (never a path, a value or raw exception text).
NO_SIDECAR = "no_sidecar"
SIDECAR_LINK = "sidecar_link"
SIDECAR_UNREADABLE = "sidecar_unreadable"
SIDECAR_TOO_LARGE = "sidecar_too_large"
SIDECAR_INVALID = "sidecar_invalid"
SIDECAR_UNSUPPORTED_SCHEMA = "sidecar_unsupported_schema"
NAME_MISMATCH = "name_mismatch"
ROOT_MISMATCH = "root_mismatch"

# The ONLY reasons a HistoryScan may count as unbackfillable (core discovery/evidence failures).
# Reasons raised while the store converts an observation belong to the later store slice and are
# never produced here.
FOLDER_MISMATCH = "folder_mismatch"
AMBIGUOUS_FOLDER = "ambiguous_folder"
FUTURE_TIMESTAMP = "future_timestamp"
RECORD_INVALID = "record_invalid"
CORE_UNBACKFILLABLE_REASONS = (
    NO_SIDECAR, SIDECAR_LINK, SIDECAR_UNREADABLE, SIDECAR_TOO_LARGE, SIDECAR_INVALID,
    SIDECAR_UNSUPPORTED_SCHEMA, NAME_MISMATCH, FOLDER_MISMATCH, AMBIGUOUS_FOLDER,
    FUTURE_TIMESTAMP, RECORD_INVALID,
)
IGNORED_NON_CANDIDATE = "non_candidate"
IGNORED_NO_CRAWL_FILE = "no_crawl_file"


class ProvenanceError(Exception):
    """A sidecar cannot be trusted. ``reason`` is a fixed safe token; nothing else is carried."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason

    def __str__(self) -> str:
        return self.reason


class CrawlScanError(Exception):
    """The historical scan cannot run safely. The message is fixed project-authored text."""


class CrawlScanLimitExceeded(CrawlScanError):
    """One of the four hard scan limits was exceeded. Raised; never a counter reason."""

    def __init__(self):
        super().__init__("crawl history scan limit exceeded")


_SCAN_ERROR_ROOT = "crawl root is not usable for a history scan"
_SCAN_ERROR_LISTING = "a crawl folder could not be listed"
_SCAN_ERROR_BOUNDARY = "a crawl folder failed the root boundary check"


# --- platform seams (thin on purpose: tests observe or perturb them) -------------------------


def _lstat(path):
    return os.lstat(path)


def _fstat(fd):
    return os.fstat(fd)


def _open_readonly(path) -> int:
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    return os.open(path, flags)


def _scandir(path):
    return os.scandir(path)


# --- model -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class CrawlProvenance:
    """The allowlisted, validated provenance document. Unknown keys never survive."""

    schema_version: int
    crawl_id: str
    origin: str
    started: float
    finished: float
    state: str
    config_kind: str
    config_sha256: Optional[str]
    mcp_package_version: str
    mcp_source_revision: str
    mcp_source_state: str
    sf_version: str
    saved_crawl_file: str
    integrations: Optional[tuple]  # None: absent (unknown); (): present and empty
    # Optional INTERNAL evidence (Phase 19I2-A); None means absent, never "false" or "unknown".
    start_target_is_origin_root: Optional[bool] = None
    config_bound_to_launch: Optional[bool] = None
    saved_crawl_sha256: Optional[str] = None

    def as_document(self) -> dict:
        """A NEW plain dict holding only the allowlisted keys."""
        doc = {
            "schema_version": self.schema_version,
            "crawl_id": self.crawl_id,
            "origin": self.origin,
            "started": self.started,
            "finished": self.finished,
            "state": self.state,
            "config_kind": self.config_kind,
            "config_sha256": self.config_sha256,
            "mcp_package_version": self.mcp_package_version,
            "mcp_source_revision": self.mcp_source_revision,
            "mcp_source_state": self.mcp_source_state,
            "sf_version": self.sf_version,
            "saved_crawl_file": self.saved_crawl_file,
        }
        if self.integrations is not None:
            doc["integrations"] = list(self.integrations)
        for key in _OPTIONAL_EVIDENCE:
            if getattr(self, key) is not None:
                doc[key] = getattr(self, key)
        return doc


def _freeze(value):
    """A defensive, immutable deep copy: mappings become read-only proxies over FRESH dicts and
    lists become tuples, so no caller-owned mutable object is ever retained."""
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


@dataclass(frozen=True)
class HistoricalObservation:
    """SOURCE evidence for one crawl folder; no database representation of any kind.

    Immutable by CONTENT: ``record`` (the validated jobs-shaped record) and ``provenance`` (the
    allowlisted document, ``integrations`` as a tuple when present) are read-only mappings over
    private copies. A consumer that needs a plain dict makes its own (``dict(observation.record)``).
    """

    folder_name: str
    record: Mapping
    provenance: Mapping

    def __post_init__(self):
        object.__setattr__(self, "record", _freeze(self.record))
        object.__setattr__(self, "provenance", _freeze(self.provenance))


@dataclass(frozen=True)
class HistoryScan:
    """Filesystem and provenance DISCOVERY result; ``unbackfillable`` holds core reasons only."""

    available: bool
    observations: tuple
    unbackfillable: Mapping[str, int]
    ignored: Mapping[str, int]

    def __post_init__(self):
        object.__setattr__(self, "observations", tuple(self.observations))
        object.__setattr__(self, "unbackfillable", MappingProxyType(dict(sorted(self.unbackfillable.items()))))
        object.__setattr__(self, "ignored", MappingProxyType(dict(sorted(self.ignored.items()))))


# --- validation of an already parsed document ------------------------------------------------


def _require(condition, reason: str = SIDECAR_INVALID) -> None:
    if not condition:
        raise ProvenanceError(reason)


def _is_number(value) -> bool:
    return type(value) in (int, float) and math.isfinite(value)


def _is_version(value) -> bool:
    return isinstance(value, str) and len(value) <= MAX_VERSION_LENGTH and value.isprintable()


def normalize_crawl_provenance(data, crawl_name: str) -> CrawlProvenance:
    """Validate an already parsed sidecar for ``crawl_name``. No filesystem access, no clock."""
    try:
        return _normalize(data, crawl_name)
    except ProvenanceError:
        raise
    except (TypeError, ValueError, OverflowError, RecursionError):
        raise ProvenanceError(SIDECAR_INVALID) from None


def _normalize(data, crawl_name) -> CrawlProvenance:
    _require(isinstance(data, dict))
    schema = data.get("schema_version")
    _require(type(schema) is int)
    _require(schema == CRAWL_PROVENANCE_SCHEMA_VERSION, SIDECAR_UNSUPPORTED_SCHEMA)

    crawl_id = data.get("crawl_id")
    _require(isinstance(crawl_id, str) and CRAWL_ID_PATTERN.fullmatch(crawl_id) is not None)

    origin = data.get("origin")
    _require(isinstance(origin, str) and 0 < len(origin) <= MAX_INPUT_LENGTH)
    parsed = urlparse(origin)
    _require(parsed.scheme in ("http", "https") and bool(parsed.hostname) and _url_origin(origin) == origin)

    started, finished = data.get("started"), data.get("finished")
    _require(_is_number(started) and started > 0)
    _require(_is_number(finished) and finished >= started)

    state = data.get("state")
    _require(isinstance(state, str) and state in _FINAL_STATES)
    config_kind = data.get("config_kind")
    _require(isinstance(config_kind, str) and config_kind in _CONFIG_KINDS)
    config_sha256 = data.get("config_sha256")
    _require(config_sha256 is None or (isinstance(config_sha256, str) and _SHA256.fullmatch(config_sha256)))
    revision = data.get("mcp_source_revision")
    _require(isinstance(revision, str) and (revision == "unavailable" or _GIT_REVISION.fullmatch(revision)))
    source_state = data.get("mcp_source_state")
    _require(isinstance(source_state, str) and source_state in _SOURCE_STATES)
    package_version, sf_version = data.get("mcp_package_version"), data.get("sf_version")
    _require(_is_version(package_version) and _is_version(sf_version))

    saved = data.get("saved_crawl_file")
    _require(isinstance(saved, str))
    _require(isinstance(crawl_name, str) and saved == crawl_name, NAME_MISMATCH)

    raw_integrations = data.get("integrations", _ABSENT)
    integrations = None
    if raw_integrations is not _ABSENT:
        _require(isinstance(raw_integrations, list) and all(isinstance(i, str) for i in raw_integrations))
        _require(
            raw_integrations == sorted(raw_integrations)
            and len(set(raw_integrations)) == len(raw_integrations)
            and set(raw_integrations) <= set(KNOWN_INTEGRATIONS)
        )
        integrations = tuple(raw_integrations)

    # Optional internal evidence: absent stays valid; a PRESENT value must be exact (a real bool, or a
    # lowercase 64-hex digest), so 0/1, "true", None and "unavailable" are malformed, never coerced.
    evidence = {}
    for key in ("start_target_is_origin_root", "config_bound_to_launch"):
        value = data.get(key, _ABSENT)
        if value is not _ABSENT:
            _require(type(value) is bool)
            evidence[key] = value
    digest = data.get("saved_crawl_sha256", _ABSENT)
    if digest is not _ABSENT:
        _require(isinstance(digest, str) and _SHA256.fullmatch(digest) is not None)
        evidence["saved_crawl_sha256"] = digest

    return CrawlProvenance(
        schema_version=schema, crawl_id=crawl_id, origin=origin, started=started, finished=finished,
        state=state, config_kind=config_kind, config_sha256=config_sha256,
        mcp_package_version=package_version, mcp_source_revision=revision,
        mcp_source_state=source_state, sf_version=sf_version, saved_crawl_file=saved,
        integrations=integrations, **evidence,
    )


# --- strict JSON -----------------------------------------------------------------------------


def _no_duplicate_keys(pairs):
    keys = [k for k, _ in pairs]
    if len(set(keys)) != len(keys):
        raise ValueError("duplicate key")
    return dict(pairs)


def _reject_constant(_name):
    raise ValueError("non-finite constant")


def _parse_strict(raw: bytes):
    if raw.startswith(b"\xef\xbb\xbf"):
        raise ProvenanceError(SIDECAR_INVALID)
    try:
        text = raw.decode("utf-8")
        return json.loads(text, object_pairs_hook=_no_duplicate_keys, parse_constant=_reject_constant)
    except (UnicodeError, ValueError, RecursionError):
        raise ProvenanceError(SIDECAR_INVALID) from None


# --- root-aware, link-safe filesystem reads --------------------------------------------------


def _absolute(path: Path) -> Path:
    """``path`` made absolute against the process working directory, LEXICALLY (nothing resolved)."""
    return path if path.is_absolute() else Path.cwd() / path


def _root_forms(root) -> tuple:
    """(pinned, given): the supplied root resolved ONCE at entry, and the same root made absolute
    without resolving links. A relative root is a valid authority (it is resolved here, at entry,
    against the working directory); nothing is taken from the environment.

    The root itself may be a link or contain ``..``: the configured root is the authority and only
    what is BELOW the pinned root is guarded.
    """
    if isinstance(root, str) and not root.strip():
        raise ValueError("empty root")
    given = _absolute(Path(root))
    if not given.is_absolute():
        raise ValueError("unusable root")
    return given.resolve(), given


def _pin_root(root) -> tuple:
    try:
        pinned, given = _root_forms(root)
        directory = stat.S_ISDIR(_lstat(pinned).st_mode)
    except (OSError, TypeError, ValueError):
        raise ProvenanceError(ROOT_MISMATCH) from None
    if not directory:
        raise ProvenanceError(ROOT_MISMATCH)
    return pinned, given


def _parts_below(path: Path, bases) -> tuple:
    """(base, parts): ``path`` expressed below one base LEXICALLY, never by resolving links."""
    if ".." in path.parts:
        raise ProvenanceError(ROOT_MISMATCH)
    path = _absolute(path)
    if not path.is_absolute():
        raise ProvenanceError(ROOT_MISMATCH)
    for base in bases:
        try:
            parts = path.relative_to(base).parts
        except ValueError:
            continue
        if not parts or (os.name == "nt" and any(":" in p for p in parts)):
            raise ProvenanceError(ROOT_MISMATCH)
        return base, parts
    raise ProvenanceError(ROOT_MISMATCH)


def _require_real_directory(path: Path) -> None:
    if is_link(path):
        raise ProvenanceError(SIDECAR_LINK)
    try:
        st = _lstat(path)
    except FileNotFoundError:
        raise ProvenanceError(NO_SIDECAR) from None
    if not stat.S_ISDIR(st.st_mode):
        raise ProvenanceError(SIDECAR_UNREADABLE)


def _require_regular_file(path: Path, missing: str) -> None:
    if is_link(path):
        raise ProvenanceError(SIDECAR_LINK)
    try:
        st = _lstat(path)
    except FileNotFoundError:
        raise ProvenanceError(missing) from None
    if not stat.S_ISREG(st.st_mode) or _is_link_stat(st):
        raise ProvenanceError(SIDECAR_UNREADABLE)


def _identity(st) -> tuple:
    return (st.st_dev, st.st_ino)


def _read_bounded(path: Path) -> bytes:
    """At most MAX_CRAWL_PROVENANCE_BYTES of one regular file; never an unbounded read."""
    try:
        pre = _lstat(path)
        fd = _open_readonly(path)
    except FileNotFoundError:
        raise ProvenanceError(NO_SIDECAR) from None
    except OSError as exc:
        raise ProvenanceError(SIDECAR_LINK if exc.errno == errno.ELOOP else SIDECAR_UNREADABLE) from None
    try:
        first = _fstat(fd)
        if not stat.S_ISREG(first.st_mode) or _is_link_stat(first):
            raise ProvenanceError(SIDECAR_UNREADABLE)
        if all(_identity(pre)) and all(_identity(first)) and _identity(pre) != _identity(first):
            raise ProvenanceError(SIDECAR_UNREADABLE)
        if first.st_size > MAX_CRAWL_PROVENANCE_BYTES:
            raise ProvenanceError(SIDECAR_TOO_LARGE)
        chunks, total = [], 0
        while total <= MAX_CRAWL_PROVENANCE_BYTES:
            chunk = os.read(fd, MAX_CRAWL_PROVENANCE_BYTES + 1 - total)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        if total > MAX_CRAWL_PROVENANCE_BYTES:
            raise ProvenanceError(SIDECAR_TOO_LARGE)
        if total != first.st_size or _fstat(fd).st_size != total:
            raise ProvenanceError(SIDECAR_UNREADABLE)  # the file changed while it was read
        return b"".join(chunks)
    except OSError:
        raise ProvenanceError(SIDECAR_UNREADABLE) from None
    finally:
        os.close(fd)


def read_sidecar(root, folder, crawl_name) -> CrawlProvenance:
    """Read and validate the provenance sidecar of ``folder/crawl_name`` under the authoritative
    ``root``. The root is required; nothing is ever inferred from the environment or the path.
    """
    try:
        return _read_sidecar(root, folder, crawl_name)
    except ProvenanceError:
        raise
    except (OSError, TypeError, ValueError, RecursionError):
        raise ProvenanceError(SIDECAR_UNREADABLE) from None


def _read_sidecar(root, folder, crawl_name) -> CrawlProvenance:
    pinned, given = _pin_root(root)
    _require(
        isinstance(crawl_name, str) and crawl_name not in ("", ".", "..")
        and Path(crawl_name).name == crawl_name and "\\" not in crawl_name and "/" not in crawl_name
        and Path(crawl_name).suffix.lower() in CRAWL_FILE_EXTENSIONS,
        NAME_MISMATCH,
    )
    folder_path = Path(folder)
    base, parts = _parts_below(folder_path, (pinned, given))
    current = base
    for part in parts:  # every component from the root (exclusive) through the folder
        current = current / part
        _require_real_directory(current)
    _require_regular_file(current / crawl_name, SIDECAR_UNREADABLE)
    sidecar = current / CRAWL_PROVENANCE_FILE
    _require_regular_file(sidecar, NO_SIDECAR)
    data = _parse_strict(_read_bounded(sidecar))
    return normalize_crawl_provenance(data, crawl_name)  # no JSON-supplied path is ever followed


def read_crawl_provenance(root, crawl_path) -> Optional[dict]:
    """The display-path reader: the normalised document, or None on ANY validation failure.

    It does not apply the historical future-timestamp rule.
    """
    try:
        crawl = Path(crawl_path)
        return read_sidecar(root, crawl.parent, crawl.name).as_document()
    except (ProvenanceError, OSError, TypeError, ValueError):
        return None


# --- bounded historical scan -----------------------------------------------------------------


def _bounded_names(path: Path, limit: int) -> list:
    """Every direct entry name of ``path``, stopping at ``limit + 1`` (which raises)."""
    names = []
    try:
        with _scandir(path) as entries:
            for entry in entries:
                names.append(entry.name)
                if len(names) > limit:
                    raise CrawlScanLimitExceeded()
    except CrawlScanError:
        raise
    except OSError:
        raise CrawlScanError(_SCAN_ERROR_LISTING) from None
    return names


def _is_real_directory(path: Path) -> bool:
    try:
        return not is_link(path) and stat.S_ISDIR(_lstat(path).st_mode)
    except OSError:
        return False


def _is_eligible_crawl_file(path: Path) -> bool:
    try:
        return not is_link(path) and stat.S_ISREG(_lstat(path).st_mode)
    except OSError:
        return False


def _pin_scan_root(root) -> Optional[tuple]:
    """(pinned, given), or None when the root does not exist (a successful ``available=False``)."""
    try:
        pinned, given = _root_forms(root)
        st = _lstat(pinned)
    except FileNotFoundError:
        return None
    except (OSError, TypeError, ValueError):
        raise CrawlScanError(_SCAN_ERROR_ROOT) from None
    if not stat.S_ISDIR(st.st_mode):
        raise CrawlScanError(_SCAN_ERROR_ROOT)
    return pinned, given


def _synthesize_record(provenance: CrawlProvenance, folder_name: str, crawl_name: str) -> dict:
    return {
        "crawl_id": provenance.crawl_id,
        "url": provenance.origin,
        "label": urlparse(provenance.origin).netloc,
        "mode": "legacy_file",
        "state": provenance.state,
        "started": provenance.started,
        "finished": provenance.finished,
        "exit_code": None,
        "urls_crawled": None,
        "output_folder": folder_name,
        "saved_crawl_file": str(Path(folder_name) / crawl_name),
        "save_confirmed": False,
        "save_failed": False,
    }


def scan_historical_crawls(root, now: Optional[float] = None) -> HistoryScan:
    """Scan the DIRECT children of ``root`` for crawl folders with a valid provenance sidecar.

    The root may be relative (it is resolved once, here); it is the authority for every read.
    Read-only and non-recursive. The four scan limits are hard: exceeding any raises
    ``CrawlScanLimitExceeded`` and no partial result exists. Every limit is decided BEFORE any
    sidecar is read. A missing root is a successful ``available=False`` result.
    """
    now = time.time() if now is None else now
    pins = _pin_scan_root(root)
    if pins is None:
        return HistoryScan(False, (), {}, {})
    pinned, authority = pins  # the SAME supplied root, made absolute once, goes to every read

    ignored, unbackfillable = Counter(), Counter()
    folders = []
    for name in sorted(_bounded_names(pinned, MAX_HISTORY_ROOT_ENTRIES)):
        if _CANDIDATE_FOLDER.fullmatch(name) and _is_real_directory(pinned / name):
            folders.append(name)
            if len(folders) > MAX_HISTORY_FOLDERS:
                raise CrawlScanLimitExceeded()
        else:
            ignored[IGNORED_NON_CANDIDATE] += 1

    crawl_like, total = {}, 0
    for name in folders:  # phase 1 ends with EVERY limit decided; phase 2 alone reads sidecars
        children = _bounded_names(pinned / name, min(MAX_FOLDER_ENTRIES, MAX_TOTAL_CANDIDATE_CHILD_ENTRIES - total))
        total += len(children)
        crawl_like[name] = sorted(c for c in children if Path(c).suffix.lower() in CRAWL_FILE_EXTENSIONS)

    observations = []
    for name in folders:
        folder = pinned / name
        eligible = [c for c in crawl_like[name] if _is_eligible_crawl_file(folder / c)]
        if not eligible:
            ignored[IGNORED_NO_CRAWL_FILE] += 1
            continue
        if len(eligible) > 1:
            unbackfillable[AMBIGUOUS_FOLDER] += 1
            continue
        observation, reason = _observe(authority, now, folder, name, eligible[0])
        if observation is None:
            unbackfillable[reason] += 1
        else:
            observations.append(observation)
    return HistoryScan(True, tuple(observations), unbackfillable, ignored)


def _observe(root, now: float, folder: Path, name: str, crawl_name: str):
    try:
        provenance = read_sidecar(root, folder, crawl_name)
    except ProvenanceError as exc:
        if exc.reason == ROOT_MISMATCH:
            raise CrawlScanError(_SCAN_ERROR_BOUNDARY) from None
        return None, exc.reason if exc.reason in CORE_UNBACKFILLABLE_REASONS else SIDECAR_INVALID
    if name != f"{_crawl_folder_prefix(provenance.origin)}__{provenance.crawl_id}":
        return None, FOLDER_MISMATCH
    if provenance.started > now or provenance.finished > now:
        return None, FUTURE_TIMESTAMP
    record = valid_job_record(_synthesize_record(provenance, name, crawl_name), now)
    if record is None:
        return None, RECORD_INVALID
    return HistoricalObservation(name, record, provenance.as_document()), None
