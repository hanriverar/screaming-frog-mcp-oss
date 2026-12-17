"""Read-only persisted crawl-job status model for the local Hub."""

from __future__ import annotations

import errno
import json
import math
import os
import re
import stat
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse, urlunparse

from .crawl_inventory import CRAWL_FILE_EXTENSIONS, path_is_contained

CRAWL_JOBS_SCHEMA_VERSION = 1
CRAWL_STATUS_TTL_SECONDS = 24 * 3600
MAX_INPUT_LENGTH = 2000
MAX_CRAWL_LABEL_DIR_LENGTH = 60
LOCK_POLL_SECONDS = 0.025
READ_RETRY_SECONDS = 0.5

PERSISTED_FIELDS = (
    "crawl_id", "url", "label", "mode", "state", "started", "finished",
    "exit_code", "urls_crawled", "output_folder", "saved_crawl_file",
    "save_confirmed", "save_failed",
)
FINAL_STATES = ("completed", "failed", "cancelled")
ACTIVE_STATES = ("running", "stopping", "interrupted")
CRAWL_ID_PATTERN = re.compile(r"crawl-[0-9a-f]{8}")
SAFE_FILE_NAME = re.compile(r'[^\\/:*?"<>|]+')
_FILE_ATTRIBUTE_REPARSE_POINT = 0x400

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl


class UntrustedJobsFile(Exception):
    """Persisted metadata exists but cannot be trusted."""


def _url_origin(url: str) -> str:
    parsed = urlparse(url)
    host = parsed.hostname or ""
    netloc = f"[{host}]" if ":" in host else host
    try:
        if parsed.port is not None:
            netloc += f":{parsed.port}"
    except ValueError:
        pass
    return urlunparse((parsed.scheme, netloc, "", "", "", ""))


def _crawl_folder_prefix(url: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9_-]+", "-", urlparse(url).hostname or "").strip("-_")
    return safe[:MAX_CRAWL_LABEL_DIR_LENGTH].strip("-_") or "crawl"


def _is_timestamp(value, now: float) -> bool:
    return type(value) in (int, float) and math.isfinite(value) and 0 < value <= now


def _valid_persisted_paths(rec: dict) -> bool:
    folder, saved = rec["output_folder"], rec["saved_crawl_file"]
    if rec["mode"] == "modern":
        return folder is None and saved is None
    if folder != f"{_crawl_folder_prefix(rec['url'])}__{rec['crawl_id']}":
        return False
    if saved is None:
        return True
    if not isinstance(saved, str) or len(saved) > MAX_INPUT_LENGTH or not saved.isprintable():
        return False
    saved_path = Path(saved)
    return (
        not saved_path.anchor
        and saved_path.parts == (folder, saved_path.name)
        and bool(SAFE_FILE_NAME.fullmatch(saved_path.name))
        and saved_path.suffix.lower() in CRAWL_FILE_EXTENSIONS
    )


def valid_job_record(raw, now: float):
    if not isinstance(raw, dict) or any(k not in raw for k in PERSISTED_FIELDS):
        return None
    rec = {k: raw[k] for k in PERSISTED_FIELDS}
    try:
        valid = (
            isinstance(rec["crawl_id"], str) and CRAWL_ID_PATTERN.fullmatch(rec["crawl_id"])
            and isinstance(rec["url"], str) and len(rec["url"]) <= MAX_INPUT_LENGTH
            and urlparse(rec["url"]).scheme in ("http", "https")
            and _url_origin(rec["url"]) == rec["url"]
            and rec["label"] == urlparse(rec["url"]).netloc
            and rec["mode"] in ("modern", "legacy_file")
            and rec["state"] in ACTIVE_STATES + FINAL_STATES
            and _is_timestamp(rec["started"], now)
            and (
                (_is_timestamp(rec["finished"], now) and rec["finished"] >= rec["started"])
                if rec["state"] in FINAL_STATES else rec["finished"] is None
            )
            and (rec["exit_code"] is None or type(rec["exit_code"]) is int)
            and (
                rec["urls_crawled"] is None
                or (type(rec["urls_crawled"]) is int and rec["urls_crawled"] >= 0)
            )
            and type(rec["save_confirmed"]) is bool
            and type(rec["save_failed"]) is bool
            and _valid_persisted_paths(rec)
        )
    except (OSError, ValueError, TypeError, OverflowError):  # OverflowError: int too big for isfinite
        return None
    return rec if valid else None


def persisted_records(raw_jobs: list, now: float) -> dict:
    records = [r for r in (valid_job_record(j, now) for j in raw_jobs) if r]
    counts = Counter(r["crawl_id"] for r in records)
    return {r["crawl_id"]: r for r in records if counts[r["crawl_id"]] == 1}


def _is_link(path: Path) -> bool:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return False
    return (
        stat.S_ISLNK(st.st_mode)
        or bool(getattr(st, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT)
    )


def _open_lock_file(path: Path) -> int:
    if _is_link(path.parent) or _is_link(path):
        raise OSError(errno.ELOOP, "lock path is a link")
    flags = os.O_RDWR | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(path, flags)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(errno.EINVAL, "lock path is not a regular file")
    except BaseException:
        os.close(fd)
        raise
    return fd


def _try_lock(fd: int) -> bool:
    if sys.platform == "win32":
        os.lseek(fd, 0, os.SEEK_SET)
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EDEADLOCK):
                return False
            raise
        return True
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def _release_lock(fd: int) -> None:
    try:
        if sys.platform == "win32":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass
    finally:
        os.close(fd)


def job_liveness(crawl_id: str, locks_dir: Path) -> str:
    """Return live, free or unknown without creating/changing a lock file."""
    if not isinstance(crawl_id, str) or not CRAWL_ID_PATTERN.fullmatch(crawl_id):
        return "unknown"
    path = locks_dir / f"{crawl_id}.lock"
    try:
        fd = _open_lock_file(path)
    except FileNotFoundError:
        return "free"
    except (OSError, ValueError):
        return "unknown"
    try:
        locked = _try_lock(fd)
    except OSError:
        os.close(fd)
        return "unknown"
    if locked:
        _release_lock(fd)
        return "free"
    os.close(fd)
    return "live"


def _read_jobs_file(path: Path) -> tuple[bool, list]:
    deadline = time.monotonic() + READ_RETRY_SECONDS
    while True:
        try:
            if _is_link(path):
                raise UntrustedJobsFile("metadata path is a link")
            raw = json.loads(path.read_text(encoding="utf-8"))
            break
        except FileNotFoundError:
            return False, []
        except PermissionError as exc:
            if time.monotonic() >= deadline or path.is_dir():
                raise UntrustedJobsFile(f"unreadable ({type(exc).__name__})") from exc
            time.sleep(LOCK_POLL_SECONDS)
        except (OSError, ValueError, TypeError, RecursionError) as exc:
            raise UntrustedJobsFile(f"unreadable or invalid ({type(exc).__name__})") from exc
    version = raw.get("schema_version") if isinstance(raw, dict) else None
    if type(version) is not int or version != CRAWL_JOBS_SCHEMA_VERSION or not isinstance(raw.get("jobs"), list):
        raise UntrustedJobsFile("unsupported schema")
    return True, raw["jobs"]


def _paths_are_local(rec: dict, crawl_root: Path) -> bool:
    if rec["mode"] == "modern":
        return True
    try:
        root = crawl_root.resolve()
        folder = root / rec["output_folder"]
        saved = rec["saved_crawl_file"]
        return path_is_contained(folder, root) and (
            saved is None or path_is_contained(root / saved, folder)
        )
    except (OSError, ValueError):
        return False


def hub_jobs_file_from_env(default: Path) -> Path:
    """Job metadata file the Hub reads: ``SF_HUB_JOBS_FILE`` when set, else ``default``.

    A configured path is used exclusively. A missing file reads as no jobs and never falls back
    to ``default``. Relative or NUL-containing values are refused so the file is never ambiguous.
    """
    raw = os.environ.get("SF_HUB_JOBS_FILE")
    value = raw.strip() if raw else ""
    if not value:
        return default
    if "\x00" in value or not Path(value).is_absolute():
        raise ValueError("SF_HUB_JOBS_FILE must be an absolute path without NUL characters")
    return Path(value)


def _read_valid_records(path: Path, now: float) -> tuple[bool, dict]:
    available, raw_jobs = _read_jobs_file(path)
    return available, persisted_records(raw_jobs, now)


def _retention_start(rec: dict) -> float:
    return rec["finished"] if rec["finished"] is not None else rec["started"]


def _iso_timestamp(value):
    if value is None:
        return None
    return datetime.fromtimestamp(value, timezone.utc).isoformat().replace("+00:00", "Z")


def _public_job(rec: dict, owner):
    return {
        "crawl_id": rec["crawl_id"],
        "url": rec["url"],
        "label": rec["label"],
        "mode": rec["mode"],
        "state": rec["state"],
        "started_at": _iso_timestamp(rec["started"]),
        "finished_at": _iso_timestamp(rec["finished"]),
        "exit_code": rec["exit_code"],
        "urls_crawled": rec["urls_crawled"],
        "saved_crawl_file": rec["saved_crawl_file"],
        "save_confirmed": rec["save_confirmed"],
        "save_failed": rec["save_failed"],
        "owner": owner,
    }


def build_job_snapshot(
    jobs_file: Path,
    crawl_root: Path,
    now: float | None = None,
    retention_seconds: int = CRAWL_STATUS_TTL_SECONDS,
) -> dict:
    """Build a race-safe read-only view of persisted crawl jobs."""
    now = time.time() if now is None else now
    available, records = _read_valid_records(jobs_file, now)
    if not available:
        return {
            "available": False,
            "retention_seconds": retention_seconds,
            "total": 0,
            "jobs": [],
        }

    locks_dir = jobs_file.parent / "crawl-job-locks"
    view = []
    for crawl_id, original in records.items():
        if not _paths_are_local(original, crawl_root):
            continue
        rec = dict(original)
        owner = None
        liveness = None
        if rec["state"] in ("running", "stopping"):
            liveness = job_liveness(crawl_id, locks_dir)
            if liveness == "free":
                _, fresh_records = _read_valid_records(jobs_file, now)
                fresh = fresh_records.get(crawl_id)
                if fresh is None or not _paths_are_local(fresh, crawl_root):
                    continue
                rec = dict(fresh)
                if rec["state"] in ("running", "stopping"):
                    liveness = job_liveness(crawl_id, locks_dir)
            if rec["state"] in ("running", "stopping"):
                if liveness == "free":
                    rec["state"] = "interrupted"
                else:
                    owner = liveness
        if owner is None and now - _retention_start(rec) > retention_seconds:
            continue
        view.append((owner is None, -_retention_start(rec), _public_job(rec, owner)))

    view.sort(key=lambda item: (item[0], item[1]))
    jobs = [item[2] for item in view]
    return {
        "available": True,
        "retention_seconds": retention_seconds,
        "total": len(jobs),
        "jobs": jobs,
    }


def read_mirror_observations(
    jobs_file: Path,
    crawl_root: Path,
    now: float | None = None,
) -> tuple[bool, list[dict]]:
    """Return validated effective records for the durable PostgreSQL mirror.

    This deliberately differs from ``build_job_snapshot`` in only two ways:
    it keeps the validated private persisted fields needed for safe database
    normalization, and it applies no 24-hour display-retention filter. Liveness
    reconciliation is otherwise the same race-safe read-only algorithm.
    """
    now = time.time() if now is None else now
    available, records = _read_valid_records(jobs_file, now)
    if not available:
        return False, []

    locks_dir = jobs_file.parent / "crawl-job-locks"
    observations = []
    for crawl_id, original in records.items():
        if not _paths_are_local(original, crawl_root):
            continue
        rec = dict(original)
        if rec["state"] in ("running", "stopping"):
            liveness = job_liveness(crawl_id, locks_dir)
            if liveness == "free":
                _, fresh_records = _read_valid_records(jobs_file, now)
                fresh = fresh_records.get(crawl_id)
                if fresh is None or not _paths_are_local(fresh, crawl_root):
                    continue
                rec = dict(fresh)
                if rec["state"] in ("running", "stopping"):
                    liveness = job_liveness(crawl_id, locks_dir)
            if rec["state"] in ("running", "stopping") and liveness == "free":
                rec["state"] = "interrupted"
        observations.append(rec)

    observations.sort(key=lambda rec: (rec["crawl_id"], rec["started"]))
    return True, observations


__all__ = [
    "CRAWL_JOBS_SCHEMA_VERSION",
    "CRAWL_STATUS_TTL_SECONDS",
    "UntrustedJobsFile",
    "build_job_snapshot",
    "job_liveness",
    "read_mirror_observations",
    "persisted_records",
    "valid_job_record",
]
