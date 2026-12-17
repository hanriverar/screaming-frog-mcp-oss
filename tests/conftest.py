# -*- coding: utf-8 -*-
"""Isolation every test gets, whether it asks for it or not."""

import asyncio
import atexit
import os
import shutil
import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# The real home, before it is redirected below.
REAL_HOME = Path(os.path.expanduser("~"))

# Importing the server creates, chmods and sweeps TEMP_EXPORT_BASE, which is
# derived from the home directory. Redirect the home directory first, so no test
# process ever touches the real ~/.cache: this runs before the import below, and
# worker processes the tests spawn inherit the environment.
_TEST_HOME = tempfile.mkdtemp(prefix="sf-mcp-test-home-")
os.environ["USERPROFILE"] = os.environ["HOME"] = _TEST_HOME
atexit.register(shutil.rmtree, _TEST_HOME, ignore_errors=True)

from screaming_frog_mcp import server  # noqa: E402 -- must follow the redirect above

# What the module chose at import time, for the temp-root isolation tests.
IMPORTED_TEMP_EXPORT_BASE = server.TEMP_EXPORT_BASE
IMPORTED_CRAWL_JOBS_FILE = server.CRAWL_JOBS_FILE


# The real subprocess factory, before any test patches it.
REAL_CREATE_SUBPROCESS_EXEC = asyncio.create_subprocess_exec


@pytest.hookimpl(wrapper=True)
def pytest_runtest_teardown(item):
    """Runs after every fixture finalizer: a test that leaves asyncio.create_subprocess_exec patched fails here,
    instead of breaking whichever real-subprocess test happens to run after it."""
    failed = True
    try:
        result = yield
        failed = False
        return result
    finally:
        leaked = asyncio.create_subprocess_exec
        if leaked is not REAL_CREATE_SUBPROCESS_EXEC:
            asyncio.create_subprocess_exec = REAL_CREATE_SUBPROCESS_EXEC  # contain it
            # a finalizer that already raised keeps its own error visible; the reset above still protects later tests
            if not failed:
                pytest.fail(f"{item.nodeid} left asyncio.create_subprocess_exec patched ({leaked!r}); "
                            "patch it through one monkeypatch stack so teardown restores the real factory", pytrace=False)


def release_job_locks():
    """Close every liveness lock this test process holds, as a process exit would."""
    for fd in server._job_locks.values():
        try:
            os.close(fd)
        except OSError:
            pass
    server._job_locks.clear()


@pytest.fixture(autouse=True)
def _isolated_crawl_jobs_file(tmp_path, monkeypatch):
    """No test may read or write the real ~/.cache/sf-mcp/crawl-jobs.json, its
    lock file or its liveness locks: they all live next to CRAWL_JOBS_FILE."""
    # An operator-set SF_HUB_JOBS_FILE would redirect the Hub to a different file than the one patched below.
    monkeypatch.delenv("SF_HUB_JOBS_FILE", raising=False)
    monkeypatch.setattr(server, "CRAWL_JOBS_FILE", tmp_path / "sf-mcp-cache" / "crawl-jobs.json")
    monkeypatch.setattr(server, "_starting_crawls", {})
    monkeypatch.setattr(server, "_job_locks", {})
    monkeypatch.setattr(server, "_deleted_crawl_jobs", set())
    monkeypatch.setattr(server, "_crawl_jobs_writes_disabled", False)
    monkeypatch.setattr(server, "_crawl_jobs_pending", False)
    yield
    release_job_locks()


@pytest.fixture(autouse=True)
def _no_unexpected_real_killpg(request, monkeypatch):
    """No test may really signal a process group (nonzero signal) unless it is marked `real_process_groups`.

    The marked modules deliberately spawn disposable children through the product's own spawn path and signal only the
    groups they own. Everywhere else a fake process with a plausible pid or group id must never reach a real signal,
    so a real nonzero os.killpg raises before it is delivered (signal 0, the membership probe, passes through).
    """
    if request.node.get_closest_marker("real_process_groups") or not hasattr(os, "killpg"):
        yield
        return
    real_killpg = os.killpg
    violations = []
    request.node.killpg_violations = violations  # tests/test_killpg_guard.py inspects (and clears) its own

    def guarded(pgid, sig):
        if sig != 0:
            violations.append((pgid, sig))
            raise AssertionError(
                f"unexpected real os.killpg({pgid}, {sig}) in a test not marked real_process_groups")
        return real_killpg(pgid, sig)

    monkeypatch.setattr(os, "killpg", guarded)
    yield
    # A product `except Exception` can swallow the AssertionError above: the recorded attempt still fails the test.
    assert violations == [], f"a real nonzero os.killpg was attempted: {violations}"


@pytest.fixture(autouse=True)
def _isolated_export_archive(tmp_path, monkeypatch):
    """Every test gets its own empty MVP-3 export archive: no archived copy leaks between tests."""
    from screaming_frog_mcp.core import export_archive

    monkeypatch.setattr(export_archive, "ARCHIVE_EXPORT_ROOT", tmp_path / "sf-export-archive")


@pytest.fixture(autouse=True)
def _no_real_git_identity_probe(monkeypatch):
    """No test may spawn a real Git process for sf_check or provenance build
    identity. test_sf_check.py exercises the real probe with Popen mocked."""
    def fake_git_probe(_root, args):
        return (0, "a" * 40 + "\n") if args and args[0] == "rev-parse" else (0, "")
    monkeypatch.setattr(server, "_run_git_identity_probe", fake_git_probe)
    # Each test is a fresh process: nothing is captured until main() runs.
    monkeypatch.setattr(server, "_loaded_source_identity", None)


# The real cache, which no test may read or write: this fork's crawl job file
# and locks, its own temp root, and the community MCP's shared temp root.
_REAL_CACHE = REAL_HOME / ".cache" / "sf-mcp"
_REAL_PATHS = (
    _REAL_CACHE / "crawl-jobs.json",
    _REAL_CACHE / "crawl-jobs.lock",
    _REAL_CACHE / "crawl-job-locks",
    _REAL_CACHE / "exports",
    REAL_HOME / ".cache" / "sf-mcp-legacy" / "exports",
    REAL_HOME / ".local" / "share" / "sf-mcp-legacy" / "exports",  # MVP-3 durable export archive
)


def _stat(path):
    try:
        st = path.stat()
    except FileNotFoundError:
        return None
    if path.is_dir():
        return st.st_mtime_ns, sorted(
            (str(p.relative_to(path)), p.is_dir(), p.lstat().st_size, p.lstat().st_mtime_ns)
            for p in path.rglob("*"))
    return st.st_size, st.st_mtime_ns


@pytest.fixture(scope="session", autouse=True)
def _real_crawl_jobs_file_untouched():
    before = [_stat(p) for p in _REAL_PATHS]
    yield
    after = [_stat(p) for p in _REAL_PATHS]
    for path, old, new in zip(_REAL_PATHS, before, after):
        assert new == old, f"a test changed the real {path}"
