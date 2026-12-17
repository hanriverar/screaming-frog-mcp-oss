"""Read-only saved-crawl inventory shared by adapters."""

from __future__ import annotations

import os
import stat
from datetime import datetime, timezone
from pathlib import Path

CRAWL_FILE_EXTENSIONS = (".seospider", ".dbseospider")


def path_is_contained(target: Path, parent: Path) -> bool:
    """Return whether target resolves inside parent."""
    try:
        target.resolve().relative_to(parent.resolve())
        return True
    except ValueError:
        return False


def iter_crawl_files(root: Path):
    """Return valid crawl files below root, newest first."""
    root = root.absolute()
    try:
        for part in (*reversed(root.parents), root):
            info = part.lstat()
            if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
                return []
        root = root.resolve()
    except OSError:
        return []
    found = []
    stack = [root]
    while stack:
        directory = stack.pop()
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    try:
                        info = entry.stat(follow_symlinks=False)
                        if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
                            continue
                        path = Path(entry.path)
                        if stat.S_ISDIR(info.st_mode):
                            stack.append(path)
                        elif stat.S_ISREG(info.st_mode) and path.suffix.lower() in CRAWL_FILE_EXTENSIONS:
                            if path_is_contained(path, root):
                                found.append((path, info.st_size, info.st_mtime))
                    except OSError:
                        continue
        except OSError:
            continue
    found.sort(key=lambda item: item[2], reverse=True)
    return found


def _utc_timestamp(value: float) -> str:
    return datetime.fromtimestamp(value, timezone.utc).isoformat().replace("+00:00", "Z")


def build_crawl_inventory(root: Path, limit: int = 200) -> dict:
    """Build the structured read-only inventory for one crawl root."""
    if not root.is_dir():
        return {
            "available": False,
            "total": 0,
            "returned": 0,
            "truncated": False,
            "items": [],
        }

    resolved_root = root.resolve()
    found = iter_crawl_files(resolved_root)
    shown = found[:limit]
    items = [
        {
            "crawl_file": path.relative_to(resolved_root).as_posix(),
            "size_bytes": size,
            "modified_at": _utc_timestamp(mtime),
            "type": path.suffix.lower(),
        }
        for path, size, mtime in shown
    ]
    return {
        "available": True,
        "total": len(found),
        "returned": len(items),
        "truncated": len(found) > len(items),
        "items": items,
    }


__all__ = [
    "CRAWL_FILE_EXTENSIONS",
    "build_crawl_inventory",
    "iter_crawl_files",
    "path_is_contained",
]
