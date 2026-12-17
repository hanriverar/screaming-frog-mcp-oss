"""Deterministic snapshot record classification shared by adapters.

Pure facts about Screaming Frog Internal:All records (plain dicts keyed by
semantic field: status_code, redirect_url, hash, meta_robots, x_robots,
similarity, near_duplicates): HTTP status classes, noindex, duplicates and the
redirect graph. Nothing here compares snapshots, decides comparability, or
emits directional or user-facing wording; that stays with the adapters and the
Phase 18B comparability guard. No FastMCP, filesystem, subprocess or export
registry access.
"""

from __future__ import annotations

import re

# Bound on the redirect walk in redirect_chains_and_loops.
MAX_REDIRECT_HOPS = 10

# The directive itself, never translated text: "noindex" as a whole token.
NOINDEX_TOKEN = re.compile(r"(?<![a-z0-9-])noindex(?![a-z0-9-])", re.IGNORECASE)

# noindex can arrive through either robots channel (semantic key -> SF column).
ROBOTS_FIELDS = {"meta_robots": "Meta Robots 1", "x_robots": "X-Robots-Tag 1"}

# Observed SF Indexability vocabulary, already normalized by the caller's header
# folding (normalize_header / the adapter's alias): this module never folds text.
INDEXABLE_VALUES = {"indexable"}
NON_INDEXABLE_VALUES = {"non-indexable", "no indexable"}


def classify_indexability(normalized: str):
    """True / False for a normalized supported value; None for blank or unknown.

    Callers fold the value first and treat a non-blank None as unrecognised
    (fail closed) rather than guessing.
    """
    if normalized in INDEXABLE_VALUES:
        return True
    if normalized in NON_INDEXABLE_VALUES:
        return False
    return None


def compare_int(value):
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def is_http_error(code) -> bool:
    """No response (0) or a 4xx/5xx, per this tool's definition."""
    return code is not None and (code == 0 or 400 <= code <= 599)


def is_redirect(code) -> bool:
    return code is not None and 300 <= code <= 399


def is_success(code) -> bool:
    return code is not None and 200 <= code <= 299


def has_noindex(record: dict) -> bool:
    """Token match on the robots directives themselves, not on translated text."""
    return any(NOINDEX_TOKEN.search(record.get(field, ""))
               for field in ROBOTS_FIELDS)


def is_near_duplicate(record: dict, fields: set) -> bool:
    """Whether this snapshot's own near-duplicate evidence shows one or more."""
    if "near_duplicates" in fields:
        count = compare_int(record.get("near_duplicates", ""))
        if count is not None and count > 0:
            return True
    if "similarity" in fields and record.get("similarity", ""):
        return True
    return False


def exact_duplicate_members(records: dict) -> set:
    """URLs sharing a non-empty content hash with at least one other URL."""
    groups = {}
    for address, record in records.items():
        digest = record.get("hash", "")
        if digest:
            groups.setdefault(digest, set()).add(address)
    return {a for members in groups.values() if len(members) >= 2 for a in members}


def redirect_edges(records: dict) -> dict:
    """URL -> Redirect URL, for rows whose status code is a redirect."""
    edges = {}
    for address, record in records.items():
        if not is_redirect(compare_int(record.get("status_code", ""))):
            continue
        target = record.get("redirect_url", "")
        if target:
            edges[address] = target
    return edges


def redirect_chains_and_loops(edges: dict, max_hops: int = MAX_REDIRECT_HOPS):
    """(chains, loops) derived from the observed Internal:All redirect graph.

    A chain is a URL whose redirect target itself redirects. A loop is a URL
    whose redirect path revisits a URL already seen. Only URLs present in the
    snapshot are followed, and the walk is bounded by `max_hops`.
    """
    chains, loops = set(), set()
    for start, first in edges.items():
        seen = {start}
        node = first
        hops = 1
        while node in edges and hops < max_hops:
            if node in seen:
                loops.add(start)
                break
            seen.add(node)
            node = edges[node]
            hops += 1
        else:
            if hops >= 2:
                chains.add(start)
    return chains, loops
