"""Shared SF header normalization + Internal:All header resolution.

Folds a CSV header (or a cell of known vocabulary) for matching, and maps an
Internal:All header row to semantic fields by name, never by position. Pure
text/dict logic; no FastMCP, filesystem, subprocess or export registry access.
"""

from __future__ import annotations

import unicodedata

# Semantic column -> header names accepted for it, already normalised by
# normalize_header (accents stripped, casefolded, whitespace collapsed).
# English and the observed es_NI Spanish headers are what is supported today;
# any other localisation fails closed per metric rather than guessing an
# ordinal, because Internal:All column order is not stable across versions.
INTERNAL_ALL_FIELD_ALIASES = {
    "address": ("address", "direccion"),
    "status_code": ("status code", "codigo de respuesta"),
    "indexability": ("indexability", "indexabilidad"),
    "title": ("title 1", "titulo 1"),
    "meta_description": ("meta description 1",),
    "h1": ("h1-1",),
    "meta_robots": ("meta robots 1", "meta robots"),
    "x_robots": ("x-robots-tag 1", "x-robots-tag"),
    "canonical": ("canonical link element 1", "elemento de enlace canonico 1"),
    "depth": ("crawl depth", "nivel de profundidad"),
    "hash": ("hash",),
    "redirect_url": ("redirect url", "url de redireccion"),
    "similarity": ("closest similarity match", "coincidencia de similitud mas cercana"),
    "near_duplicates": ("no. near duplicates", "near duplicates",
                        "semiduplicados (n.o)", "semiduplicados"),
}


def normalize_header(name: str) -> str:
    """Fold a CSV header (or a cell of known vocabulary) for matching."""
    decomposed = unicodedata.normalize("NFKD", name or "")
    stripped = "".join(c for c in decomposed if not unicodedata.combining(c))
    return " ".join(stripped.casefold().split())


def resolve_header_indexes(header_row) -> dict:
    """Map semantic field -> column index, by header name, never by position."""
    seen = {}
    for idx, raw in enumerate(header_row):
        seen.setdefault(normalize_header(raw), idx)
    resolved = {}
    for field, aliases in INTERNAL_ALL_FIELD_ALIASES.items():
        for alias in aliases:
            if alias in seen:
                resolved[field] = seen[alias]
                break
    return resolved
