"""Read-time provenance classification for already-verified export manifests (MVP-7/L5).

Artifact integrity and crawl-source provenance are separate trust dimensions.
Call only AFTER the existing manifest/artifact verification succeeds. This module
never reads the crawl locator, trusts a run_id, consults the filesystem, or
upgrades historical evidence. In particular, restoring saved crawl A cannot
upgrade an export generated from substituted B.

The source-bound v3 format records the guarded input digest, but production
reader/Windows guard attestations are still disabled. Its existence alone is
NOT certification of the producer or of the CSV's causal derivation.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

SourceBinding = Literal["legacy_unverified", "v3_uncertified", "unverifiable"]
ArtifactIntegrity = Literal["verified"]


@dataclass(frozen=True)
class ExportProvenance:
    artifact_integrity: ArtifactIntegrity
    source_binding: SourceBinding

    def as_json(self) -> dict[str, str]:
        return {
            "artifact_integrity": self.artifact_integrity,
            "source_binding": self.source_binding,
        }


def classify_verified_manifest(schema_version: int, source_sha256: str | None) -> ExportProvenance:
    """Classify source binding, with *verified artifact integrity as a precondition*.

    For v1/v2, even an existing run association and currently matching saved
    file hash do not prove the bytes Screaming Frog read at export time.
    v3 carries a source digest, but cannot be promoted to certified until the
    separate S-D28/HM12 release gates are satisfied.
    """
    if type(schema_version) is int and schema_version in (1, 2) and source_sha256 is None:
        kind: SourceBinding = "legacy_unverified"
    elif (type(schema_version) is int and schema_version == 3
          and type(source_sha256) is str and len(source_sha256) == 64
          and all(c in "0123456789abcdef" for c in source_sha256)):
        kind = "v3_uncertified"
    else:
        kind = "unverifiable"
    return ExportProvenance("verified", kind)


# MVP-7/L14: the one place Claude-facing text states these claims, so every surface (sf-board, sf-report, archived
# reads) says the same thing. "VERIFIED" is only ever the artifact-integrity claim, never the source claim.
NOT_SOURCE_PROOF = (
    "This is not proof that the export came from this crawl's saved file, and a PostgreSQL run association is not "
    "source provenance."
)
_PHRASES = {
    "legacy_unverified": "artifact integrity VERIFIED; crawl-source binding NOT PROVEN (legacy v1/v2)",
    "v3_uncertified": "artifact integrity VERIFIED; v3 source-binding attestation NOT CERTIFIED",
    "unverifiable": "artifact integrity VERIFIED; crawl-source binding UNVERIFIABLE",
}
_NOT_REPORTED = ("provenance NOT REPORTED by the Hub, so crawl-source binding is UNVERIFIABLE "
                 "(no integrity or origin claim is made here)")


def parse_provenance(value) -> ExportProvenance | None:
    """The Hub's ``source.provenance`` exactly as contracted (two keys, known values), else ``None``.

    Mirrors apps/web ``readProvenance``: anything extra, missing, mistyped or unknown is contradictory.
    """
    if type(value) is not dict or set(value) != {"artifact_integrity", "source_binding"}:
        return None
    if value["artifact_integrity"] != "verified" or value["source_binding"] not in _PHRASES:
        return None
    return ExportProvenance("verified", value["source_binding"])


def provenance_phrase(provenance: ExportProvenance | None) -> str:
    """The claim the Hub's provenance supports. ``None`` (absent) never becomes a verified or certified claim."""
    return _NOT_REPORTED if provenance is None else _PHRASES[provenance.source_binding]
