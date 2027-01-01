# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The catalog entry: shape, validation, and wire serialization.

An entry carries the minimum a consumer needs to decide whether to install
something and, separately, the trust signals the catalog itself can vouch for
(it never vouches for the code behind an entry -- see ``disclosure``).

``origin`` reuses the exact grammar the platform's install path already
enforces (`artalized_pipeline.pack_sources.parse_origin`) rather than
re-defining a second one: an entry a consumer copies into their own
`.artalized/dependencies.json` is guaranteed parseable there, because it is
validated against the same parser at submission time. The catalog itself never
calls the fetch half of that module -- it parses the *declaration*, never the
bytes it points to, which is what keeps AC-003 (metadata only) true by
construction rather than by discipline.

``supported_artalized_version`` reuses
`artalized_pipeline.deploy.format_compatibility_range` for the same reason:
one grammar, defined once, enforced identically wherever a range is declared.
"""

from dataclasses import dataclass
from typing import Literal

from artalized_pipeline.deploy import (
    ManifestCompatibilityError,
    PackVersionError,
    format_compatibility_range,
    parse_pack_version,
)
from artalized_pipeline.pack_sources import (
    ArtifactOrigin,
    GitOrigin,
    PackOrigin,
    PackOriginError,
    parse_origin,
)
from artalized_pipeline.publisher_signing import (
    PublisherSignature,
    PublisherSignatureFormatError,
    parse_declared_signature,
)

from .disclosure import SELF_SUBMITTED_DISCLOSURE

EntryKind = Literal["pack", "addon"]

_VALID_KINDS = frozenset({"pack", "addon"})

# Fields a submission may carry. An unknown key is refused rather than
# silently ignored -- the same fail-fast posture the manifest and pack
# dependency parsers in the platform already take on a malformed declaration.
_SUBMISSION_FIELDS = frozenset(
    {"kind", "name", "description", "origin", "supported_artalized_version", "version"}
)


class EntryValidationError(ValueError):
    """Raised when a submitted entry is malformed.

    Carries the offending ``field`` so the API layer can report a structured,
    field-attributed error, matching the manifest validation pattern already
    established in `artalized_server.manifest`.
    """

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


def _require_string(payload: dict, field: str, *, max_length: int) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise EntryValidationError(field, f"'{field}' must be a non-empty string")
    if len(value) > max_length:
        raise EntryValidationError(field, f"'{field}' must be at most {max_length} characters")
    return value.strip()


def parse_submission_kind(payload: dict) -> EntryKind:
    """Parse and validate the ``kind`` field alone (pack or add-on)."""
    kind = payload.get("kind")
    if kind not in _VALID_KINDS:
        raise EntryValidationError(
            "kind", f"'kind' must be one of {sorted(_VALID_KINDS)}, got {kind!r}"
        )
    return kind


def parse_origin_declaration(payload: dict) -> PackOrigin:
    """Parse and validate the ``origin`` field via the platform's own grammar."""
    origin = payload.get("origin")
    if not isinstance(origin, dict):
        raise EntryValidationError(
            "origin",
            "'origin' must be an object declaring either 'origin'+'sha256' "
            "(an artifact URL and its digest) or 'git'+'ref' (a repository URL "
            "and a full commit SHA)",
        )
    try:
        return parse_origin(origin)
    except PackOriginError as exc:
        raise EntryValidationError("origin", str(exc)) from exc


def parse_origin_signature(payload: dict) -> PublisherSignature | None:
    """Parse the origin block's optional ``publisher``/``signature`` pair.

    Reuses the platform's own parser (`publisher_signing.parse_declared_signature`)
    so a half-declared pair -- one field without the other -- is refused with
    the identical message the engine's install path would give. The catalog
    never verifies the pair against a trust policy: it has none, and holding
    one would put it on the install path, which it deliberately stays off.
    """
    origin = payload.get("origin")
    if not isinstance(origin, dict):
        return None
    try:
        return parse_declared_signature(origin)
    except PublisherSignatureFormatError as exc:
        raise EntryValidationError("signature", str(exc)) from exc


def parse_supported_version(payload: dict) -> str:
    """Parse and normalize ``supported_artalized_version`` via the platform's own grammar."""
    declaration = payload.get("supported_artalized_version")
    if not isinstance(declaration, str) or not declaration.strip():
        raise EntryValidationError(
            "supported_artalized_version",
            "'supported_artalized_version' must be a non-empty compatibility range, "
            "e.g. '>=0.1.0, <1.0.0'",
        )
    try:
        return format_compatibility_range(declaration)
    except ManifestCompatibilityError as exc:
        raise EntryValidationError("supported_artalized_version", str(exc)) from exc


def parse_version(payload: dict) -> str:
    """Parse the optional pack ``version`` via the platform's own pack-version grammar.

    The catalog keeps one record per published version (REQ-CLI-036), so a
    consumer can pin a version or ask for the newest compatible one. An absent
    version reads as ``""`` (an unversioned record, the only shape a submission
    had before versions were carried); a present one must be a plain
    ``MAJOR[.MINOR[.PATCH]]`` string, never a range.
    """
    if "version" not in payload:
        return ""
    declared = payload["version"]
    if not isinstance(declared, str) or not declared.strip():
        raise EntryValidationError("version", "'version' must be a non-empty version string")
    try:
        parse_pack_version(declared)
    except PackVersionError as exc:
        raise EntryValidationError("version", str(exc)) from exc
    return declared.strip()


def origin_as_wire(
    origin: PackOrigin, declared_signature: PublisherSignature | None = None
) -> dict:
    """Serialize a parsed origin back to its declaration wire shape.

    When *declared_signature* is given, ``publisher``/``signature`` ride
    along in the same object -- exactly the shape a consumer can paste
    straight into their own `.artalized/dependencies.json` `packs` entry and
    get a signed declaration back, matching how the platform's own install
    path carries the pair alongside the origin.
    """
    if isinstance(origin, ArtifactOrigin):
        wire = {"origin": origin.url, "sha256": origin.sha256}
    elif isinstance(origin, GitOrigin):
        wire = {"git": origin.repository, "ref": origin.ref}
    else:
        raise TypeError(f"unknown origin type: {type(origin)!r}")  # pragma: no cover
    if declared_signature is not None:
        wire["publisher"] = declared_signature.publisher
        wire["signature"] = declared_signature.signature
    return wire


def origin_source_link(origin: PackOrigin) -> str:
    """The URL a consumer can browse to inspect the code behind an entry.

    The trust-signal 'source link' (AC-005) and the fetch 'origin' (AC-002) are
    the same URL by construction: the catalog declares no second field a
    publisher could point somewhere the artifact does not actually come from.
    """
    if isinstance(origin, ArtifactOrigin):
        return origin.url
    return origin.repository


@dataclass(frozen=True)
class Submission:
    """A validated, not-yet-stored entry submission."""

    kind: EntryKind
    name: str
    description: str
    origin: PackOrigin
    supported_artalized_version: str
    declared_signature: PublisherSignature | None = None
    version: str = ""


def parse_submission(payload: object) -> Submission:
    """Parse and validate a full entry submission payload, failing on the first defect."""
    if not isinstance(payload, dict):
        raise EntryValidationError("body", "submission body must be a JSON object")
    unknown = sorted(frozenset(payload) - _SUBMISSION_FIELDS)
    if unknown:
        raise EntryValidationError(
            unknown[0], f"submission carries unknown field {unknown[0]!r}"
        )
    return Submission(
        kind=parse_submission_kind(payload),
        name=_require_string(payload, "name", max_length=200),
        description=_require_string(payload, "description", max_length=2000),
        origin=parse_origin_declaration(payload),
        supported_artalized_version=parse_supported_version(payload),
        declared_signature=parse_origin_signature(payload),
        version=parse_version(payload),
    )


@dataclass(frozen=True)
class CatalogEntry:
    """A stored catalog entry, as returned to a consumer.

    ``download_count`` is a voluntary signal (see `api.record_download`): the
    catalog never observes an install, since nothing on the install path ever
    calls it (AC-004), so this is the closest the catalog can honestly offer to
    AC-005's 'download count' trust signal without pretending to see traffic it
    cannot see.

    ``version`` (REQ-CLI-036) is the pack's manifest version this record
    publishes; the catalog keeps one record per ``(publisher, kind, name,
    version)``, and ``""`` marks a record submitted without one (exposed as
    ``None`` on the wire).

    ``status`` (REQ-PLATFORM-038 AC-002) defaults to ``"active"`` so existing
    direct construction call sites (tests, and any future one) keep working
    without naming it. A moderator-suspended entry keeps ``status ==
    "suspended"`` and stays visible in search per the spec's recorded default;
    a moderator-removed entry carries ``status == "removed"`` but is filtered
    out of the public discovery surface entirely (see `store.get_entry` /
    `store.search_entries`) rather than deleted, preserving an operator's
    audit trail.
    """

    id: str
    kind: EntryKind
    name: str
    description: str
    publisher_id: str
    publisher_name: str
    origin: PackOrigin
    supported_artalized_version: str
    download_count: int
    created_at: str
    updated_at: str
    status: str = "active"
    declared_signature: PublisherSignature | None = None
    version: str = ""

    def as_wire(self) -> dict:
        if self.declared_signature is not None:
            signature_signal = {
                "declared": True,
                "publisher": self.declared_signature.publisher,
                "verified_by_catalog": False,
            }
        else:
            signature_signal = {"declared": False}
        return {
            "id": self.id,
            "kind": self.kind,
            "name": self.name,
            "description": self.description,
            "publisher": {"id": self.publisher_id, "name": self.publisher_name},
            "origin": origin_as_wire(self.origin, self.declared_signature),
            "supported_artalized_version": self.supported_artalized_version,
            "version": self.version or None,
            "status": self.status,
            "trust_signals": {
                "digest": self.origin.identity(),
                "publisher": self.publisher_name,
                "source_link": origin_source_link(self.origin),
                "last_updated": self.updated_at,
                "download_count": self.download_count,
                "signature": signature_signal,
            },
            "created_at": self.created_at,
            "disclosure": SELF_SUBMITTED_DISCLOSURE,
        }


_REPORT_FIELDS = frozenset({"reporter", "reason"})


@dataclass(frozen=True)
class ReportSubmission:
    """A validated, not-yet-stored abuse report (REQ-PLATFORM-038 AC-001)."""

    reporter: str
    reason: str


def parse_report(payload: object) -> ReportSubmission:
    """Parse and validate an abuse report body.

    Deliberately asks for nothing beyond a reporter identifier and a reason --
    no publisher account, no authentication -- matching AC-001's "any
    consumer, without needing a publisher account" requirement literally.
    """
    if not isinstance(payload, dict):
        raise EntryValidationError("body", "report body must be a JSON object")
    unknown = sorted(frozenset(payload) - _REPORT_FIELDS)
    if unknown:
        raise EntryValidationError(unknown[0], f"report carries unknown field {unknown[0]!r}")
    return ReportSubmission(
        reporter=_require_string(payload, "reporter", max_length=200),
        reason=_require_string(payload, "reason", max_length=2000),
    )


@dataclass(frozen=True)
class AbuseReport:
    """A stored abuse report against a catalog entry (REQ-PLATFORM-038 AC-001)."""

    id: str
    entry_id: str
    reporter: str
    reason: str
    created_at: str

    def as_wire(self) -> dict:
        return {
            "id": self.id,
            "entry_id": self.entry_id,
            "reporter": self.reporter,
            "reason": self.reason,
            "created_at": self.created_at,
        }
