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

"""The add-on manifest: a schema-validated *request* for capabilities.

An add-on declares the capabilities it requires in a manifest submitted at
registration. The manifest is a request, never a grant: the server stores it so
the operator can read what the add-on asked for next to what it actually holds,
and grants remain an explicit operator action.

The capability vocabulary is exactly the grant store's -- ``capability`` is one
of the grantable classes and ``scope`` is a project id or the global-scope
sentinel. Each declared entry parses through the same ``parse_capability`` the
grant path uses, so approving a manifest is a mechanical operator action rather
than a translation exercise, and the manifest can never express a declaration
the enforcement path cannot honour.

A manifest also names the *pack* capabilities the add-on calls, in a second and
deliberately separate field: ``pack_dependencies``. That vocabulary is the pack
capability namespace, not the grant vocabulary, so the two can never be confused
for one another -- a pack dependency is a prerequisite the platform *reports* on,
never a request it fulfils, and no authorization path reads it.

Validation is fail-fast and field-attributed: a malformed manifest, or one
targeting a public API major the server does not serve, raises a
``ManifestValidationError`` carrying the offending field and a stable machine-
readable code, which the registration handler echoes as a structured error with
nothing stored.
"""

from dataclasses import dataclass

from .capabilities import Capability, CapabilityValueError, parse_capability
from .pack_capabilities import CapabilityKind
from .public_api import PUBLIC_API_MAJOR
from .publisher_signing import (
    PublisherSignature,
    PublisherSignatureFormatError,
    parse_declared_signature,
)

# The manifest schema revision. Bumped only when the manifest shape itself
# changes; distinct from the public API version the manifest targets.
MANIFEST_VERSION = 1

# Wire error codes the registration handler reports.
INVALID_MANIFEST = "invalid_manifest"
INCOMPATIBLE_API_MAJOR = "incompatible_api_major"

# Fields an entry in ``capabilities`` may carry -- exactly the grant columns,
# ``pack`` included: REQ-SERVER-033 AC-004 requires a manifest to declare a
# pack-qualified request in the same vocabulary the grant store enforces, so
# a manifest entry can express everything a grant can and nothing more.
_CAPABILITY_ENTRY_FIELDS = frozenset({"capability", "scope", "pack"})

# Fields an entry in ``pack_dependencies`` may carry. A separate vocabulary from
# the grant columns above on purpose: the two arrays name different things and
# must never be readable as one another.
_PACK_DEPENDENCY_ENTRY_FIELDS = frozenset({"capability", "kind"})

_TOP_LEVEL_FIELDS = frozenset(
    {
        "manifest_version",
        "addon",
        "name",
        "version",
        "description",
        "homepage",
        "api_major",
        "capabilities",
        "pack_dependencies",
        "publisher_signature",
    }
)


class ManifestValidationError(ValueError):
    """Raised when a manifest is malformed or targets an incompatible major."""

    def __init__(self, code: str, field: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.field = field


@dataclass(frozen=True)
class DeclaredCapability:
    """One declared capability request, in the grant store's own vocabulary.

    ``pack`` is ``None`` when the entry declared no pack qualifier -- exactly
    the unqualified request this requirement leaves unchanged -- and a
    non-empty string when it declared one, addressed the same way `pack.query`
    already addresses a pack (REQ-SERVER-033 AC-004).
    """

    capability: Capability
    scope: str
    pack: str | None = None

    def as_wire(self) -> dict:
        payload: dict = {"capability": self.capability.value, "scope": self.scope}
        if self.pack is not None:
            payload["pack"] = self.pack
        return payload


@dataclass(frozen=True)
class PackDependency:
    """One pack capability the add-on calls.

    Named in the *pack* capability namespace, never the grant vocabulary. The
    platform resolves it against the packs installed in the workspaces the
    add-on is scoped to and reports the outcome; nothing else consumes it.

    ``kind`` is optional because a wrong-kind match fails at call time exactly
    like a missing capability: declaring it makes the report truthful, omitting
    it stays valid for an add-on that does not care which kind serves it.
    """

    capability: str
    kind: CapabilityKind | None = None

    def as_wire(self) -> dict:
        payload: dict = {"capability": self.capability}
        if self.kind is not None:
            payload["kind"] = self.kind.value
        return payload


@dataclass(frozen=True)
class AddonManifest:
    """A parsed, validated add-on manifest.

    ``pack_dependencies`` is ``None`` when the manifest omitted the field
    entirely, and an (possibly empty) tuple when it declared one. The two states
    are kept apart so the stored wire form round-trips exactly: a manifest that
    never mentioned the field is never given one.
    """

    addon: str
    name: str
    version: str
    api_major: int
    capabilities: tuple[DeclaredCapability, ...]
    description: str | None = None
    homepage: str | None = None
    pack_dependencies: tuple[PackDependency, ...] | None = None
    publisher_signature: PublisherSignature | None = None

    def as_wire(self) -> dict:
        """Serialize back to the canonical wire shape (no absent optionals)."""
        payload: dict = {
            "manifest_version": MANIFEST_VERSION,
            "addon": self.addon,
            "name": self.name,
            "version": self.version,
            "api_major": self.api_major,
            "capabilities": [entry.as_wire() for entry in self.capabilities],
        }
        if self.description is not None:
            payload["description"] = self.description
        if self.homepage is not None:
            payload["homepage"] = self.homepage
        if self.pack_dependencies is not None:
            payload["pack_dependencies"] = [entry.as_wire() for entry in self.pack_dependencies]
        if self.publisher_signature is not None:
            payload["publisher_signature"] = {
                "publisher": self.publisher_signature.publisher,
                "signature": self.publisher_signature.signature,
            }
        return payload


def _require_string(payload: dict, field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        raise ManifestValidationError(
            INVALID_MANIFEST, field, f"manifest field {field!r} must be a non-empty string"
        )
    return value


def _optional_string(payload: dict, field: str) -> str | None:
    value = payload.get(field)
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise ManifestValidationError(
            INVALID_MANIFEST, field, f"manifest field {field!r} must be a non-empty string"
        )
    return value


def _parse_capability_entry(entry: object, index: int) -> DeclaredCapability:
    field = f"capabilities[{index}]"
    if not isinstance(entry, dict):
        raise ManifestValidationError(INVALID_MANIFEST, field, f"{field} must be an object")
    unknown = frozenset(entry) - _CAPABILITY_ENTRY_FIELDS
    if unknown:
        # An unknown key here is where a richer-than-grant vocabulary would
        # sneak in; refusing it keeps every declaration one the store can hold.
        name = sorted(unknown)[0]
        raise ManifestValidationError(
            INVALID_MANIFEST,
            f"{field}.{name}",
            f"{field} carries unknown field {name!r}; "
            "a declaration is exactly {capability, scope}",
        )
    raw_capability = entry.get("capability")
    if not isinstance(raw_capability, str):
        raise ManifestValidationError(
            INVALID_MANIFEST,
            f"{field}.capability",
            f"{field}.capability must be a string",
        )
    try:
        capability = parse_capability(raw_capability)
    except CapabilityValueError as exc:
        raise ManifestValidationError(INVALID_MANIFEST, f"{field}.capability", str(exc)) from exc
    scope = entry.get("scope")
    if not isinstance(scope, str) or not scope:
        raise ManifestValidationError(
            INVALID_MANIFEST,
            f"{field}.scope",
            f"{field}.scope must be a project id or '*'",
        )
    pack: str | None = None
    if "pack" in entry:
        raw_pack = entry.get("pack")
        if not isinstance(raw_pack, str) or not raw_pack:
            raise ManifestValidationError(
                INVALID_MANIFEST,
                f"{field}.pack",
                f"{field}.pack must be a non-empty string when present",
            )
        pack = raw_pack
    return DeclaredCapability(capability=capability, scope=scope, pack=pack)


def _parse_pack_dependency_entry(entry: object, index: int) -> PackDependency:
    field = f"pack_dependencies[{index}]"
    if not isinstance(entry, dict):
        raise ManifestValidationError(INVALID_MANIFEST, field, f"{field} must be an object")
    unknown = frozenset(entry) - _PACK_DEPENDENCY_ENTRY_FIELDS
    if unknown:
        name = sorted(unknown)[0]
        raise ManifestValidationError(
            INVALID_MANIFEST,
            f"{field}.{name}",
            f"{field} carries unknown field {name!r}; a pack dependency is {{capability, kind?}}",
        )
    capability = entry.get("capability")
    if not isinstance(capability, str) or not capability:
        raise ManifestValidationError(
            INVALID_MANIFEST,
            f"{field}.capability",
            f"{field}.capability must be a non-empty pack capability name",
        )
    raw_kind = entry.get("kind")
    if raw_kind is None:
        return PackDependency(capability=capability)
    valid_kinds = "|".join(kind.value for kind in CapabilityKind)
    if not isinstance(raw_kind, str) or raw_kind not in {kind.value for kind in CapabilityKind}:
        raise ManifestValidationError(
            INVALID_MANIFEST,
            f"{field}.kind",
            f"{field}.kind must be one of {valid_kinds}, got {raw_kind!r}",
        )
    return PackDependency(capability=capability, kind=CapabilityKind(raw_kind))


def _parse_pack_dependencies(payload: dict) -> tuple[PackDependency, ...] | None:
    """Parse the optional ``pack_dependencies`` array, or ``None`` when absent."""
    if "pack_dependencies" not in payload:
        return None
    raw = payload["pack_dependencies"]
    if not isinstance(raw, list):
        raise ManifestValidationError(
            INVALID_MANIFEST,
            "pack_dependencies",
            "manifest field 'pack_dependencies' must be a list of {capability, kind?} entries",
        )
    return tuple(_parse_pack_dependency_entry(entry, index) for index, entry in enumerate(raw))


def _parse_publisher_signature(payload: dict) -> PublisherSignature | None:
    """Parse the optional ``publisher_signature`` object, or ``None`` when absent."""
    if "publisher_signature" not in payload:
        return None
    raw = payload["publisher_signature"]
    if not isinstance(raw, dict):
        raise ManifestValidationError(
            INVALID_MANIFEST,
            "publisher_signature",
            "manifest field 'publisher_signature' must be an object with "
            "'publisher' and 'signature'",
        )
    try:
        signature = parse_declared_signature(raw)
    except PublisherSignatureFormatError as exc:
        raise ManifestValidationError(INVALID_MANIFEST, "publisher_signature", str(exc)) from exc
    if signature is None:
        raise ManifestValidationError(
            INVALID_MANIFEST,
            "publisher_signature",
            "manifest field 'publisher_signature' must carry both 'publisher' and 'signature'",
        )
    return signature


def parse_manifest(payload: object, *, served_major: int = PUBLIC_API_MAJOR) -> AddonManifest:
    """Parse and validate a wire manifest, failing fast on the first defect.

    *served_major* is the public API major this server serves; a manifest
    targeting any other major is rejected with ``incompatible_api_major``
    because the add-on that shipped it cannot speak this server's contract.
    """
    if not isinstance(payload, dict):
        raise ManifestValidationError(INVALID_MANIFEST, "manifest", "manifest must be an object")
    unknown = frozenset(payload) - _TOP_LEVEL_FIELDS
    if unknown:
        name = sorted(unknown)[0]
        raise ManifestValidationError(
            INVALID_MANIFEST, name, f"manifest carries unknown field {name!r}"
        )
    manifest_version = payload.get("manifest_version")
    if manifest_version != MANIFEST_VERSION:
        raise ManifestValidationError(
            INVALID_MANIFEST,
            "manifest_version",
            f"manifest_version must be {MANIFEST_VERSION}, got {manifest_version!r}",
        )
    addon = _require_string(payload, "addon")
    name = _require_string(payload, "name")
    version = _require_string(payload, "version")
    api_major = payload.get("api_major")
    if not isinstance(api_major, int) or isinstance(api_major, bool) or api_major < 0:
        raise ManifestValidationError(
            INVALID_MANIFEST,
            "api_major",
            "manifest field 'api_major' must be a non-negative integer",
        )
    raw_capabilities = payload.get("capabilities")
    if not isinstance(raw_capabilities, list):
        raise ManifestValidationError(
            INVALID_MANIFEST,
            "capabilities",
            "manifest field 'capabilities' must be a list of {capability, scope} entries",
        )
    capabilities = tuple(
        _parse_capability_entry(entry, index) for index, entry in enumerate(raw_capabilities)
    )
    manifest = AddonManifest(
        addon=addon,
        name=name,
        version=version,
        api_major=api_major,
        capabilities=capabilities,
        description=_optional_string(payload, "description"),
        homepage=_optional_string(payload, "homepage"),
        pack_dependencies=_parse_pack_dependencies(payload),
        publisher_signature=_parse_publisher_signature(payload),
    )
    if manifest.api_major != served_major:
        raise ManifestValidationError(
            INCOMPATIBLE_API_MAJOR,
            "api_major",
            f"manifest targets public API major {manifest.api_major}, "
            f"but this server serves major {served_major}",
        )
    return manifest
