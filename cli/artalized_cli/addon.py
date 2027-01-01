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

"""Shared request builders and response types for the governed add-on surface.

Admitting an add-on and scoping what it may do are data operations on a running
server, so they are expressed as WebSocket verbs like every other admin surface.
Keeping the payload construction here (rather than inline in the subcommand
handlers) is the same seam the allowlist surface uses: any second surface that
grows later emits byte-identical messages for the same logical operation.
"""

from dataclasses import dataclass

# Scope value meaning "every workspace". Mirrors the server's GLOBAL_SCOPE
# sentinel; a grant on it satisfies any workspace, and the reverse never holds.
GLOBAL_SCOPE: str = "*"

# The capability values the server accepts. Kept here so the CLI can reject a
# typo locally with the same wording rather than paying a round trip.
CAPABILITIES: tuple[str, ...] = ("read", "trigger", "write")


# Response message types the CLI awaits, paired with the request that triggers
# them. ``"error"`` is always included so one call resolves both the success and
# the structured-rejection responses.
REGISTER_RESPONSE_TYPES: tuple[str, ...] = ("addon_registered", "error")
UNREGISTER_RESPONSE_TYPES: tuple[str, ...] = ("addon_unregistered", "error")
RELEASE_RESPONSE_TYPES: tuple[str, ...] = ("addon_released", "error")
LIST_RESPONSE_TYPES: tuple[str, ...] = ("addons", "error")
GRANT_RESPONSE_TYPES: tuple[str, ...] = ("addon_grant_added", "error")
REVOKE_RESPONSE_TYPES: tuple[str, ...] = ("addon_grant_revoked", "error")
LIST_GRANTS_RESPONSE_TYPES: tuple[str, ...] = ("addon_grants", "error")
LIST_PACK_DEPENDENCIES_RESPONSE_TYPES: tuple[str, ...] = (
    "addon_pack_dependencies",
    "error",
)
CREDENTIAL_REVOKE_RESPONSE_TYPES: tuple[str, ...] = (
    "addon_credential_revoked",
    "error",
)


# The connection profile's own schema revision, deliberately distinct from the
# public API major: the profile is a consumed artifact whose shape may need to
# move independently of the wire contract, and an add-on has to have something
# to pin.
CONNECTION_PROFILE_VERSION: int = 1

# The profile's fields, split by whether a consumer may rely on their presence.
# The public-API pair is optional because it is an additive field on the
# registration reply: a server that predates it yields a profile without it.
CONNECTION_PROFILE_REQUIRED_FIELDS: tuple[str, ...] = (
    "profile_version",
    "addon",
    "label",
    "credential",
    "endpoint",
)
CONNECTION_PROFILE_OPTIONAL_FIELDS: tuple[str, ...] = (
    "public_api_version",
    "public_api_major",
)


@dataclass(frozen=True)
class AddonEntry:
    """One identity in the server's add-on namespace.

    ``withdrawn_at`` is set for an identity an operator has withdrawn. It is
    listed rather than hidden because a withdrawn identity cannot connect at
    all -- as an add-on or as a first-party user -- until the operator either
    re-registers it or releases it.
    """

    identity: str
    label: str
    added_at: str
    withdrawn_at: str | None = None
    publisher_status: str = "unsigned"
    publisher_name: str | None = None

    @property
    def state(self) -> str:
        return "withdrawn" if self.withdrawn_at else "active"


@dataclass(frozen=True)
class GrantEntry:
    """One capability grant held by an add-on identity.

    ``pack`` is ``None`` for an unqualified grant and a pack name for one
    narrowed to a pack's provenance (REQ-SERVER-033).
    """

    capability: str
    scope: str
    granted_at: str
    pack: str | None = None


def build_register_request(identity: str, label: str | None, manifest: dict | None = None) -> dict:
    """Build the ``addon_register`` payload.

    ``label`` is omitted rather than sent empty when the caller gives none, so
    the server applies its own default instead of persisting a blank name.
    ``manifest`` is the add-on's capability request; the server validates it
    before any side effect and stores it without granting anything.
    """
    message = {"type": "addon_register", "identity": identity}
    if label:
        message["label"] = label
    if manifest is not None:
        message["manifest"] = manifest
    return message


def build_unregister_request(identity: str) -> dict:
    return {"type": "addon_unregister", "identity": identity}


def build_release_request(identity: str) -> dict:
    """Build the ``addon_release`` payload.

    Separate from withdrawal on purpose: releasing is the one operation that
    hands an identity back to ordinary first-party use, and the server refuses
    it for an identity that is still an active add-on.
    """
    return {"type": "addon_release", "identity": identity}


def build_list_request() -> dict:
    return {"type": "list_addons"}


def build_grant_request(
    identity: str, capability: str, scope: str, pack: str | None = None
) -> dict:
    """Build the ``addon_grant_add`` payload.

    ``pack`` is omitted entirely when not given, so the server applies its own
    unqualified default (REQ-SERVER-033 AC-001) rather than a client-side one.
    """
    message = {
        "type": "addon_grant_add",
        "identity": identity,
        "capability": capability,
        "scope": scope,
    }
    if pack is not None:
        message["pack"] = pack
    return message


def build_revoke_request(
    identity: str,
    capability: str | None,
    scope: str | None,
    pack: str | None = None,
) -> dict:
    """Build the ``addon_grant_revoke`` payload.

    Omitting both ``capability`` and ``scope`` is the kill switch: the server
    revokes every grant the identity holds. The fields are left out of the
    payload entirely rather than sent as null, because their absence is what
    selects that branch. ``pack`` must match what the grant was created with
    -- omitting it targets the unqualified grant, never a pack-qualified one
    held alongside it for the same capability and scope.
    """
    message = {"type": "addon_grant_revoke", "identity": identity}
    if capability is not None:
        message["capability"] = capability
    if scope is not None:
        message["scope"] = scope
    if pack is not None:
        message["pack"] = pack
    return message


def build_list_grants_request(identity: str) -> dict:
    return {"type": "list_addon_grants", "identity": identity}


def build_list_pack_dependencies_request(identity: str) -> dict:
    """Build the ``list_addon_pack_dependencies`` payload.

    Re-runs the prerequisite check registration performed, against the scope and
    installed packs of the moment. It changes nothing -- no re-registration, no
    credential rotation -- so it is safe to run as often as an operator likes.
    """
    return {"type": "list_addon_pack_dependencies", "identity": identity}


def build_credential_revoke_request(identity: str) -> dict:
    """Build the ``addon_credential_revoke`` payload.

    Revokes only the registration-issued credential: the identity stays
    registered with its manifest and grants, and re-registering issues a fresh
    credential.
    """
    return {"type": "addon_credential_revoke", "identity": identity}


def build_connection_profile(payload: dict, endpoint: str) -> dict:
    """Render an ``addon_registered`` reply as a connection profile document.

    The profile is the pairing artifact an operator hands to an add-on: the one
    place the credential exists in plaintext, joined to the endpoint it was
    issued from and the contract version that endpoint serves. It is a
    *rendering* of the registration reply, not a retrieval path -- the server
    keeps only a digest, so this document can only ever be produced at the
    moment of registration.

    The two public-API fields are omitted rather than nulled when the reply does
    not carry them: they are additive fields within the major, so a server that
    predates them yields a profile without them, exactly as the documented
    shape says.

    An empty ``endpoint`` is refused rather than emitted: a credential paired
    with nothing is the exact failure this artifact exists to prevent, and a
    well-formed document with a blank endpoint would hide it from every
    consumer.
    """
    if not endpoint:
        raise ValueError(
            "a connection profile requires the endpoint the credential was issued from"
        )
    profile = {
        "profile_version": CONNECTION_PROFILE_VERSION,
        "addon": payload["identity"],
        "label": payload.get("label") or payload["identity"],
        "credential": payload["credential"],
        "endpoint": endpoint,
    }
    for field in CONNECTION_PROFILE_OPTIONAL_FIELDS:
        if payload.get(field) is not None:
            profile[field] = payload[field]
    return profile


def parse_list_response(payload: dict) -> list[AddonEntry]:
    """Convert an ``addons`` payload into typed entries."""
    entries = []
    for raw in payload.get("addons", []):
        publisher = raw.get("publisher") or {"status": "unsigned"}
        entries.append(
            AddonEntry(
                identity=raw["identity"],
                label=raw.get("label") or raw["identity"],
                added_at=raw["added_at"],
                withdrawn_at=raw.get("withdrawn_at"),
                publisher_status=publisher.get("status", "unsigned"),
                publisher_name=publisher.get("name"),
            )
        )
    return entries


def parse_grants_response(payload: dict) -> list[GrantEntry]:
    """Convert an ``addon_grants`` payload into typed entries."""
    return [
        GrantEntry(
            capability=raw["capability"],
            scope=raw["scope"],
            granted_at=raw["granted_at"],
            pack=raw.get("pack"),
        )
        for raw in payload.get("grants", [])
    ]
