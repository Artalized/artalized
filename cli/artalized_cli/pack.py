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

"""Shared request builders and response types for per-pack sandbox capability
grants (REQ-SECURITY-004).

A different grant subject than ``artalized_cli.addon``: the principal here is
a *pack* an ``agent`` node's pipeline was installed from, not a connected
add-on identity, so there is no ``identity``/``scope`` dimension -- only which
pack holds which sandbox capability. Kept in its own module for the same
reason the server keeps the two grant tables separate: reusing the add-on
grant vocabulary here would misrepresent what the grant means.
"""

import json
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.config_root import config_root

# The pack-capability values the server accepts today. Kept here so the CLI
# can reject a typo locally with the same wording rather than paying a round
# trip.
PACK_CAPABILITIES: tuple[str, ...] = (
    "oauth_session",
    "git_signing",
    "github_session",
    "generated_executables",
    "repositories",
)

GRANT_RESPONSE_TYPES: tuple[str, ...] = ("pack_grant_added", "error")
REVOKE_RESPONSE_TYPES: tuple[str, ...] = ("pack_grant_revoked", "error")
LIST_GRANTS_RESPONSE_TYPES: tuple[str, ...] = ("pack_grants", "error")
REGISTER_RESPONSE_TYPES: tuple[str, ...] = ("pack_registration_accepted", "error")
STATUS_RESPONSE_TYPES: tuple[str, ...] = ("pack_registration_status", "error")
ADD_RESPONSE_TYPES: tuple[str, ...] = ("packs_installed", "error")

# The fields of a catalog entry's ``origin`` block that ``artalized pack add`` forwards
# verbatim to the server's ``install_third_party_pack`` verb: one origin kind
# (artifact ``origin``+``sha256`` or git ``git``+``ref``) and an optional
# ``publisher``/``signature`` pair, so a signed pack stays signed once declared.
_ORIGIN_FIELDS: tuple[str, ...] = ("origin", "sha256", "git", "ref", "publisher", "signature")
_PIN_FIELDS_BY_KIND: tuple[tuple[str, str], ...] = (("origin", "sha256"), ("git", "ref"))
_DEPENDENCIES_FILENAME = "dependencies.json"


class DependenciesFileError(ValueError):
    """Raised when ``.artalized/dependencies.json`` exists but cannot be read as a declaration."""


@dataclass(frozen=True)
class PackGrantEntry:
    """One sandbox capability grant held by a pack.

    ``pack`` is ``None`` for an unqualified grant, which covers any target
    pack including a workspace-local (no-pack) pipeline.
    """

    pack: str | None
    capability: str
    granted_at: str


def build_grant_request(pack: str | None, capability: str) -> dict:
    """Build the ``pack_grant_add`` payload.

    ``pack`` is omitted entirely when not given, so the server applies its own
    unqualified default rather than a client-side one.
    """
    message = {"type": "pack_grant_add", "capability": capability}
    if pack is not None:
        message["pack"] = pack
    return message


def build_revoke_request(pack: str | None, capability: str) -> dict:
    """Build the ``pack_grant_revoke`` payload.

    ``pack`` must match what the grant was created with -- omitting it targets
    the unqualified grant, never a pack-qualified one held for the same
    capability.
    """
    message = {"type": "pack_grant_revoke", "capability": capability}
    if pack is not None:
        message["pack"] = pack
    return message


def build_list_grants_request(pack: str | None = None) -> dict:
    """Build the ``list_pack_grants`` payload.

    Omitting ``pack`` lists every pack-capability grant on the server.
    """
    message: dict = {"type": "list_pack_grants"}
    if pack is not None:
        message["pack"] = pack
    return message


def build_register_request(
    project_id: str, packs: list[str], expected_ref: str | None = None
) -> dict:
    """Build the ``register_pack`` payload for the ``artalized pack register`` verb.

    The server acknowledges at once and registers in the background (REQ-CLI-038),
    so the request never outlasts the CLI's server timeout however large the pack
    is. ``expected_ref`` asserts the commit the pack's checkout is at: the server
    refuses a mismatch before registering anything, it never moves the checkout.
    """
    message: dict = {"type": "register_pack", "project_id": project_id, "packs": list(packs)}
    if expected_ref is not None:
        message["expected_ref"] = expected_ref
    return message


def build_deploy_request(project_id: str, pack: str, ref: str) -> dict:
    """Build the ``deploy_pack`` payload: move the pack's checkout to ``ref``, register, pin."""
    return {"type": "deploy_pack", "project_id": project_id, "pack": pack, "ref": ref}


def build_status_request(registration_id: str) -> dict:
    """Build the ``pack_registration_status`` payload that follows one registration."""
    return {"type": "pack_registration_status", "registration_id": registration_id}


def build_add_request(project_id: str, name: str, origin: dict) -> dict:
    """Build the ``install_third_party_pack`` payload for the ``artalized pack add`` verb.

    The server's existing install verb writes the pinned ``.artalized/dependencies.json``
    entry and installs the pack through the same fetch-and-verify path as a
    hand-written declaration, rolling the entry back when the install is refused;
    ``add`` is the CLI's way of sending it from a catalog entry's origin block,
    not a second writer. Only the origin and signature fields are forwarded.
    """
    message: dict = {"type": "install_third_party_pack", "project_id": project_id, "name": name}
    message.update({field: origin[field] for field in _ORIGIN_FIELDS if field in origin})
    return message


def find_declared_pack(workspace_root: Path, name: str) -> object | None:
    """Return the ``packs`` entry of ``.artalized/dependencies.json`` named ``name``, if any.

    A missing file declares nothing. The entry is returned as written: a bare
    string for a bundled pack, an object for an origin-pinned one.

    Raises:
        DependenciesFileError: The file exists but is not valid JSON or has no ``packs`` list.
    """
    path = config_root(workspace_root) / _DEPENDENCIES_FILENAME
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise DependenciesFileError(f"{path} is not readable JSON: {exc}") from exc
    packs = data.get("packs") if isinstance(data, dict) else None
    if not isinstance(packs, list):
        raise DependenciesFileError(f"{path} must be an object with a 'packs' list")
    for entry in packs:
        declared_name = entry if isinstance(entry, str) else (entry or {}).get("name")
        if declared_name == name:
            return entry
    return None


def declaration_matches_pin(declared: object, origin: dict) -> bool:
    """Whether an existing ``packs`` entry already pins the origin and digest (or ref) given.

    A bare-string entry names a bundled pack and pins nothing, so it never matches.
    Signature fields are not part of the pin: the same origin and digest is the
    same pack whether or not a publisher signature rides along.
    """
    if not isinstance(declared, dict):
        return False
    for locator_field, pin_field in _PIN_FIELDS_BY_KIND:
        if locator_field in origin:
            return declared.get(locator_field) == origin.get(locator_field) and declared.get(
                pin_field
            ) == origin.get(pin_field)
    return False


def parse_grants_response(payload: dict) -> list[PackGrantEntry]:
    """Convert a ``pack_grants`` payload into typed entries."""
    return [
        PackGrantEntry(
            pack=raw.get("pack"),
            capability=raw["capability"],
            granted_at=raw["granted_at"],
        )
        for raw in payload.get("grants", [])
    ]
