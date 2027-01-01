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

# Pack-listing helpers. Kept structurally identical to `pipeline/artalized_pipeline/deploy.py`
# because the server and pipeline engine are independent packages that integrate
# only through the CLI/subprocess contract (REQ-SERVER-016), not by importing each
# other's code. Any change here must be mirrored in the pipeline copy.

import json
from pathlib import Path

from artalized_pipeline.config_root import config_root

from .generated_pack_status import (
    GeneratedPackStatus,
    generated_pack_names,
    generated_pack_statuses,
)
from .pack_resolution import (
    authored_pack_source,
    fetched_pack_source,
    first_party_pack_names,
    list_personal_pack_names,
    list_referenced_pack_names,
    pack_provenance,
    personal_pack_source,
    platform_pack_source,
    referenced_pack_root,
)

# Mirrors `pack_vendoring.VENDORED_INDEX_FILENAME` (REQ-PLATFORM-037). Kept as
# a separate constant rather than a shared import: the pipeline and server
# packages integrate only through the CLI/subprocess contract, never by
# importing each other's code (see this module's own header). The server
# never vendors a pack -- vendoring is a pipeline-CLI action -- so it needs
# only this one read, not the full `pack_vendoring` module.
_VENDORED_INDEX_FILENAME = "pack-vendored.json"

# Mirrors `pack_installs.INSTALL_INDEX_FILENAME` (REQ-SECURITY-005), for the
# same reason: the server projects the engine's recorded publisher, it never
# imports `pack_installs` to read it.
_INSTALL_INDEX_FILENAME = "pack-installs.json"

_UNSIGNED_SIGNATURE = {"status": "unsigned"}
_FIRST_PARTY_SIGNATURE = {"status": "first_party"}


def _installed_pack_publishers(workspace_root: Path) -> dict[str, tuple[str, str]]:
    """Return the recorded publisher id/name of every fetched pack that has one.

    A missing or unreadable index, or a malformed entry, reads as "no
    publisher recorded" for that pack rather than raising -- this is a display
    concern (AC-004), and a degraded index must not make the whole pack
    listing unavailable. The pipeline CLI's `pack_installs.read_pack_installs`
    is the strict reader that refuses a damaged index instead.
    """
    index_path = config_root(workspace_root) / _INSTALL_INDEX_FILENAME
    if not index_path.exists():
        return {}
    try:
        with index_path.open() as f:
            document = json.load(f)
        packs = document.get("packs")
        if not isinstance(packs, dict):
            return {}
        publishers: dict[str, tuple[str, str]] = {}
        for name, entry in packs.items():
            if not isinstance(name, str) or not isinstance(entry, dict):
                continue
            publisher = entry.get("publisher")
            if not isinstance(publisher, dict):
                continue
            publisher_id = publisher.get("id")
            publisher_name = publisher.get("name")
            if isinstance(publisher_id, str) and isinstance(publisher_name, str):
                publishers[name] = (publisher_id, publisher_name)
        return publishers
    except (OSError, json.JSONDecodeError):
        return {}


def _vendored_pack_names(workspace_root: Path) -> set[str]:
    """Return the names of every vendored pack a workspace's index records.

    A missing or unreadable index reads as "no vendored packs known" rather
    than raising: this is a display concern (AC-004's "visibly marked"), and
    a degraded index must not make the whole pack listing unavailable. The
    pipeline CLI's `pack_vendoring.read_vendored_packs` is the strict reader
    that refuses a damaged index instead.
    """
    index_path = config_root(workspace_root) / _VENDORED_INDEX_FILENAME
    if not index_path.exists():
        return set()
    try:
        with index_path.open() as f:
            document = json.load(f)
        packs = document.get("packs")
        if not isinstance(packs, dict):
            return set()
        return {name for name in packs if isinstance(name, str)}
    except (OSError, json.JSONDecodeError):
        return set()


def _iter_pack_manifests(packs_dir: Path):
    """Yield `(directory_name, manifest_dict)` for every readable manifest under packs_dir.

    Directories without a manifest, or whose manifest cannot be parsed, are
    skipped silently. The iterator walks entries in sorted order so downstream
    projections are deterministic.
    """
    if not packs_dir.exists():
        return
    for entry in sorted(packs_dir.iterdir()):
        if not entry.is_dir():
            continue
        manifest = _read_manifest(entry / "manifest.json")
        if manifest is None:
            continue
        yield entry.name, manifest


def _read_manifest(manifest_path: Path) -> dict | None:
    """Return the parsed manifest at *manifest_path*, or None when absent or unreadable."""
    if not manifest_path.exists():
        return None
    try:
        with manifest_path.open() as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return None


def _iter_referenced_pack_manifests(workspace_root: Path):
    """Yield `(pack_name, manifest_dict)` for every referenced pack with a readable manifest.

    A referenced pack (REQ-PLATFORM-070) is read in place from a checkout, so it
    is neither installed nor authored in the workspace: it is a resolvable pack
    that no workspace directory listing finds.
    """
    for pack_name in list_referenced_pack_names(workspace_root):
        pack_root = referenced_pack_root(workspace_root, pack_name)
        manifest = None if pack_root is None else _read_manifest(pack_root / "manifest.json")
        if manifest is not None:
            yield pack_name, manifest


def _project_manifest(manifest: dict) -> dict | None:
    """Project a manifest to the public pack-listing shape, or None if unusable.

    The returned dict always contains `name` and contains `version`,
    `supported_artalized_version` and `description` only when the manifest
    declares them (a `description` that is a non-empty string) —
    clients detect absence via `in`, not a null sentinel.

    `version` is the pack's own revision and `supported_artalized_version` is
    the range of platforms it runs on. They answer different questions and are
    reported as separate fields, so a client never has to present one as the
    other.
    """
    name = manifest.get("name")
    if not isinstance(name, str):
        return None
    entry: dict = {"name": name}
    pack_version = manifest.get("version")
    if pack_version is not None:
        entry["version"] = pack_version
    supported = manifest.get("supported_artalized_version")
    if supported is not None:
        entry["supported_artalized_version"] = supported
    description = manifest.get("description")
    if isinstance(description, str) and description.strip():
        entry["description"] = description.strip()
    return entry


def list_installed_packs(workspace_root: Path) -> list[dict]:
    """Return the set of packs a workspace holds itself, by scanning the filesystem.

    Reads both `.artalized/packs/*/manifest.json` (authored) and
    `.artalized/packs-fetched/*/manifest.json` (fetched) in the target
    workspace and returns one entry per readable manifest, authored packs
    first. Pack directories without a manifest or whose manifest is unreadable
    are skipped silently.

    This is the *workspace-held* set: a first-party pack resolves from the
    platform and is never installed or authored (REQ-PLATFORM-031), so it does
    not appear here and cannot be removed from a workspace. Use
    `list_resolvable_packs` for the question "which packs can this workspace
    use", and `list_available_packs` for what the platform ships.

    This is the source-of-truth for AC-006 of REQ-PLATFORM-009 at the server
    layer.

    Each entry also carries `"vendored": true` (REQ-PLATFORM-037 AC-004) when
    the pack's *directory name* was vendored -- taken over from a fetched,
    origin-pinned copy into the workspace's authored namespace. The key is
    keyed by directory name, not manifest `name`, matching how the vendored
    index itself is keyed; omitted (never `false`) for every other pack, so a
    client tests for the key's presence rather than its value.

    Each entry also carries `"signature"` (REQ-SECURITY-005 AC-004):
    `{"status": "verified", "publisher_id": ..., "publisher_name": ...}` for a
    fetched pack with a recorded publisher, `{"status": "unsigned"}` for a
    fetched pack without one and for every authored/vendored pack (a vendored
    pack's bytes were modified after fetch, so it must not inherit a
    signature).

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).

    Returns:
        List of `{"name": str, "version"?: str,
        "supported_artalized_version"?: str, "vendored"?: true,
        "signature": dict}` dicts, sorted by `name`. Each optional field is
        present only when applicable.
    """
    vendored_names = _vendored_pack_names(workspace_root)
    publishers = _installed_pack_publishers(workspace_root)
    by_name: dict[str, dict] = {}
    fetched_dir = fetched_pack_source(workspace_root)
    for packs_dir in (authored_pack_source(workspace_root), fetched_dir):
        for directory_name, manifest in _iter_pack_manifests(packs_dir):
            entry = _project_manifest(manifest)
            if entry is None:
                continue
            if directory_name in vendored_names:
                entry["vendored"] = True
            is_fetched = packs_dir == fetched_dir and directory_name not in vendored_names
            publisher = publishers.get(directory_name) if is_fetched else None
            if publisher is not None:
                publisher_id, publisher_name = publisher
                entry["signature"] = {
                    "status": "verified",
                    "publisher_id": publisher_id,
                    "publisher_name": publisher_name,
                }
            else:
                entry["signature"] = _UNSIGNED_SIGNATURE
            by_name.setdefault(entry["name"], entry)
    return [by_name[name] for name in sorted(by_name)]


def list_usable_personal_pack_names() -> list[str]:
    """Return the personal packs that can be registered: those with a readable manifest.

    A personal pack whose manifest is absent or malformed is reported by
    `artalized doctor` and skipped for registration (REQ-PACK-022), rather than
    registering pipelines of a pack nothing can describe.
    """
    source = personal_pack_source()
    if source is None:
        return []
    return [
        pack_dir
        for pack_dir, manifest in _iter_pack_manifests(source)
        if not pack_dir.startswith("_") and _project_manifest(manifest) is not None
    ]


def _generated_entry(status: GeneratedPackStatus) -> dict:
    """The listing entry of one generated pack (REQ-PLATFORM-077).

    Carries `generated_by` (the generating extension), `generation_key` (the current content
    key, null when generation failed) and `generation_error` (the generator's reason, null
    when it succeeded). The signature is `unsigned`: the bytes were produced on this machine
    from this workspace's inputs, so no publisher vouches for them -- the generating
    extension's own signature is not inherited, as a vendored pack does not inherit one.
    """
    entry = _project_manifest(status.manifest or {}) or {"name": status.pack}
    entry["name"] = status.pack
    entry["signature"] = _UNSIGNED_SIGNATURE
    entry["provenance"] = "generated"
    entry["generated_by"] = status.extension
    entry["generation_key"] = status.key
    entry["generation_error"] = status.error
    return entry


def list_resolvable_packs(workspace_root: Path) -> list[dict]:
    """Return every pack a workspace can actually use, sorted by name.

    The packs installed into the workspace, the packs it references from a local
    checkout (REQ-PLATFORM-070), the packs in the operator's personal source
    (REQ-PACK-022) and the packs the running platform ships, which a workspace
    resolves without installing anything (REQ-PLATFORM-031). Each kind
    contributes nodes, contracts and declared capabilities to the workspace, so
    anything asking "what is available here" -- capability serving above all --
    has to consult every kind or a platform or referenced pack would silently
    serve nothing.

    A workspace copy of a platform pack no longer exists (the installer prunes
    it), but should one be present it wins, matching the per-file layering
    everywhere else. A referenced pack is listed after the installed ones; the
    order among the three never decides a name, because startup refuses a name
    that two sources hold (`validate_referenced_packs`).

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).

    Returns:
        List of `{"name": str, "version"?: str,
        "supported_artalized_version"?: str, "signature": dict,
        "provenance": str}` dicts, sorted by `name`. A pack resolved from the
        platform install carries `{"status": "first_party"}` -- not a signature
        claim, just a distinct display state (REQ-SECURITY-005 AC-004).
        `provenance` is the layer the pack resolves in for this workspace:
        `authored`, `referenced`, `fetched`, `generated`, `personal` or `first_party`
        (REQ-PACK-022); a workspace pack that shadows a personal or first-party
        one reports its own layer. A `generated` entry also carries `generated_by`,
        `generation_key` and `generation_error` (REQ-PLATFORM-077); the pack is
        generated on listing, and a failing generator yields `generation_error`
        rather than an exception.
    """
    resolvable: dict[str, dict] = {}
    for entry in list_installed_packs(workspace_root):
        resolvable.setdefault(entry["name"], entry)
    for _pack_name, manifest in _iter_referenced_pack_manifests(workspace_root):
        referenced_entry = _project_manifest(manifest)
        if referenced_entry is not None:
            referenced_entry["signature"] = _UNSIGNED_SIGNATURE
            resolvable.setdefault(referenced_entry["name"], referenced_entry)
    personal_source = personal_pack_source()
    if personal_source is not None:
        for pack_dir, manifest in _iter_pack_manifests(personal_source):
            if pack_dir.startswith("_"):
                continue
            personal_entry = _project_manifest(manifest)
            if personal_entry is not None:
                personal_entry["signature"] = _UNSIGNED_SIGNATURE
                resolvable.setdefault(personal_entry["name"], personal_entry)
    platform_source = platform_pack_source()
    if platform_source is not None:
        for pack_dir, manifest in _iter_pack_manifests(platform_source):
            # A leading underscore marks authoring material rather than a pack;
            # the platform's own pack source carries such a directory and it is
            # not something a workspace can resolve.
            if pack_dir.startswith("_"):
                continue
            entry = _project_manifest(manifest)
            if entry is not None:
                entry["signature"] = _FIRST_PARTY_SIGNATURE
                resolvable.setdefault(entry["name"], entry)
    generated = generated_pack_statuses(workspace_root)
    for status in generated.values():
        resolvable.setdefault(status.pack, _generated_entry(status))
    for name, entry in resolvable.items():
        if name in generated:
            continue
        provenance = pack_provenance(workspace_root, name)
        if provenance is not None:
            entry["provenance"] = provenance
    return [resolvable[name] for name in sorted(resolvable)]


def list_resolvable_pack_names(workspace_root: Path) -> list[str]:
    """Return the name of every pack namespace a workspace resolves, sorted.

    The directory-level answer to `list_resolvable_packs`'s manifest-level one.
    A pack's *pipelines* are discoverable from its directory alone -- the
    installer writes no manifest requirement into that -- so an enumeration of
    pipelines must not be gated on a readable `manifest.json`, or a pack whose
    manifest is absent or malformed would silently ship no pipelines instead of
    reporting a manifest problem.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).

    Returns:
        Sorted pack names: the workspace's installed namespaces, every pack it
        references from a local checkout, every pack in the operator's personal
        source, and every pack the running platform ships.
    """
    names = set(first_party_pack_names())
    names.update(list_personal_pack_names())
    names.update(list_referenced_pack_names(workspace_root))
    names.update(generated_pack_names(workspace_root))
    for packs_dir in (
        authored_pack_source(workspace_root),
        fetched_pack_source(workspace_root),
    ):
        if packs_dir.is_dir():
            names.update(entry.name for entry in packs_dir.iterdir() if entry.is_dir())
    return sorted(names)


def list_available_packs(artalized_root: Path) -> list[dict]:
    """Return the set of packs available for installation from an Artalized project.

    Reads `<artalized_root>/packs/*/manifest.json`. Pack directories without
    a readable manifest are skipped.

    This powers AC-008 of REQ-PLATFORM-009 at the server layer.

    Args:
        artalized_root: Root of the Artalized repository (contains `packs/`).

    Returns:
        List of `{"name": str, "version"?: str,
        "supported_artalized_version"?: str, "description"?: str}` dicts,
        sorted by `name`. Each optional field is present only when the
        manifest declares it.
    """
    packs_dir = artalized_root / "packs"
    available: list[dict] = []
    for _, manifest in _iter_pack_manifests(packs_dir):
        entry = _project_manifest(manifest)
        if entry is not None:
            available.append(entry)
    return available
