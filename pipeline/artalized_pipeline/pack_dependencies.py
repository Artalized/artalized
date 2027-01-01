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

"""Workspace pack dependency resolution (REQ-PLATFORM-020, REQ-PLATFORM-021,
REQ-PLATFORM-047).

Provides utilities for reading, validating, and resolving the optional
`.artalized/dependencies.json` file that workspaces use to declare which
packs they need. The declaration is workspace-owned — hand-authored and
version-controlled, never written by any deploy path (REQ-PLATFORM-021 AC-004).
The engine reads this file on project registration and
`artalized-engine install-packs` (no-`--packs`) to auto-install any missing packs.

Schema:

    {
        "packs": [
            "pack-a",
            {
                "name": "pack-b",
                "origin": "https://packs.example.com/pack-b-1.2.0.tar.gz",
                "sha256": "<64 hex characters>",
                "publisher": "<publisher id>",
                "signature": "<base64 Ed25519 signature>"
            },
            {
                "name": "pack-c",
                "git": "https://github.com/example/pack-c.git",
                "ref": "<full 40-character commit SHA>"
            },
            {
                "name": "pack-d",
                "git": "https://github.com/example/pack-d.git",
                "ref": "<full 40-character commit SHA>",
                "checkout": "../pack-d"
            }
        ]
    }

Each `packs` entry is either a bare non-empty string — a pack resolved
against the platform's own bundled packs, exactly as it always has been — or an
object carrying a `name` plus a self-contained origin saying where the pack comes
from. Mixed lists are valid. Origin parsing and fetching live in
`pack_sources`; this module owns the file, the entry shape, and the
classification of each declaration against what is already installed.

An object entry that also carries `checkout` is a *referenced* pack
(REQ-PLATFORM-070): a pack developed in its own repository and read straight from
a local checkout of it, at the path `checkout` names. It reuses the git origin's
`git` + full-commit-SHA `ref` pin, now the revision the workspace is tested
against rather than the bytes to fetch, and it is never fetched: the resolver in
`pack_resolution` reads the checkout directly.

The key is named `packs`, not `required_packs`: the list holds what the
workspace declares, and a bare entry only asserts that a first-party pack is
needed, not that anything must be fetched. A file still using the previous
`required_packs` key is refused at load with a message naming the old key, the
new key, and the edit required — a renamed key is a configuration error the
same way a malformed one is, per "Fail Fast at Startup" (REQ-PLATFORM-047).

The declaration stays content-addressed and carries no version: an entry names
the bytes it wants by digest or commit SHA, and the version lives in the pack's
own manifest. Comparing a declaration against the workspace is therefore a
comparison of pinned bytes, which `pack_installs` records per installed pack.
"""

import json
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import NamedTuple

from . import publisher_signing
from .config_root import config_root
from .pack_installs import read_pack_installs
from .pack_resolution import (
    REFERENCED_PACK_CHECKOUT_KEY,
    ReferencedPack,
    fetched_pack_root,
    fetched_pack_source,
)
from .pack_sources import PackOrigin, PackOriginError, parse_origin, parse_referenced_pack
from .pack_vendoring import is_vendored_pack
from .publisher_signing import PublisherSignature

_DEPENDENCIES_FILENAME = "dependencies.json"

# The declaration key, and the previous key it replaces (REQ-PLATFORM-047). A
# file still keyed by the old name is refused rather than silently accepted,
# so a stale declaration is caught at load instead of behaving as an empty one.
_PACKS_KEY = "packs"
_PREVIOUS_PACKS_KEY = "required_packs"

# A declared pack name is a directory name, never a path. It is joined into the
# fetch staging root and into `.artalized/packs-fetched/`, and the install
# purges the directory it resolves to, so a name carrying a separator or a `..`
# segment
# would delete and replace a directory outside the pack namespace. A bare-name
# entry was implicitly constrained by having to match an in-tree pack; an
# origin-bearing name deliberately bypasses that allowlist, so the rule is
# enforced here, at the one point every entry passes through.
_PATH_SEPARATORS = ("/", "\\", "\0")
_RESERVED_NAMES = (".", "..")


class PackDependencyError(ValueError):
    """Raised when `.artalized/dependencies.json` is malformed or unresolvable."""


class DeclaredPack(NamedTuple):
    """One resolved `packs` entry: a pack name and where it comes from.

    `origin` is None for a bare-name entry, which resolves against the platform's
    bundled packs under `<artalized_root>/packs/`, and for a referenced entry,
    which carries `reference` instead and is read from its checkout, never fetched.
    `origin` and `reference` are never both set: `read_declared_packs` is the only
    constructor of a referenced entry, and it builds one with no origin.
    """

    name: str
    origin: PackOrigin | None = None
    signature: PublisherSignature | None = None
    reference: ReferencedPack | None = None


def read_declared_packs(workspace_root: Path) -> list[DeclaredPack] | None:
    """Read the declared pack list from `.artalized/dependencies.json`.

    Returns the validated `packs` list as `DeclaredPack` entries, or
    ``None`` when the file is absent (which is permitted — absence means no
    declared dependencies).

    **Validation contract**: This function is a strict validator. It rejects any
    file that exists but lacks ``packs``, has ``packs`` set to
    a non-list, or contains an entry that is neither a non-empty string nor an
    object carrying a usable ``name`` and a well-formed origin. A file still
    keyed by the previous ``required_packs`` name is refused with a message
    naming both keys and the edit required, rather than being read as empty.
    The declaration is workspace-owned: it is hand-authored and
    version-controlled, never written by the deploy path (REQ-PLATFORM-021
    AC-004) -- vendoring (REQ-PLATFORM-037) does not edit it either, so a
    vendored pack's own entry can go on naming its old origin indefinitely.

    **Vendored-pack exception**: an entry whose name is already vendored
    (`pack_vendoring.is_vendored_pack`) still has its origin fields parsed --
    the digest/ref pin is still required so the value parses as a usable
    origin -- but its URL/repository *transport* is not validated, since that
    declaration no longer drives a fetch (`classify_declared_packs` skips a
    vendored pack before any fetch is attempted). This is what lets an
    operator vendor a pack that was originally declared over a now-disallowed
    or now-unreachable transport (e.g. a `file://` origin used only to seed
    the initial install) without having to hand-edit this file afterward.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).

    Returns:
        List of declared packs, or None if the file does not exist.

    Raises:
        PackDependencyError: If the file exists but is not valid JSON, or if
            the schema is invalid (missing `packs`, the previous
            `required_packs` key, wrong type, or an unusable array entry).
    """
    deps_path = config_root(workspace_root) / _DEPENDENCIES_FILENAME
    if not deps_path.exists():
        return None

    try:
        with deps_path.open() as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        raise PackDependencyError(f".artalized/dependencies.json is not valid JSON: {exc}") from exc

    if not isinstance(data, dict):
        raise PackDependencyError(
            ".artalized/dependencies.json must be a JSON object at the top level"
        )

    packs = data.get(_PACKS_KEY)
    if packs is None:
        if _PREVIOUS_PACKS_KEY in data:
            raise PackDependencyError(
                f".artalized/dependencies.json uses the previous '{_PREVIOUS_PACKS_KEY}' "
                f"key, which is no longer recognized; rename it to '{_PACKS_KEY}' "
                "(the entries themselves are unchanged)"
            )
        raise PackDependencyError(
            f".artalized/dependencies.json is missing required field '{_PACKS_KEY}'"
        )

    if not isinstance(packs, list):
        raise PackDependencyError(
            f".artalized/dependencies.json: '{_PACKS_KEY}' must be a JSON array"
        )

    declared = [_parse_entry(entry, index, workspace_root) for index, entry in enumerate(packs)]
    _refuse_shared_referenced_names(declared)
    return declared


def _refuse_shared_referenced_names(declared: list[DeclaredPack]) -> None:
    """Refuse a pack name that a referenced entry shares with any other entry.

    A pack name has exactly one source. Two referenced entries, or a referenced
    entry beside a fetched or bare one, would leave the resolver two answers for
    one name, so the declaration is refused naming both entries.
    """
    first_index_by_name: dict[str, int] = {}
    for index, pack in enumerate(declared):
        earlier = first_index_by_name.setdefault(pack.name, index)
        if earlier == index:
            continue
        if pack.reference is None and declared[earlier].reference is None:
            continue
        raise PackDependencyError(
            f".artalized/dependencies.json: '{_PACKS_KEY}[{earlier}]' and "
            f"'{_PACKS_KEY}[{index}]' both declare pack '{pack.name}', and one of them "
            "references a checkout; a pack name has exactly one source, so remove or "
            "rename one of the two"
        )


def _parse_entry(entry: object, index: int, workspace_root: Path) -> DeclaredPack:
    """Parse one `packs` entry into a `DeclaredPack`.

    A string is a bundled pack referenced by name. An object names a pack plus a
    self-contained origin; the origin fields themselves are parsed by
    `pack_sources`, whose message is quoted verbatim so the operator reads one
    failure that points at the exact entry.

    `workspace_root` decides one thing only: whether the entry's origin
    *transport* is enforced. A name already vendored in this workspace has its
    origin parsed but not transport-checked -- see the vendored-pack exception
    documented on `read_declared_packs`.
    """
    if isinstance(entry, str):
        if not entry.strip():
            raise PackDependencyError(
                f".artalized/dependencies.json: '{_PACKS_KEY}[{index}]' must be a non-empty string"
            )
        _validate_pack_name(entry, index)
        return DeclaredPack(name=entry)

    if not isinstance(entry, dict):
        raise PackDependencyError(
            f".artalized/dependencies.json: '{_PACKS_KEY}[{index}]' must be a non-empty "
            "string or an object declaring 'name' and an origin"
        )

    name = entry.get("name")
    if not isinstance(name, str) or not name.strip():
        raise PackDependencyError(
            f".artalized/dependencies.json: '{_PACKS_KEY}[{index}]' must declare "
            "'name' as a non-empty string"
        )

    _validate_pack_name(name.strip(), index)

    if REFERENCED_PACK_CHECKOUT_KEY in entry:
        return _parse_referenced_entry(entry, index)

    try:
        origin = parse_origin(
            entry, enforce_transport=not is_vendored_pack(workspace_root, name.strip())
        )
    except PackOriginError as exc:
        raise PackDependencyError(
            f".artalized/dependencies.json: '{_PACKS_KEY}[{index}]' (pack '{name}') {exc}"
        ) from exc

    try:
        signature = publisher_signing.parse_declared_signature(entry)
    except publisher_signing.PublisherSignatureFormatError as exc:
        raise PackDependencyError(
            f".artalized/dependencies.json: '{_PACKS_KEY}[{index}]' (pack '{name}') {exc}"
        ) from exc

    return DeclaredPack(name=name.strip(), origin=origin, signature=signature)


def _parse_referenced_entry(entry: dict, index: int) -> DeclaredPack:
    """Parse an object entry carrying `checkout` into a referenced `DeclaredPack`."""
    try:
        reference = parse_referenced_pack(entry)
    except PackOriginError as exc:
        raise PackDependencyError(
            f".artalized/dependencies.json: '{_PACKS_KEY}[{index}]' (pack '{entry['name']}') {exc}"
        ) from exc
    return DeclaredPack(name=reference.name, reference=reference)


def pack_name_problem(name: str) -> str | None:
    """Describe why *name* is not a single safe pack directory name, else None.

    The returned text continues a sentence that already quoted the name, so each
    caller prefixes it with its own context. This is the one home of the rule.
    """
    offending = next((sep for sep in _PATH_SEPARATORS if sep in name), None)
    if offending is not None:
        return f"which contains {offending!r}; a pack name is a single directory name, not a path"
    if name in _RESERVED_NAMES:
        return (
            "which is a relative-path segment; a pack name is a single directory name, not a path"
        )
    if name.startswith("-"):
        return (
            "which starts with '-'; a leading dash is read as an option by the "
            "tools a fetch shells out to and is refused"
        )
    return None


def _validate_pack_name(name: str, index: int) -> None:
    """Reject a declared pack name that is not a single safe path segment.

    Both entry forms pass through here so the rule has one home. The name is
    joined into a staging directory and into the workspace pack namespace, and
    the install purges the directory it resolves to, so a name that is a path
    rather than a segment escapes both.

    Args:
        name: The declared pack name.
        index: Position of the entry in `packs`, for the message.

    Raises:
        PackDependencyError: If the name is not a single safe path segment.
    """
    problem = pack_name_problem(name)
    if problem is not None:
        raise PackDependencyError(
            f".artalized/dependencies.json: '{_PACKS_KEY}[{index}]' declares pack name "
            f"{name!r}, {problem}"
        )


class PackDeclarationState(Enum):
    """How one declared pack stands against what the workspace holds.

    The comparison is over the *source identity* -- the digest or commit SHA
    the declaration pins -- never over the declared version. A pack author's
    version string is self-asserted, so letting it decide would make a stale
    version number a way to suppress an install of changed code that executes
    on the host.
    """

    # Origin-bearing and not installed at all: the ordinary auto-install case.
    MISSING = "missing"
    # Installed from exactly the bytes the declaration pins. Nothing to do.
    SATISFIED = "satisfied"
    # Installed from different bytes than the declaration now pins.
    MOVED = "moved"
    # Installed, but the workspace holds no record of which bytes it came
    # from, so nothing can be compared. A workspace installed before revisions
    # were recorded is in this state until its next explicit install.
    UNRECORDED = "unrecorded"
    # The declared name was vendored (REQ-PLATFORM-037): it now resolves as a
    # workspace-authored pack, not a fetched one, and no install fetches or
    # deploys it again. Checked before every other state below, since a
    # vendored pack no longer has a fetched-directory presence to classify.
    VENDORED = "vendored"
    # A referenced pack (REQ-PLATFORM-070): read from a local checkout, never
    # fetched or installed, so there is nothing to compare or install.
    REFERENCED = "referenced"


@dataclass(frozen=True)
class DeclaredPackStatus:
    """One declared pack, classified against the workspace's installed state.

    `installed_version` is read from the installed pack's own manifest rather
    than from the record, so it is answerable even for a workspace that has no
    record yet. It is None when the pack is not installed or its installed
    manifest declares no version.
    """

    declared: DeclaredPack
    state: PackDeclarationState
    installed_version: str | None = None


def _installed_pack_version(workspace_root: Path, pack_name: str) -> str | None:
    """Return the `version` an installed pack's manifest declares, or None."""
    manifest_path = fetched_pack_root(workspace_root, pack_name) / "manifest.json"
    if not manifest_path.is_file():
        return None
    try:
        with manifest_path.open() as f:
            manifest = json.load(f)
    except (OSError, json.JSONDecodeError):
        return None
    version = manifest.get("version")
    return version if isinstance(version, str) else None


def classify_declared_packs(
    declared_packs: list[DeclaredPack],
    workspace_root: Path,
    artalized_root: Path,
) -> list[DeclaredPackStatus]:
    """Classify every origin-bearing or referenced declared pack against the workspace.

    A bare-name pack is a first-party pack: it resolves against the local pack
    source (``artalized_root/packs/``) at run time and is never installed, so
    it is never classified here. It still has to *exist* there -- a name that
    resolves nowhere raises rather than being skipped silently, because a
    workspace that declares an unavailable pack is misconfigured whether or not
    anything would have been copied.

    A pack that declares an origin is compared only against what the workspace
    already holds (its pack directory and its recorded revision), never against
    a registry: the declaration already says where the pack comes from, and
    reaching that origin is the fetcher's job.

    Args:
        declared_packs: Declared packs from `packs`.
        workspace_root: Root of the target workspace (contains `.artalized/`).
        artalized_root: Root of the Artalized repository (contains `packs/`).

    Returns:
        One status per origin-bearing or referenced declared pack, in declaration
        order. A referenced pack is always `REFERENCED`: it is never installed.

    Raises:
        PackDependencyError: If a bare-name declared pack is not found in the
            local pack source (``artalized_root/packs/<name>/``), or if an
            origin-bearing entry takes a name the platform already ships.
        PackInstallIndexError: If the install index exists but cannot be read.
    """
    _refuse_unresolvable_declarations(declared_packs, artalized_root)

    installed_dir = fetched_pack_source(workspace_root)
    already_installed: set[str] = set()
    if installed_dir.is_dir():
        already_installed = {entry.name for entry in installed_dir.iterdir() if entry.is_dir()}
    recorded = read_pack_installs(workspace_root)

    statuses: list[DeclaredPackStatus] = []
    for pack in declared_packs:
        if pack.reference is not None:
            statuses.append(
                DeclaredPackStatus(declared=pack, state=PackDeclarationState.REFERENCED)
            )
            continue
        if pack.origin is None:
            continue
        if is_vendored_pack(workspace_root, pack.name):
            statuses.append(DeclaredPackStatus(declared=pack, state=PackDeclarationState.VENDORED))
            continue
        if pack.name not in already_installed:
            statuses.append(DeclaredPackStatus(declared=pack, state=PackDeclarationState.MISSING))
            continue
        installed_version = _installed_pack_version(workspace_root, pack.name)
        record = recorded.get(pack.name)
        if record is None:
            state = PackDeclarationState.UNRECORDED
        elif record.source == pack.origin.identity():
            state = PackDeclarationState.SATISFIED
        else:
            state = PackDeclarationState.MOVED
        statuses.append(
            DeclaredPackStatus(declared=pack, state=state, installed_version=installed_version)
        )
    return statuses


def resolve_missing_packs(
    declared_packs: list[DeclaredPack],
    workspace_root: Path,
    artalized_root: Path,
) -> list[DeclaredPack]:
    """Return packs from ``declared_packs`` that are not installed at all.

    The missing-only projection of `classify_declared_packs`, kept as the one
    answer to "what does an install with no selection have to fetch". A pack
    whose declaration has *moved* is deliberately not here: it is reported
    rather than silently reinstalled.

    Args:
        declared_packs: Declared packs from `packs`.
        workspace_root: Root of the target workspace (contains `.artalized/`).
        artalized_root: Root of the Artalized repository (contains `packs/`).

    Returns:
        Ordered list of origin-bearing declared packs that are not yet installed.

    Raises:
        PackDependencyError: If a bare-name declared pack is not found in the
            local pack source (``artalized_root/packs/<name>/``), or if an
            origin-bearing entry takes a name the platform already ships.
    """
    return [
        status.declared
        for status in classify_declared_packs(declared_packs, workspace_root, artalized_root)
        if status.state is PackDeclarationState.MISSING
    ]


def _refuse_unresolvable_declarations(
    declared_packs: list[DeclaredPack], artalized_root: Path
) -> None:
    """Refuse a declaration that names nothing installable before anything runs.

    Args:
        declared_packs: Declared packs from `packs`.
        artalized_root: Root of the Artalized repository (contains `packs/`).

    Raises:
        PackDependencyError: If a bare-name pack is absent from the local pack
            source, or an origin-bearing entry takes a first-party name.
    """
    packs_dir = artalized_root / "packs"
    for declared in declared_packs:
        if declared.reference is not None:
            if (packs_dir / declared.name).is_dir():
                raise PackDependencyError(
                    f"Declared pack '{declared.name}' references a checkout but takes the "
                    f"name of a pack the platform already ships ({packs_dir / declared.name}). "
                    "A pack name has exactly one source — rename the referenced pack, or "
                    "drop the entry and use the platform's."
                )
            continue
        if declared.origin is None and not (packs_dir / declared.name).is_dir():
            raise PackDependencyError(
                f"Declared pack '{declared.name}' not found in local pack source "
                f"(expected directory at {packs_dir / declared.name}). "
                "Registration aborted — verify the pack name and artalized-root, "
                "or declare an origin saying where the pack comes from."
            )
        # Refused here, before the install has done anything: a third-party pack
        # taking a first-party name is unresolvable by construction -- the
        # installed copy would be pruned as a stale platform copy on one run and
        # refused as a first-party install on the next. Saying so is the only
        # outcome that leaves the workspace intact and the fix obvious.
        if declared.origin is not None and (packs_dir / declared.name).is_dir():
            raise PackDependencyError(
                f"Declared pack '{declared.name}' takes the name of a pack the "
                f"platform already ships ({packs_dir / declared.name}). A "
                "first-party pack resolves from the platform and is never "
                "installed, so a declared pack cannot share its name — rename the "
                "declared pack, or drop the entry and use the platform's."
            )
