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

"""The one place `.artalized/dependencies.json` is written from the server.

`pipeline/artalized_pipeline/pack_dependencies.py` documents the file as
workspace-owned: hand-authored and version-controlled, never written by the
deploy path (REQ-PLATFORM-021 AC-004). That guarantee is about the *installer*
-- fetching and deploying a pack never mutates the declaration that drove it.
It says nothing about the file being un-editable by the workspace's own owner;
declaring a third-party pack through the project UI is the same act as
declaring it by hand in a text editor, just typed and validated at the API
boundary instead. This module is that typed edit surface, used only by the
`install_third_party_pack` and `remove_pack` verbs in `api.py` -- an explicit
user action, never an install side effect.

Entry shape mirrors `pack_dependencies.read_declared_packs`: a bare string
names a bundled pack, an object carries `name` plus one origin kind. Only the
object form is ever written here (`install_third_party_pack` always declares
an origin); a bare-name entry is only ever removed, matching the
`git-ops`-style declaration a workspace may already hand-author.
"""

import json
from pathlib import Path

from artalized_pipeline.config_root import config_root

_DEPENDENCIES_FILENAME = "dependencies.json"

# Mirrors `pack_dependencies._PACKS_KEY` / `_PREVIOUS_PACKS_KEY` (REQ-PLATFORM-047).
# Kept as separate constants rather than a shared import: the pipeline and
# server packages integrate only through the CLI/subprocess contract, never by
# importing each other's code (see `packs.py` header).
_PACKS_KEY = "packs"
_PREVIOUS_PACKS_KEY = "required_packs"


class PackDependencyDeclarationError(ValueError):
    """Raised when `.artalized/dependencies.json` cannot be safely rewritten."""


def _dependencies_path(workspace_root: Path) -> Path:
    return config_root(workspace_root) / _DEPENDENCIES_FILENAME


def _entry_name(entry: object) -> str | None:
    """Return the declared name of one `packs` entry, or None if unusable."""
    if isinstance(entry, str):
        return entry
    if isinstance(entry, dict):
        name = entry.get("name")
        return name if isinstance(name, str) else None
    return None


def _read_document(workspace_root: Path) -> dict:
    """Read `.artalized/dependencies.json` as a mutable document.

    A missing file reads as an empty declaration rather than an error: nothing
    has been declared yet, which is exactly the state a first third-party
    install starts from. An existing file that is not valid JSON, not a JSON
    object, or whose `packs` is not an array is refused rather than
    silently overwritten -- this module edits an existing declaration, it does
    not repair a malformed one. A file still keyed by the previous
    `required_packs` name is refused the same way `pack_dependencies.
    read_declared_packs` refuses it, rather than being edited into a document
    that carries both keys.
    """
    path = _dependencies_path(workspace_root)
    if not path.exists():
        return {_PACKS_KEY: []}

    try:
        with path.open() as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        raise PackDependencyDeclarationError(
            f".artalized/dependencies.json is not valid JSON: {exc}"
        ) from exc

    if not isinstance(data, dict):
        raise PackDependencyDeclarationError(
            ".artalized/dependencies.json must be a JSON object at the top level"
        )

    if _PACKS_KEY not in data and _PREVIOUS_PACKS_KEY in data:
        raise PackDependencyDeclarationError(
            f".artalized/dependencies.json uses the previous '{_PREVIOUS_PACKS_KEY}' "
            f"key, which is no longer recognized; rename it to '{_PACKS_KEY}' "
            "(the entries themselves are unchanged)"
        )

    packs = data.setdefault(_PACKS_KEY, [])
    if not isinstance(packs, list):
        raise PackDependencyDeclarationError(
            f".artalized/dependencies.json: '{_PACKS_KEY}' must be a JSON array"
        )
    return data


def _write_document(workspace_root: Path, data: dict) -> None:
    path = _dependencies_path(workspace_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        json.dump(data, f, indent=2)
        f.write("\n")


def declared_pack_names(workspace_root: Path) -> set[str]:
    """Names of every pack `.artalized/dependencies.json` currently declares."""
    data = _read_document(workspace_root)
    return {name for name in (_entry_name(entry) for entry in data[_PACKS_KEY]) if name is not None}


def add_required_pack_entry(workspace_root: Path, entry: dict) -> bool:
    """Append one object-form entry to `packs`.

    Returns whether the entry was added. A name already declared -- in either
    entry form -- is left untouched and reported as not added: this function
    refuses to shadow an existing declaration rather than silently duplicating
    or overwriting it.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).
        entry: The object-form entry to add; must carry a `name` key.

    Raises:
        PackDependencyDeclarationError: If the existing file cannot be read.
    """
    data = _read_document(workspace_root)
    name = entry["name"]
    if name in {_entry_name(existing) for existing in data[_PACKS_KEY]}:
        return False
    data[_PACKS_KEY].append(entry)
    _write_document(workspace_root, data)
    return True


def remove_required_pack_entry(workspace_root: Path, pack_name: str) -> bool:
    """Remove the `packs` entry named *pack_name*, if one is declared.

    Returns whether an entry was removed. A workspace with no
    `.artalized/dependencies.json`, or one that does not declare the pack, is a
    no-op: not every installed pack was ever declared -- a bundled pack
    installed directly by name need not be, so removing it here has nothing to
    undo in the declaration.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).
        pack_name: Bare name of the pack to undeclare.

    Raises:
        PackDependencyDeclarationError: If the existing file cannot be read.
    """
    path = _dependencies_path(workspace_root)
    if not path.exists():
        return False

    data = _read_document(workspace_root)
    before = data[_PACKS_KEY]
    after = [entry for entry in before if _entry_name(entry) != pack_name]
    if len(after) == len(before):
        return False
    data[_PACKS_KEY] = after
    _write_document(workspace_root, data)
    return True
