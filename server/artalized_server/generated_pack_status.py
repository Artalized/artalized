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

"""The state of each generated pack of a workspace, as the server reports and reconciles it.

A workspace that declares a generating extension has one generated pack per generator. The
server asks for its current key through the resolver (generating on demand, so a pack is
listed before any run), and turns a failed generation into a per-pack error instead of an
exception: one broken generator never hides another pack's entry or blocks its registration.
"""

import json
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.generated_packs import GenerationError

from .pack_resolution import _generator_owners, generated_pack_root

_MANIFEST_FILENAME = "manifest.json"


@dataclass(frozen=True)
class GeneratedPackStatus:
    """One generated pack: its extension, its current key, or why it could not be produced."""

    pack: str
    extension: str
    key: str | None
    error: str | None
    manifest: dict | None


def generated_pack_names(workspace_root: Path) -> list[str]:
    """Return the generated pack names the workspace declares, without generating anything.

    Discovery is the resolver's own, memoized and tolerant of a dependencies file it cannot
    read: such a workspace declares no generator as far as the server is concerned, and the
    declaration error is reported where the declaration is validated.
    """
    return sorted(_generator_owners(workspace_root))


def _read_manifest(key_directory: Path) -> dict | None:
    try:
        manifest = json.loads((key_directory / _MANIFEST_FILENAME).read_text())
    except (OSError, ValueError):
        return None
    return manifest if isinstance(manifest, dict) else None


def _status_of(workspace_root: Path, pack: str, extension: str) -> GeneratedPackStatus:
    try:
        key_directory = generated_pack_root(workspace_root, pack)
    except GenerationError as error:
        return GeneratedPackStatus(pack, extension, None, str(error), None)
    if key_directory is None:
        return GeneratedPackStatus(pack, extension, None, "the pack did not resolve", None)
    return GeneratedPackStatus(
        pack, extension, key_directory.name, None, _read_manifest(key_directory)
    )


def generated_pack_statuses(workspace_root: Path) -> dict[str, GeneratedPackStatus]:
    """Return the status of every generated pack of the workspace, by pack name.

    Generates the current key of each when it is absent. A failing generator yields a status
    carrying the generator's reason (the message a refused run carries too) and never raises;
    a declaration the workspace cannot discover yields no statuses.
    """
    owners = _generator_owners(workspace_root)
    return {
        pack: _status_of(workspace_root, pack, owner.extension) for pack, owner in owners.items()
    }
