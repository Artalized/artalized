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

"""Record of which revision of each pack a workspace actually installed.

A pack's installed `manifest.json` already answers "which version is installed".
What it cannot answer is "which bytes did the declaration ask for when that
version was installed" -- the digest or commit SHA the workspace pinned. Without
it, an install can only compare directory names, so a declaration that moved to
a new artifact reports "nothing to do".

This module keeps that missing half beside the packs: one workspace-level index
mapping each installed pack to the version its manifest declared and the source
identity (`sha256:<digest>` or `git:<commit>`) the install resolved. The
identity is what the install compares; the version is what the *report* is
phrased in. That split is deliberate -- a pack author's version string is
self-asserted and untrusted, so it never decides whether bytes are written.

The index is a workspace-level file rather than a per-pack record for the same
reason the artifact ownership index is: a pack-local file is purged along with
the pack namespace on every reinstall, which is exactly the wrong lifetime for
a record that has to survive into the next install to be compared against.

This module is the index store only. The comparison policy that consumes it
lives with the rest of the declaration handling in `pack_dependencies`.
"""

import json
from dataclasses import dataclass
from pathlib import Path

from .config_root import config_root
from .pack_resolution import fetched_pack_source


class PackInstallIndexError(Exception):
    """Raised when the install index exists but cannot be interpreted.

    Distinct from an absent index, which is the ordinary state of a workspace
    installed before installed revisions were recorded. A pack with no record
    reads as "revision unknown" and is reinstalled from its declaration, which
    is safe. An index that is present but unreadable is refused instead:
    installs rewrite it, so a degraded read would be persisted and would erase
    every other pack's recorded revision.
    """


# Recovery guidance appended to every refusal that names a damaged index.
INDEX_REMEDY = (
    "Repair the file to keep every pack's recorded revision. Deleting it "
    "instead makes every installed pack's revision unknown, so the next "
    "install re-fetches and reinstalls each declared pack rather than "
    "reporting it as already satisfied."
)

# Name of the index inside the workspace's `.artalized/` directory.
INSTALL_INDEX_FILENAME = "pack-installs.json"

# Schema version stamped into the index. A reader that does not recognise the
# version refuses to interpret the document rather than guessing at its shape,
# because the install rewrites the index and a guess would be persisted.
INSTALL_INDEX_VERSION = 1


@dataclass(frozen=True)
class PackInstallRecord:
    """What the index remembers about one installed pack.

    Args:
        version: The `version` the installed pack's manifest declared.
        source: The identity of the bytes the install resolved --
            `sha256:<64 hex>` for an artifact origin, `git:<40 hex>` for a git
            origin. This is the authoritative half: a change here reinstalls,
            whatever the version says.
    """

    version: str
    source: str
    publisher_id: str | None = None
    publisher_name: str | None = None


def install_index_path(workspace_root: Path) -> Path:
    """Return the path of the install index inside a workspace.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).

    Returns:
        Path to `.artalized/pack-installs.json`, whether or not it exists.
    """
    return config_root(workspace_root) / INSTALL_INDEX_FILENAME


def read_pack_installs(workspace_root: Path) -> dict[str, PackInstallRecord]:
    """Return the recorded revision of every pack installed in a workspace.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).

    Returns:
        Mapping of pack name to its record. Empty when the index does not exist.

    Raises:
        PackInstallIndexError: If the index exists but is unreadable, is not a
            JSON object, carries an unrecognised schema version, or holds an
            entry that is not a version/source pair.
    """
    index_path = install_index_path(workspace_root)
    if not index_path.exists():
        return {}
    try:
        with index_path.open() as f:
            document = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        raise PackInstallIndexError(
            f"The pack install index at {index_path} cannot be read: {exc}. {INDEX_REMEDY}"
        ) from exc
    if not isinstance(document, dict):
        raise PackInstallIndexError(
            f"The pack install index at {index_path} is not a JSON object. {INDEX_REMEDY}"
        )
    schema_version = document.get("version")
    if schema_version != INSTALL_INDEX_VERSION:
        raise PackInstallIndexError(
            f"The pack install index at {index_path} declares schema version "
            f"{schema_version!r}; this Artalized understands version "
            f"{INSTALL_INDEX_VERSION}. Install with a matching Artalized version "
            "rather than letting an older one overwrite the index."
        )
    packs = document.get("packs")
    if not isinstance(packs, dict):
        raise PackInstallIndexError(
            f"The pack install index at {index_path} has no 'packs' object. {INDEX_REMEDY}"
        )
    records: dict[str, PackInstallRecord] = {}
    for name, entry in packs.items():
        version = entry.get("version") if isinstance(entry, dict) else None
        source = entry.get("source") if isinstance(entry, dict) else None
        if not isinstance(name, str) or not isinstance(version, str) or not isinstance(source, str):
            raise PackInstallIndexError(
                f"The pack install index at {index_path} holds a malformed entry "
                f"({name!r}: {entry!r}); every entry must map a pack name to an "
                f"object with a string 'version' and 'source'. {INDEX_REMEDY}"
            )
        publisher_id, publisher_name = _read_publisher(entry, index_path, name)
        records[name] = PackInstallRecord(
            version=version,
            source=source,
            publisher_id=publisher_id,
            publisher_name=publisher_name,
        )
    return records


def _read_publisher(entry: dict, index_path: Path, name: str) -> tuple[str | None, str | None]:
    """Return the optional `publisher` object's id/name, or (None, None) when absent.

    Additive: a record written before this field existed reads as absent, never
    as malformed. A present-but-unusable `publisher` object is refused, the same
    way the rest of the entry is, rather than silently dropped.
    """
    publisher = entry.get("publisher")
    if publisher is None:
        return None, None
    publisher_id = publisher.get("id") if isinstance(publisher, dict) else None
    publisher_name = publisher.get("name") if isinstance(publisher, dict) else None
    if not isinstance(publisher_id, str) or not isinstance(publisher_name, str):
        raise PackInstallIndexError(
            f"The pack install index at {index_path} holds a malformed 'publisher' "
            f"object for pack {name!r} ({publisher!r}); it must have a string 'id' "
            f"and 'name'. {INDEX_REMEDY}"
        )
    return publisher_id, publisher_name


def write_pack_installs(workspace_root: Path, records: dict[str, PackInstallRecord]) -> None:
    """Persist the recorded revision of every installed pack.

    A record whose pack namespace no longer exists under
    `.artalized/packs-fetched/` is dropped rather than written, so a pack the
    operator deleted by hand -- or one the first-party prune removed -- stops
    claiming a revision the workspace no longer holds. That keeps the index
    self-healing without any caller having to remember to clear it.

    Names are written in sorted order so an install that changes nothing
    produces a byte-identical file and the index stays reviewable as a diff.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).
        records: Mapping of pack name to the record to persist for it.
    """
    index_path = install_index_path(workspace_root)
    index_path.parent.mkdir(parents=True, exist_ok=True)
    packs_dir = fetched_pack_source(workspace_root)
    packs: dict[str, dict] = {}
    for name in sorted(records):
        if not (packs_dir / name).is_dir():
            continue
        record = records[name]
        entry: dict = {"version": record.version, "source": record.source}
        if record.publisher_id is not None and record.publisher_name is not None:
            entry["publisher"] = {"id": record.publisher_id, "name": record.publisher_name}
        packs[name] = entry
    document = {"version": INSTALL_INDEX_VERSION, "packs": packs}
    with index_path.open("w") as f:
        json.dump(document, f, indent=2)
