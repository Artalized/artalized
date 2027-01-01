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

"""Discovery of the contracts available in a workspace.

A pipeline node's `contract: <name>` field resolves through one pack-scoped
namespace per pack, plus a flat workspace-level override (REQ-PLATFORM-046):
`contract_file_path` in `pipeline/artalized_pipeline/binding.py` checks the
flat `.artalized/contracts/<name>.json` override first, then the resolving
pack's own `contracts/<name>.json`. Listing both layers here -- rather than
just the flat one -- is what lets an operator discover a pack-qualified
`<pack>:<name>` contract before writing it into a pipeline.

- The flat `.artalized/contracts/` override, listed by its bare file stem:
  this is the one deliberate way a workspace-level file shadows every pack's
  copy of that name (AC-004), so it is listed the same way, unqualified.
- Every pack's own `contracts/` directory (authored, fetched, and first-party
  under the platform pack source), listed as `<pack>:<stem>` -- one entry per
  pack that ships a contract of that name, since two packs may now ship the
  same filename and resolve independently (AC-001).

The contract's file stem is its canonical name (mirroring how the engine's own
`load_contract` falls back to the file stem when a contract declares no
internal `name` field -- e.g. the `noop` pack's `pass`/`echo`). A file that
cannot be parsed as a JSON object is skipped silently, matching the
tolerant-skip convention of `packs.py`'s manifest scanning.
"""

import json
from pathlib import Path

from .pack_resolution import (
    list_pack_names,
    list_workspace_artifacts,
    resolve_pack_directory,
    resolve_workspace_artifact,
)

CONTRACTS_DIRNAME = ".artalized/contracts"

# The workspace-global directory name, as `pack_resolution` addresses it.
CONTRACTS_ARTIFACT_DIR = "contracts"


def _describe_contract(path: Path) -> str | None:
    """Return a contract file's `description`, or None if it cannot be read.

    None covers every reason a file is not a usable contract: unreadable,
    malformed JSON, or a JSON value that is not an object. The caller skips
    the entry silently rather than surfacing a parse failure through a
    discovery listing.
    """
    try:
        with path.open() as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(data, dict):
        return None
    description = data.get("description")
    return description if isinstance(description, str) else ""


def list_workspace_contracts(workspace_root: Path) -> list[dict]:
    """Return every contract resolvable in a workspace, by name and description.

    Args:
        workspace_root: Root of the target workspace (contains `.artalized/`).

    Returns:
        List of `{"name": str, "description": str}` dicts, sorted by name. A
        flat-override entry's `name` is the bare file stem; a pack-scoped
        entry's `name` is `<pack>:<stem>`. `description` is `""` when the
        contract declares none.
    """
    contracts: list[dict] = []
    for filename in list_workspace_artifacts(workspace_root, CONTRACTS_ARTIFACT_DIR):
        if not filename.endswith(".json"):
            continue
        entry = resolve_workspace_artifact(workspace_root, CONTRACTS_ARTIFACT_DIR, filename)
        if entry is None:
            continue
        description = _describe_contract(entry)
        if description is None:
            continue
        contracts.append({"name": entry.stem, "description": description})

    for pack_name in list_pack_names(workspace_root):
        pack_dir = resolve_pack_directory(workspace_root, pack_name, CONTRACTS_ARTIFACT_DIR)
        if pack_dir is None:
            continue
        for entry in sorted(pack_dir.iterdir()):
            if not entry.is_file() or entry.suffix != ".json":
                continue
            description = _describe_contract(entry)
            if description is None:
                continue
            contracts.append({"name": f"{pack_name}:{entry.stem}", "description": description})

    return sorted(contracts, key=lambda c: c["name"])
