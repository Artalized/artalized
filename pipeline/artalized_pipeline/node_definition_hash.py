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

"""Stable node identity and definition hash for the node-history list (REQ-SERVER-039).

The identity names a node definition independent of any run
(`<pack>:<pipeline>/<node_id>`); the definition hash fingerprints everything
that decides what the node does, so two executions share a hash exactly when
they ran the same definition. Both are pure functions with no I/O beyond
reading the asset files they are handed.
"""

from __future__ import annotations

import dataclasses
import enum
import hashlib
import json
from collections.abc import Mapping
from pathlib import Path

WORKSPACE_PACK_NAME = "workspace"
# Opt-in fields left out while undeclared, so adding one does not change the
# hash of every definition that already exists.
_OMITTED_WHEN_NONE = frozenset({"optional_instruction_files", "prompt_file"})
# Fields that only decide how a client draws the node, never what it does.
_DISPLAY_ONLY = frozenset({"group"})


def compute_node_identity(pack: str | None, pipeline: str, node_id: str) -> str:
    """Return `<pack>:<pipeline>/<node_id>`; a pack-less node uses `workspace`."""
    return f"{pack or WORKSPACE_PACK_NAME}:{pipeline}/{node_id}"


def _canonicalise(value: object) -> object:
    """Reduce a node definition to JSON-serialisable, order-independent data."""
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            field.name: _canonicalise(getattr(value, field.name))
            for field in dataclasses.fields(value)
            if field.name not in _DISPLAY_ONLY
            and not (field.name in _OMITTED_WHEN_NONE and getattr(value, field.name) is None)
        }
    if isinstance(value, enum.Enum):
        return _canonicalise(value.value)
    if isinstance(value, Mapping):
        return {str(key): _canonicalise(item) for key, item in value.items()}
    if isinstance(value, (set, frozenset)):
        return sorted(str(_canonicalise(item)) for item in value)
    if isinstance(value, (list, tuple)):
        return [_canonicalise(item) for item in value]
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return repr(value)


def compute_definition_hash(
    node_def: object,
    wrapper: object,
    assets: Mapping[str, Path],
    binding: object,
) -> str:
    """Return the SHA-256 hex digest of a node's full definition.

    Folds in the node definition, its wrapper, the bytes of every referenced
    asset (a missing asset contributes a marker, so its appearance changes the
    hash) and the resolved binding, over canonical sorted-key JSON.

    *assets* maps a location-independent name (for example
    `script:workspace:run.sh`) to the file read for it. Only that name enters
    the hash, never the absolute path, so the same definition hashes the same
    in every workspace, worktree or checkout location.
    """
    asset_digests = {}
    for name, asset_path in assets.items():
        try:
            asset_digests[name] = hashlib.sha256(Path(asset_path).read_bytes()).hexdigest()
        except OSError:
            asset_digests[name] = "missing"
    payload = {
        "node": _canonicalise(node_def),
        "wrapper": _canonicalise(wrapper),
        "assets": asset_digests,
        "binding": _canonicalise(binding),
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
