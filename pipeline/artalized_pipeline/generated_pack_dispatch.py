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

"""Dispatch-time check of the runtime files a generated pack's node executes."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path

from .models import PipelineNode
from .pack_resolution import current_generated_pack_keys

# The runtime-path digests each generated pack of the enclosing run recorded at its start,
# entered by the run scope next to the pack's key so a node dispatch reads no database.
_RUNTIME_DIGESTS: ContextVar[Mapping[str, Mapping[str, str]]] = ContextVar(
    "generated_runtime_digests", default={}
)


class GeneratedRuntimePathChanged(Exception):
    """A runtime file of a generated pack differs from the one the run started with."""


@contextmanager
def generated_runtime_digest_scope(digests: Mapping[str, Mapping[str, str]]) -> Iterator[None]:
    """Run the body checking generated nodes against the recorded *digests* of each pack."""
    token = _RUNTIME_DIGESTS.set({**_RUNTIME_DIGESTS.get(), **digests})
    try:
        yield
    finally:
        _RUNTIME_DIGESTS.reset(token)


def _strings_of(value: object) -> list[str]:
    """Return every string reachable through *value*'s dataclass fields, lists and mappings."""
    if isinstance(value, str):
        return [value]
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return [text for item in vars(value).values() for text in _strings_of(item)]
    if isinstance(value, dict):
        return [text for item in value.values() for text in _strings_of(item)]
    if isinstance(value, (list, tuple, set, frozenset)):
        return [text for item in value for text in _strings_of(item)]
    return []


def _paths_the_node_uses(node: PipelineNode, recorded: Mapping[str, str]) -> list[str]:
    """Return the recorded runtime paths *node* names, or all of them when it names none."""
    haystack = "\n".join(_strings_of(node))
    named = [path for path in recorded if path in haystack]
    return named or list(recorded)


def check_generated_runtime_paths(
    node: PipelineNode, pipeline_pack: str | None, directory: Path
) -> None:
    """Refuse *node* when a runtime path it executes changed since its run started.

    Only a node of a generated pack the run pinned is checked. Each runtime path the node
    names (all declared ones when it names none) is hashed in *directory*, the directory the
    node works in, and compared with the digest the run recorded at start.

    The generation inputs and the content key are deliberately never compared here: most
    linked worktrees lack the gitignored inputs, so a key comparison would refuse almost
    every worktree run. This is a conscious exception to Fail Fast at Startup, because what
    a generated node actually executes is the runtime-path content of its own directory.

    Raises:
        GeneratedRuntimePathChanged: When a runtime path differs; names the path, the
            recorded digest and the found digest (or `missing`).
    """
    if pipeline_pack is None or pipeline_pack not in current_generated_pack_keys():
        return
    recorded = _RUNTIME_DIGESTS.get().get(pipeline_pack)
    if recorded is None:
        return
    # generated_packs depends on the engine, which imports the runner that calls this module.
    from .generated_packs import runtime_path_digest

    for path in _paths_the_node_uses(node, recorded):
        found = runtime_path_digest(directory, path)
        if found != recorded[path]:
            raise GeneratedRuntimePathChanged(
                f"node '{node.id}' of generated pack '{pipeline_pack}' refused: runtime path "
                f"'{path}' changed since its run started "
                f"(recorded {recorded[path]}, found {found})"
            )
