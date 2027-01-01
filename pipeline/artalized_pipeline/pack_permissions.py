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

"""Which permissions of the owner a pack's steps ask for, and which of them it still lacks.

A pack from others is not usable until the owner allowed all of them, so they are asked for once,
when the pack is installed or at the latest before a run of it starts. Signing commits is not
among them: a step cannot declare that it signs, and a pack without that grant gets an error that
names it.
"""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

import yaml

from .assistant_backends import get_backend, registered_backend_names
from .claude_login_trust import pack_needs_no_login_grant
from .credential_sources import lookup_credential_source
from .engine import (
    _LLM_INVOKING_NODE_TYPES,
    PipelineStartupError,
    _calls_messages_api,
    _resolve_pipeline_path,
    _unvalidated_ai_tool,
    load_pipeline_config,
)
from .models import PipelineConfig, PipelineNode
from .pack_capabilities import DEFAULT_CAPABILITY_BINDING_PROFILE
from .pack_capability_grants import (
    GENERATED_EXECUTABLES_CAPABILITY,
    OAUTH_SESSION_CAPABILITY,
    REPOSITORIES_CAPABILITY,
    pack_holds_capability,
    pack_holds_exact_capability,
)
from .pack_resolution import PackResolutionError, pack_of_pipeline_path, resolve_pack_directory
from .runner import _declared_generated_executables


@dataclass(frozen=True)
class PackPermission:
    """One capability the steps of a pack ask for, and whether the pack holds it."""

    capability: str
    granted: bool


@dataclass(frozen=True)
class MissingPackPermissions:
    """A pack that cannot be used yet, and the capabilities it lacks."""

    pack: str
    capabilities: tuple[str, ...]


def pack_permissions(
    workspace_root: Path, pack: str, db_path: Path | None
) -> tuple[PackPermission, ...]:
    """The permissions the pipelines of *pack* ask for, with those they call, in a fixed order."""
    try:
        directory = resolve_pack_directory(workspace_root, pack, "pipelines")
    except PackResolutionError:
        directory = None
    files = sorted(directory.glob("*.y*ml")) if directory is not None else []
    asked: set[str] = set()
    for path, config in _reachable_pipelines(workspace_root, files):
        for node in config.nodes:
            asked.update(_asked_by_step(workspace_root, path, config, node))
    if pack_needs_no_login_grant(workspace_root, pack):
        asked.discard(OAUTH_SESSION_CAPABILITY)
    return tuple(
        PackPermission(capability, _holds(db_path, pack, capability))
        for capability in sorted(asked)
    )


def missing_permissions_for_run(
    workspace_root: Path, pipeline_path: Path, db_path: Path | None
) -> MissingPackPermissions | None:
    """The first pack from others that a run of this pipeline uses without its permissions, or None.

    A run acts with the grants of its own pack, also in the pipelines it calls. Only when the owner
    trusts that pack already do the called packs answer for themselves.
    """
    own = pack_of_pipeline_path(workspace_root, pipeline_path)
    if own is not None and not pack_needs_no_login_grant(workspace_root, own):
        packs = [own]
    else:
        called = (
            pack_of_pipeline_path(workspace_root, path)
            for path, _ in _reachable_pipelines(workspace_root, [pipeline_path])
        )
        packs = [
            pack
            for pack in dict.fromkeys(called)
            if pack is not None and not pack_needs_no_login_grant(workspace_root, pack)
        ]
    for pack in packs:
        missing = tuple(
            permission.capability
            for permission in pack_permissions(workspace_root, pack, db_path)
            if not permission.granted
        )
        if missing:
            return MissingPackPermissions(pack, missing)
    return None


def _holds(db_path: Path | None, pack: str, capability: str) -> bool:
    holds = (
        pack_holds_exact_capability
        if capability == GENERATED_EXECUTABLES_CAPABILITY
        else pack_holds_capability
    )
    return holds(db_path, pack, capability)


def _reachable_pipelines(
    workspace_root: Path, paths: Iterable[Path]
) -> Iterator[tuple[Path, PipelineConfig]]:
    """Each of *paths* and every pipeline they call, once. A file that cannot be read is left out."""
    pending = list(paths)
    visited: set[Path] = set()
    while pending:
        path = pending.pop(0)
        if path.resolve() in visited:
            continue
        visited.add(path.resolve())
        try:
            config = load_pipeline_config(path, workspace_root=workspace_root)
            called = [
                _resolve_pipeline_path(workspace_root, node.pipeline_node_config.name)
                for node in config.nodes
                if node.pipeline_node_config
            ]
        except (PipelineStartupError, PackResolutionError, OSError, ValueError, yaml.YAMLError):
            # Such a pipeline cannot start either, and its run says why.
            continue
        pending.extend(found for found in called if found is not None)
        yield path, config


def _asked_by_step(
    workspace_root: Path, path: Path, config: PipelineConfig, node: PipelineNode
) -> Iterator[str]:
    if node.type in _LLM_INVOKING_NODE_TYPES and not _calls_messages_api(node):
        ai_tool = _unvalidated_ai_tool(
            config, path, workspace_root, DEFAULT_CAPABILITY_BINDING_PROFILE
        )
        if ai_tool in registered_backend_names() and get_backend(ai_tool).needs_pack_login_grant(
            workspace_root
        ):
            yield OAUTH_SESSION_CAPABILITY
    if node.capabilities is None:
        return
    for name in node.capabilities.credentials:
        source = lookup_credential_source(name)
        if source is not None:
            yield source.pack_capability
    if node.capabilities.repositories:
        yield REPOSITORIES_CAPABILITY
    if _declared_generated_executables(node):
        yield GENERATED_EXECUTABLES_CAPABILITY
