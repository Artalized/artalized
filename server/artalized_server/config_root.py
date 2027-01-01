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
"""Server-side access to the engine's config-root resolver.

The resolver is defined once in `artalized_pipeline.config_root`; this module
gives mirrored server modules the same relative import their engine twins use.
"""

from pathlib import Path

from artalized_pipeline.config_root import (
    DEFAULT_CONFIG_DIRNAME,
    config_root,
    default_config_root,
)

__all__ = [
    "LOGICAL_CONFIG_PREFIX",
    "config_root",
    "engine_config_root_args",
    "is_within_workspace_or_config_root",
    "logical_config_remainder",
    "resolve_logical_config_path",
]

# The logical address clients use for a project's configuration directory. It is
# an address, not a location: `resolve_logical_config_path` maps it to wherever
# the workspace's config root actually lives.
LOGICAL_CONFIG_PREFIX = DEFAULT_CONFIG_DIRNAME


def logical_config_remainder(address: str) -> str | None:
    """Return the part of a logical `.artalized` address below the root, else None.

    `.artalized` names the root itself (remainder ``""``) and `.artalized/<rest>`
    names something beneath it. Any other address is workspace-relative.
    """
    if address == LOGICAL_CONFIG_PREFIX:
        return ""
    prefix = f"{LOGICAL_CONFIG_PREFIX}/"
    if address.startswith(prefix):
        return address[len(prefix) :]
    return None


def resolve_logical_config_path(workspace_root: str | Path, address: str) -> Path:
    """Map a workspace-relative address to its on-disk location, unchecked.

    A logical `.artalized/<rest>` address lands under `config_root(workspace)`;
    any other address is joined onto the workspace. This is the one mapping the
    read side (`pipeline_yaml_path`) and every write handler share. Containment
    is the caller's concern.
    """
    remainder = logical_config_remainder(address)
    if remainder is None:
        return Path(workspace_root) / address
    return config_root(workspace_root) / remainder


def engine_config_root_args(workspace_root: str | Path) -> list[str]:
    """Return the global engine flag for an external root, else nothing.

    Default-root workspaces yield no flag so their argv stays unchanged. The flag
    is global, so it belongs before the engine subcommand.
    """
    resolved = config_root(workspace_root)
    if resolved == default_config_root(workspace_root):
        return []
    return ["--config-root", str(resolved)]


def is_within_workspace_or_config_root(target: Path, workspace_root: str | Path) -> bool:
    """Report whether *target* lies inside the workspace or its config root.

    A project with an external config root keeps its pipelines, bindings and
    packs outside the workspace, so the workspace alone is no longer the
    boundary for what the project owns.
    """
    resolved_target = target.resolve()
    return any(
        resolved_target.is_relative_to(boundary.resolve())
        for boundary in (Path(workspace_root), config_root(workspace_root))
    )
