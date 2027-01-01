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

"""Read-only walk of a run tree for contracts a profile sends to mock workflows (REQ-BUG-030).

A run has one binding profile and every pipeline it reaches resolves on it. This walk answers,
for the launch notice, whether that profile maps any contract reached in the tree (the
top-level pipeline, every ``pipeline`` node at any depth and the watchdog repair pipeline) into
the ``mock`` pseudo-pack. It reuses the engine's own binding loader and contract resolution,
and never raises: anything the engine's startup validation would refuse is left to it.
"""

from pathlib import Path

from .binding import (
    MOCK_WORKFLOW_PACK,
    Binding,
    BindingValidationError,
    list_binding_profiles,
    load_binding,
    resolve_contract_reference,
)
from .engine import (
    PipelineStartupError,
    _contract_nodes,
    _resolve_pipeline_path,
    load_pipeline_config,
)
from .models import NodeType, PipelineConfig
from .pack_resolution import pack_of_pipeline_path


def _load_reached_pipeline(workspace_root: Path, path: Path) -> PipelineConfig | None:
    """Load the pipeline at *path* with its owning pack stamped, or None when it cannot load."""
    try:
        config = load_pipeline_config(path, workspace_root=workspace_root)
    except (PipelineStartupError, OSError):
        return None
    config.pack = pack_of_pipeline_path(workspace_root, path)
    return config


def _binding_for_profile(
    workspace_root: Path, config: PipelineConfig, profile: str
) -> Binding | None:
    """The binding *config* ships for *profile*, or None when it ships none that applies."""
    available = list_binding_profiles(workspace_root, config.id, config.pack)
    binding = None
    if profile in available:
        try:
            binding = load_binding(workspace_root, config.id, profile, config.pack)
        except BindingValidationError:
            binding = None
    return binding


def _maps_a_contract_to_mock(config: PipelineConfig, binding: Binding | None) -> bool:
    """Whether any contract node of *config* resolves into the mock pseudo-pack."""
    if binding is None:
        return False
    references = (
        resolve_contract_reference(node.contract, config.pack, binding)
        for node in _contract_nodes(config)
        if node.contract is not None
    )
    return any(
        reference is not None and reference.startswith(f"{MOCK_WORKFLOW_PACK}:")
        for reference in references
    )


def _called_pipeline_names(config: PipelineConfig) -> list[str]:
    """Names of the pipelines *config* calls: ``pipeline`` nodes, watchdog repair and integration.

    The integration pipeline is started by the server as a run of its own on the same profile
    (REQ-BUG-030 D-6), and the engine validates it under that profile, so the walk reaches it too.
    """
    names = [
        node.pipeline_node_config.name
        for node in config.nodes
        if node.type == NodeType.PIPELINE and node.pipeline_node_config
    ]
    watchdog = config.watchdog
    if watchdog is not None and watchdog.enabled and watchdog.pipeline:
        names.append(watchdog.pipeline)
        if watchdog.integration:
            names.append(watchdog.integration)
    return names


def run_tree_reaches_mock_workflows(
    workspace_root: Path, pipeline_path: Path, profile: str
) -> bool:
    """Whether *profile* maps a contract reached from *pipeline_path* into the mock pseudo-pack."""
    pending = [pipeline_path]
    visited: set[Path] = set()
    reached = False
    while pending and not reached:
        path = pending.pop()
        if path in visited:
            continue
        visited.add(path)
        config = _load_reached_pipeline(workspace_root, path)
        if config is None:
            continue
        reached = _maps_a_contract_to_mock(
            config, _binding_for_profile(workspace_root, config, profile)
        )
        for name in _called_pipeline_names(config):
            called_path = _resolve_pipeline_path(workspace_root, name)
            if called_path is not None:
                pending.append(called_path)
    return reached
