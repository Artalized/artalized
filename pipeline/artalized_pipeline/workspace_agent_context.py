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

"""A workspace's default agent context for its isolated pipelines (REQ-PIPELINE-124).

``.artalized/agent-context.yaml`` (under the workspace's config root) names the
``context_sources`` presets and ``instruction_files`` every isolated pipeline of
the workspace loads, so a project sets them once without editing a pack. The
file is the lowest level of the per-field precedence: node, then pipeline
(overlays included), then this default. It is read through the run's snapshot,
so an edit made while a run is in flight reaches no pipeline the run loads later.

The default applies to isolated pipelines only. An ambient pipeline already
loads the project's configuration, so the default is neither applied to it nor
refused on it.
"""

from dataclasses import dataclass
from pathlib import Path

import yaml

from artalized_pipeline.agent_context import AgentContextError, validate_context_source_names
from artalized_pipeline.models import AgentEnvironment, PipelineConfig
from artalized_pipeline.pipeline_overlay import (
    WORKSPACE_AGENT_CONTEXT_FILENAME,
    read_overlay_text,
    workspace_agent_context_path,
)

__all__ = [
    "WORKSPACE_AGENT_CONTEXT_FILENAME",
    "WorkspaceAgentContext",
    "WorkspaceAgentContextError",
    "apply_workspace_agent_context",
    "display_path",
    "load_workspace_agent_context",
    "parse_workspace_agent_context",
]

_ALLOWED_KEYS = ("context_sources", "instruction_files")


class WorkspaceAgentContextError(ValueError):
    """The workspace default file cannot be applied; the message names the file and the entry."""


@dataclass(frozen=True)
class WorkspaceAgentContext:
    """The parsed workspace default; ``None`` leaves that field without a default."""

    context_sources: tuple[str, ...] | None = None
    instruction_files: tuple[str, ...] | None = None


def display_path(workspace_root: Path) -> str:
    """The default file's path as a project reads it: workspace-relative, else absolute."""
    path = workspace_agent_context_path(workspace_root)
    try:
        return path.relative_to(workspace_root).as_posix()
    except ValueError:
        return path.as_posix()


def _parse_entry_list(key: str, raw_value: object, display: str) -> tuple[str, ...]:
    if not isinstance(raw_value, list) or not all(
        isinstance(entry, str) and entry.strip() for entry in raw_value
    ):
        raise WorkspaceAgentContextError(
            f"workspace agent context '{display}' entry '{key}' must be a list of non-empty strings"
        )
    return tuple(dict.fromkeys(entry.strip() for entry in raw_value))


def parse_workspace_agent_context(text: str, display: str) -> WorkspaceAgentContext:
    """Parse the default file, refusing anything but the two known fields.

    Raises:
        WorkspaceAgentContextError: Naming the file and the offending entry.
    """
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise WorkspaceAgentContextError(
            f"workspace agent context '{display}' is not valid YAML: {exc}"
        ) from exc
    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        raise WorkspaceAgentContextError(f"workspace agent context '{display}' must be a mapping")
    for key in raw:
        if key not in _ALLOWED_KEYS:
            raise WorkspaceAgentContextError(
                f"workspace agent context '{display}' entry '{key}' is not a known field; "
                f"only {', '.join(_ALLOWED_KEYS)} may be set"
            )
    parsed = {key: _parse_entry_list(key, raw[key], display) for key in _ALLOWED_KEYS if key in raw}
    if "context_sources" in parsed:
        try:
            validate_context_source_names(parsed["context_sources"])
        except AgentContextError as exc:
            raise WorkspaceAgentContextError(
                f"workspace agent context '{display}' entry 'context_sources': {exc}"
            ) from exc
    return WorkspaceAgentContext(**parsed)


def load_workspace_agent_context(workspace_root: Path) -> WorkspaceAgentContext | None:
    """The workspace default, or ``None`` when the workspace has no such file.

    Raises:
        WorkspaceAgentContextError: When the file exists and cannot be applied.
    """
    text = read_overlay_text(workspace_agent_context_path(workspace_root))
    if text is None:
        return None
    return parse_workspace_agent_context(text, display_path(workspace_root))


def apply_workspace_agent_context(config: PipelineConfig, workspace_root: Path) -> None:
    """Set the workspace default on an isolated ``config``; do nothing on an ambient one."""
    if config.agent_environment != AgentEnvironment.ISOLATED:
        return
    default = load_workspace_agent_context(workspace_root)
    if default is None:
        return
    config.workspace_context_sources = default.context_sources
    config.workspace_instruction_files = default.instruction_files
