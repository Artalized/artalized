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

"""Project overlays of agent-context fields onto a pack pipeline (REQ-PIPELINE-120).

A project commits ``.artalized/overlays/<pack>/<pipeline>.yaml`` naming only the
delta it wants on a pack pipeline: ``mcp_servers``, ``instruction_files``,
``context_sources`` and ``tools``, at pipeline level and per node id. The engine merges the overlay onto
the resolved pipeline in memory at load time -- the pack's own file is never
written -- so the project owns no copy of the pipeline and every later upstream
change to it still arrives.

Merge rules: a node entry replaces that node's list, a pipeline entry replaces
the pipeline default, and lists are replaced, never appended.

An overlay file is read once per run: :func:`overlay_snapshot_scope` captures
every overlay file when the outermost run starts, so an edit made while the run
is in flight reaches no pipeline the run loads later. The workspace's default
agent-context file (REQ-PIPELINE-124) shares that snapshot.
"""

import contextlib
import contextvars
import functools
import hashlib
import inspect
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar, cast

import yaml

from artalized_pipeline.agent_context import (
    AgentContextError,
    resolve_mcp_servers,
    validate_context_source_names,
)
from artalized_pipeline.config_root import config_root
from artalized_pipeline.models import (
    AI_INVOKING_NODE_TYPE_NAMES,
    AI_INVOKING_NODE_TYPES,
    OVERLAY_SCOPE_NODE,
    OVERLAY_SCOPE_PIPELINE,
    AgentEnvironment,
    AppliedOverlay,
    OverlayFieldChange,
    PipelineConfig,
    PipelineNode,
    effective_context_sources,
    effective_instruction_files,
    effective_mcp_servers,
    effective_tools,
)

OVERLAYS_DIRNAME = "overlays"
OVERLAY_FILE_GLOB = "*/*.yaml"
WORKSPACE_AGENT_CONTEXT_FILENAME = "agent-context.yaml"
OVERLAY_FIELDS = ("mcp_servers", "instruction_files", "context_sources", "tools")
_AMBIENT_REFUSED_FIELDS = ("mcp_servers", "instruction_files", "context_sources")
_OVERLAY_TOP_LEVEL_KEYS = frozenset((*OVERLAY_FIELDS, "nodes"))


class PipelineOverlayError(ValueError):
    """An overlay file cannot be applied; the message names the file and the entry."""


def overlays_root(workspace_root: Path) -> Path:
    """The directory holding every project overlay of ``workspace_root``."""
    return config_root(workspace_root) / OVERLAYS_DIRNAME


def overlay_file_path(workspace_root: Path, pack: str, pipeline_name: str) -> Path:
    """The overlay file of the pipeline ``pipeline_name`` of pack ``pack``."""
    return overlays_root(workspace_root) / pack / f"{pipeline_name}.yaml"


# ---------------------------------------------------------------------------
# Per-run snapshot
# ---------------------------------------------------------------------------

_active_snapshot: contextvars.ContextVar[dict[Path, str] | None] = contextvars.ContextVar(
    "pipeline_overlay_snapshot", default=None
)


def workspace_agent_context_path(workspace_root: Path) -> Path:
    """The workspace's default agent-context file (REQ-PIPELINE-124)."""
    return config_root(workspace_root) / WORKSPACE_AGENT_CONTEXT_FILENAME


def _capture_overlay_files(workspace_root: Path) -> dict[Path, str]:
    """Read every overlay file and the workspace default agent-context file.

    The workspace default shares the overlays' per-run snapshot: both are
    project state read at pipeline load, and both must hold still for the run.
    """
    captured: dict[Path, str] = {}
    candidates = [workspace_agent_context_path(workspace_root)]
    root = overlays_root(workspace_root)
    if root.is_dir():
        candidates.extend(sorted(root.glob(OVERLAY_FILE_GLOB)))
    for candidate in candidates:
        with contextlib.suppress(OSError, UnicodeDecodeError):
            captured[candidate] = candidate.read_text(encoding="utf-8")
    return captured


@contextlib.contextmanager
def overlay_snapshot_scope(workspace_root: Path) -> Iterator[None]:
    """Freeze the workspace's overlay files for the duration of one run.

    The outermost scope captures; a nested scope (a sub-run) reuses it, so the
    whole run tree sees the overlays as they were when the run started.
    """
    if _active_snapshot.get() is not None:
        yield
        return
    token = _active_snapshot.set(_capture_overlay_files(workspace_root))
    try:
        yield
    finally:
        _active_snapshot.reset(token)


_Runner = TypeVar("_Runner", bound=Callable[..., Any])


def with_overlay_snapshot(runner: _Runner) -> _Runner:
    """Decorate a run entry point taking ``workspace_root`` with :func:`overlay_snapshot_scope`."""
    signature = inspect.signature(runner)

    @functools.wraps(runner)
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        bound = signature.bind(*args, **kwargs)
        with overlay_snapshot_scope(Path(bound.arguments["workspace_root"])):
            return runner(*args, **kwargs)

    return cast(_Runner, wrapped)


def read_overlay_text(overlay_path: Path) -> str | None:
    """The overlay file's text, or ``None`` when there is none.

    Inside a run's snapshot scope the answer is the one captured at run start.
    """
    snapshot = _active_snapshot.get()
    if snapshot is not None:
        return snapshot.get(overlay_path)
    try:
        return overlay_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None


# ---------------------------------------------------------------------------
# Parsing and validation
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _ParsedOverlay:
    pipeline_fields: dict[str, tuple[str, ...]]
    node_fields: dict[str, dict[str, tuple[str, ...]]]


def _parse_field_list(label: str, raw_value: object, display: str) -> tuple[str, ...]:
    """Parse one overlay list: a list of non-empty strings ([] means "none")."""
    if not isinstance(raw_value, list) or not all(
        isinstance(entry, str) and entry.strip() for entry in raw_value
    ):
        raise PipelineOverlayError(
            f"overlay '{display}' entry '{label}' must be a list of non-empty strings"
        )
    return tuple(entry.strip() for entry in raw_value)


def _parse_field_mapping(
    label: str, raw_mapping: object, display: str, problems: list[str]
) -> dict[str, tuple[str, ...]]:
    """Parse a mapping holding only the allowed fields, collecting every problem."""
    if not isinstance(raw_mapping, dict):
        problems.append(f"overlay '{display}' entry '{label}' must be a mapping")
        return {}
    prefix = f"{label}." if label != "<pipeline>" else ""
    parsed: dict[str, tuple[str, ...]] = {}
    for key, raw_value in raw_mapping.items():
        if key not in OVERLAY_FIELDS:
            problems.append(
                f"overlay '{display}' entry '{prefix}{key}' is not an overlayable field; "
                f"only {', '.join(OVERLAY_FIELDS)} may be set"
            )
            continue
        try:
            parsed[key] = _parse_field_list(f"{prefix}{key}", raw_value, display)
        except PipelineOverlayError as exc:
            problems.append(str(exc))
    return parsed


def _parse_overlay_collecting(text: str, display: str) -> tuple[_ParsedOverlay, list[str]]:
    """Parse overlay YAML, returning what parsed plus every problem found.

    A file that is not valid YAML or not a mapping yields an empty overlay and its
    one problem; otherwise each failing entry is reported and the rest still parse.
    """
    problems: list[str] = []
    empty = _ParsedOverlay(pipeline_fields={}, node_fields={})
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        return empty, [f"overlay '{display}' is not valid YAML: {exc}"]
    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        return empty, [f"overlay '{display}' must be a mapping"]
    pipeline_raw: dict[Any, Any] = {}
    node_fields: dict[str, dict[str, tuple[str, ...]]] = {}
    for key, value in raw.items():
        if key == "nodes":
            if not isinstance(value, dict):
                problems.append(
                    f"overlay '{display}' entry 'nodes' must be a mapping of node id to fields"
                )
                continue
            for node_id, node_raw in value.items():
                node_fields[str(node_id)] = _parse_field_mapping(
                    f"nodes.{node_id}", node_raw, display, problems
                )
        elif key in OVERLAY_FIELDS:
            pipeline_raw[key] = value
        else:
            problems.append(
                f"overlay '{display}' entry '{key}' is not an overlayable field; "
                f"only {', '.join(OVERLAY_FIELDS)} (pipeline level) and 'nodes' "
                f"(per node id) may be set"
            )
    parsed = _ParsedOverlay(
        pipeline_fields=_parse_field_mapping("<pipeline>", pipeline_raw, display, problems),
        node_fields=node_fields,
    )
    return parsed, problems


def parse_overlay(text: str, display: str) -> _ParsedOverlay:
    """Parse overlay YAML, refusing anything outside the three allowed fields."""
    parsed, problems = _parse_overlay_collecting(text, display)
    if problems:
        raise PipelineOverlayError(problems[0])
    return parsed


def _pipeline_problems(
    parsed: _ParsedOverlay, config: PipelineConfig, workspace_root: Path, display: str
) -> list[str]:
    """Every way the loaded pipeline cannot honour the parsed overlay."""
    problems: list[str] = []
    nodes_by_id = {node.id: node for node in config.nodes}
    ambient = config.agent_environment != AgentEnvironment.ISOLATED
    for node_id, fields in parsed.node_fields.items():
        node = nodes_by_id.get(node_id)
        if node is None:
            problems.append(
                f"overlay '{display}' entry 'nodes.{node_id}' names a node id pipeline "
                f"'{config.id}' does not have"
            )
        elif fields and node.type not in AI_INVOKING_NODE_TYPES:
            problems.append(
                f"overlay '{display}' entry 'nodes.{node_id}' targets a node that does not "
                f"invoke an AI tool ({AI_INVOKING_NODE_TYPE_NAMES})"
            )
    scopes = [("", parsed.pipeline_fields)] + [
        (f"nodes.{node_id}.", fields) for node_id, fields in parsed.node_fields.items()
    ]
    if ambient:
        for prefix, fields in scopes:
            for key in _AMBIENT_REFUSED_FIELDS:
                if key in fields:
                    problems.append(
                        f"overlay '{display}' entry '{prefix}{key}' is refused: pipeline "
                        f"'{config.id}' runs ambient, which already loads the project's "
                        f"configuration"
                    )
    for prefix, fields in scopes:
        if "mcp_servers" in fields and fields["mcp_servers"]:
            try:
                resolve_mcp_servers(fields["mcp_servers"], workspace_root)
            except AgentContextError as exc:
                problems.append(f"overlay '{display}' entry '{prefix}mcp_servers': {exc}")
        if "context_sources" in fields:
            try:
                validate_context_source_names(fields["context_sources"])
            except AgentContextError as exc:
                problems.append(f"overlay '{display}' entry '{prefix}context_sources': {exc}")
    return problems


def _check_overlay(
    text: str, config: PipelineConfig, workspace_root: Path, display: str
) -> tuple[_ParsedOverlay, list[str]]:
    """Parse ``text`` and check it against ``config``: the one rule set, every problem."""
    parsed, problems = _parse_overlay_collecting(text, display)
    problems.extend(_pipeline_problems(parsed, config, workspace_root, display))
    return parsed, problems


def overlay_problems(
    config: PipelineConfig, workspace_root: Path, overlay_path: Path, text: str
) -> tuple[str, ...]:
    """Every problem the overlay ``text`` has against ``config``, none when it applies.

    The engine's startup refusal raises the first of these; ``artalized doctor``
    reports all of them. Each message names the overlay file and the entry.
    """
    display = _display_path(workspace_root, overlay_path)
    _, problems = _check_overlay(text, config, workspace_root, display)
    return tuple(problems)


def _effective_by_field(config: PipelineConfig, node: PipelineNode) -> dict[str, object]:
    """The value in effect for ``node`` of each overlayable field, keyed by field name."""
    return {
        "mcp_servers": effective_mcp_servers(config, node),
        "instruction_files": effective_instruction_files(config, node),
        "context_sources": effective_context_sources(config, node),
        "tools": effective_tools(config, node),
    }


def _field_changes(
    node: PipelineNode,
    before: dict[str, object],
    after: dict[str, object],
    parsed: _ParsedOverlay,
) -> list[OverlayFieldChange]:
    """Each overlayable field whose effective value for ``node`` the overlay changed."""
    node_entries = parsed.node_fields.get(node.id, {})
    changes: list[OverlayFieldChange] = []
    for field_name in OVERLAY_FIELDS:
        if before[field_name] == after[field_name]:
            continue
        from_node = field_name in node_entries
        changes.append(
            OverlayFieldChange(
                node_id=node.id,
                field=field_name,
                entry=f"nodes.{node.id}.{field_name}" if from_node else field_name,
                scope=OVERLAY_SCOPE_NODE if from_node else OVERLAY_SCOPE_PIPELINE,
                base=cast("tuple[str, ...] | None", before[field_name]),
                effective=cast("tuple[str, ...] | None", after[field_name]),
            )
        )
    return changes


def apply_overlay_text(
    config: PipelineConfig, workspace_root: Path, overlay_path: Path, text: str
) -> AppliedOverlay:
    """Merge the overlay ``text`` onto ``config`` in memory and describe what changed.

    Raises:
        PipelineOverlayError: Naming the overlay file and entry that cannot be applied.
    """
    display = _display_path(workspace_root, overlay_path)
    parsed, problems = _check_overlay(text, config, workspace_root, display)
    if problems:
        raise PipelineOverlayError(problems[0])

    ai_nodes = [node for node in config.nodes if node.type in AI_INVOKING_NODE_TYPES]
    before = {node.id: _effective_by_field(config, node) for node in ai_nodes}
    for key, value in parsed.pipeline_fields.items():
        setattr(config, key, value)
    nodes_by_id = {node.id: node for node in config.nodes}
    for node_id, fields in parsed.node_fields.items():
        for key, value in fields.items():
            setattr(nodes_by_id[node_id], key, value)
    field_changes: list[OverlayFieldChange] = []
    for node in ai_nodes:
        field_changes.extend(
            _field_changes(node, before[node.id], _effective_by_field(config, node), parsed)
        )
    changed = tuple(dict.fromkeys(change.node_id for change in field_changes))
    field_scopes = (
        *parsed.pipeline_fields,
        *(
            f"nodes.{node_id}.{key}"
            for node_id, fields in parsed.node_fields.items()
            for key in fields
        ),
    )
    return AppliedOverlay(
        file=display,
        content_hash=hashlib.sha256(text.encode("utf-8")).hexdigest(),
        changed_node_ids=changed,
        field_scopes=tuple(field_scopes),
        field_changes=tuple(field_changes),
        pack=overlay_path.parent.name,
        pipeline=overlay_path.stem,
    )


def _display_path(workspace_root: Path, overlay_path: Path) -> str:
    """The overlay path as the workspace-relative spelling a project reads, else absolute."""
    try:
        return overlay_path.relative_to(workspace_root).as_posix()
    except ValueError:
        return overlay_path.as_posix()


def apply_project_overlay(
    config: PipelineConfig, workspace_root: Path, pack: str | None, pipeline_name: str
) -> AppliedOverlay | None:
    """Apply the overlay of ``<pack>/<pipeline_name>`` when the project committed one.

    A pipeline that belongs to no pack takes no overlay, and an overlay naming a
    pack or pipeline that is not loaded is never read.
    """
    if pack is None:
        return None
    overlay_path = overlay_file_path(workspace_root, pack, pipeline_name)
    text = read_overlay_text(overlay_path)
    if text is None:
        return None
    applied = apply_overlay_text(config, workspace_root, overlay_path, text)
    config.applied_overlay = applied
    return applied
