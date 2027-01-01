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

"""Replay preflight: refusals, environment, fidelity and dispatch class (REQ-PIPELINE-108).

`preflight` decides whether a recorded node execution can be replayed and, when
it can, returns the `ReplayPlan` the worker executes. It only reads: no run,
row or file is created before the plan is accepted, so a caller can refuse a
launch before creating anything (AC-007).
"""

import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from artalized_pipeline.assistant_backends.registry import resolve_backend_for_execution
from artalized_pipeline.binding import Binding
from artalized_pipeline.model_mapping import ModelMappingError, load_model_mapping, resolve_model
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode, SideEffects
from artalized_pipeline.replay_environment import (
    RecordedToolResult,
    extract_recorded_tool_results,
)
from artalized_pipeline.replay_fidelity import (
    ROUTE_MOCK,
    ROUTE_RECORDED,
    FidelityReport,
    initial_fidelity,
)
from artalized_pipeline.replay_refusal import REFUSAL_CODES, ReplayRefused
from artalized_pipeline.replay_snapshot import (
    PART_ABSENT,
    PART_PRESENT,
    PART_PRUNED,
    ReplaySnapshot,
    load_snapshot,
)
from artalized_pipeline.stub_paths import mock_bound_skills

__all__ = [
    "REFUSAL_CODES",
    "DispatchClass",
    "ReplayPlan",
    "ReplayRefused",
    "classify_dispatch",
    "preflight",
]

DispatchClass = Literal["sampled", "single"]

_STRUCTURAL_TYPES = (
    NodeType.START,
    NodeType.WATCH,
    NodeType.MERGE,
    NodeType.FAN_OUT,
    NodeType.PIPELINE,
)
_TERMINAL_STATUSES = ("completed", "failed", "cancelled")
_ALWAYS_SAMPLED_TYPES = (NodeType.AGENT, NodeType.REVIEW)
_ALWAYS_SINGLE_TYPES = (NodeType.SCRIPT,)


@dataclass(frozen=True)
class ReplayPlan:
    """What the replay worker executes, decided by `preflight`."""

    source_node_run_id: str
    node_id: str
    snapshot: ReplaySnapshot
    side_effects: SideEffects
    dispatch: DispatchClass
    external_route: str | None
    recorded_tool_results: tuple[RecordedToolResult, ...]
    fidelity: FidelityReport


def _binding_invokes_ai_tool(resolved_binding: Binding | None) -> bool:
    """True when the binding's `ai_tool` runs a real session rather than an in-process stand-in."""
    ai_tool = resolved_binding.ai_tool if resolved_binding is not None else None
    invokes = False
    if ai_tool:
        invokes = resolve_backend_for_execution(ai_tool).capabilities.execution != "in_process"
    return invokes


def classify_dispatch(node: PipelineNode, resolved_binding: Binding | None) -> DispatchClass:
    """Return how many samples a replay of *node* takes (D-8).

    `agent` and `review` nodes are `sampled` (N per side). An `agent_router` node is
    `sampled` only when its resolved binding invokes an AI tool and `single`
    when the binding is an in-process stand-in. `script` nodes
    are `single`.

    Raises:
        ReplayRefused: `structural_node` for a structural node type.
    """
    if node.type in _STRUCTURAL_TYPES:
        raise ReplayRefused(
            "structural_node",
            f"node '{node.id}' is a '{node.type.value}' node; structural nodes cannot be replayed",
        )
    dispatch: DispatchClass
    if node.type in _ALWAYS_SAMPLED_TYPES:
        dispatch = "sampled"
    elif node.type in _ALWAYS_SINGLE_TYPES:
        dispatch = "single"
    else:
        dispatch = "sampled" if _binding_invokes_ai_tool(resolved_binding) else "single"
    return dispatch


def _source_status(conn: sqlite3.Connection, node_run_id: str) -> str | None:
    row = conn.execute("SELECT status FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
    return row[0] if row is not None else None


def _refuse_unusable_snapshot(snapshot: ReplaySnapshot | None, node_id: str) -> ReplaySnapshot:
    """Return the snapshot, or raise the refusal for a missing, pruned or partial one."""
    if snapshot is None:
        raise ReplayRefused(
            "no_replay_snapshot",
            f"no replay snapshot: the execution of node '{node_id}' predates snapshot capture",
        )
    pruned_parts = sorted(
        name for name, part in snapshot.parts.items() if part.state == PART_PRUNED
    )
    if snapshot.pruned or pruned_parts:
        named = ", ".join(pruned_parts) if pruned_parts else "all parts"
        raise ReplayRefused(
            "snapshot_pruned", f"the replay snapshot of node '{node_id}' was pruned: {named}"
        )
    if snapshot.parts["rendered_prompt"].state != PART_PRESENT:
        raise ReplayRefused(
            "no_replay_snapshot",
            f"no replay snapshot of the rendered prompt of node '{node_id}' was captured",
        )
    return snapshot


def _current_model(node: PipelineNode, workspace_root: Path | None) -> str | None:
    """The model id the node's tier resolves to now, or `None` when it cannot be resolved."""
    resolved: str | None = None
    if node.model and workspace_root is not None:
        try:
            resolved = resolve_model(node.model, load_model_mapping(workspace_root))
        except ModelMappingError:
            resolved = None
    return resolved


def _mock_profile_available(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    workspace_root: Path | None,
    pipeline_path: Path | None,
) -> bool:
    available = False
    if node.type == NodeType.AGENT and workspace_root is not None and pipeline_path is not None:
        bound = mock_bound_skills(
            workspace_root, pipeline_path, pipeline_config.id, pipeline_config.pack
        )
        available = node.id in bound
    return available


def _external_route(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    recorded: list[RecordedToolResult],
    workspace_root: Path | None,
    pipeline_path: Path | None,
) -> str:
    """Choose how an `external` node's calls are answered, or refuse; never live."""
    route: str
    if recorded:
        route = ROUTE_RECORDED
    elif _mock_profile_available(node, pipeline_config, workspace_root, pipeline_path):
        route = ROUTE_MOCK
    else:
        raise ReplayRefused(
            "external_without_recorded_responses",
            f"node '{node.id}' declares external side effects but its execution recorded no "
            "tool results and the pipeline offers no 'mock' binding profile for it; "
            "an external node is never replayed live",
        )
    return route


def preflight(
    conn: sqlite3.Connection,
    blob_root: Path,
    source_node_run_id: str,
    pipeline_config: PipelineConfig,
    node: PipelineNode,
    *,
    workspace_root: Path | None = None,
    pipeline_path: Path | None = None,
) -> ReplayPlan:
    """Validate that *source_node_run_id* can be replayed and return the plan for it.

    `workspace_root` and `pipeline_path` locate the model mapping and the
    `mock` binding profile; without them a model substitution cannot be
    detected and the mock route is unavailable.

    Raises:
        ReplayRefused: with a `reason_code` from `REFUSAL_CODES`.
    """
    binding = Binding(
        pipeline=pipeline_config.id,
        profile=pipeline_config.binding_profile,
        ai_tool=pipeline_config.ai_tool or None,
    )
    dispatch = classify_dispatch(node, binding)
    status = _source_status(conn, source_node_run_id)
    if status is not None and status not in _TERMINAL_STATUSES:
        raise ReplayRefused(
            "source_not_terminal",
            f"the execution of node '{node.id}' is still {status}; replay a finished execution",
        )
    snapshot = _refuse_unusable_snapshot(
        load_snapshot(conn, blob_root, source_node_run_id), node.id
    )
    if node.side_effects == SideEffects.WORKSPACE and (
        snapshot.parts["execution_root_commit"].state == PART_ABSENT
    ):
        raise ReplayRefused(
            "workspace_commit_unavailable",
            f"the execution of node '{node.id}' recorded no execution-root commit",
        )
    recorded = (
        extract_recorded_tool_results(snapshot.parts["invocation_transcript"].value or [])
        if node.side_effects == SideEffects.EXTERNAL
        else []
    )
    route = (
        _external_route(node, pipeline_config, recorded, workspace_root, pipeline_path)
        if node.side_effects == SideEffects.EXTERNAL
        else None
    )
    fidelity = initial_fidelity(
        snapshot,
        current_model=_current_model(node, workspace_root),
        invokes_model=node.type != NodeType.SCRIPT,
        external_route=route,
        recorded_result_count=len(recorded),
    )
    return ReplayPlan(
        source_node_run_id=source_node_run_id,
        node_id=node.id,
        snapshot=snapshot,
        side_effects=node.side_effects,
        dispatch=dispatch,
        external_route=route,
        recorded_tool_results=tuple(recorded),
        fidelity=fidelity,
    )
