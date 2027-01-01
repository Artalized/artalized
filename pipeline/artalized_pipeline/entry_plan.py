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

"""The entry plan, its refusal codes and the probe time limit (REQ-PIPELINE-136).

This module holds data only and imports no engine code, so the planner, the
validator, the probe executor, the server and the CLI can all share it.

Two code namespaces exist on purpose (D-11): `EntryPlanRefusal` is carried in an
error `code`, and the per-node reuse reasons of `run_continuation.REASON_CODES`
are carried in a decision's `reason`. `session_unavailable` and
`region_incomplete` appear in both; the namespace always travels beside the code.
"""

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

# The probe's wall-clock limit. A probe runs before its run does, while a client waits for the
# answer, so it keeps a limit although a step has none. The executor takes the limit as a
# parameter; the server publishes this value to its clients.
STATE_PROBE_TIMEOUT_SECONDS: float = 3600

# The key of the pipeline's own scope in a record of probe results; a called pipeline's
# scope is keyed by the calling node's id.
PIPELINE_PROBE_SCOPE = ""

ORIGIN_RECORDED = "recorded"
ORIGIN_PROBE = "probe"
ORIGIN_CALLER = "caller"
ENTRY_PLAN_ORIGINS: tuple[str, ...] = (ORIGIN_RECORDED, ORIGIN_PROBE, ORIGIN_CALLER)


class EntryPlanRefusal(str, Enum):
    """Why a request to start from an entry plan is refused; carried in an error `code`."""

    UNKNOWN_NODE = "unknown_node"
    NOT_CLOSED = "not_closed"
    MISSING_UPSTREAM_OUTPUT = "missing_upstream_output"
    INVALID_OUTPUT = "invalid_output"
    SESSION_UNAVAILABLE = "session_unavailable"
    REGION_INCOMPLETE = "region_incomplete"
    PROBE_FAILED = "probe_failed"
    PROBE_CHANGED_WORKSPACE = "probe_changed_workspace"
    PROBE_INVALID = "probe_invalid"
    STATE_CONTRADICTION = "state_contradiction"
    ENTRY_UNDECIDED = "entry_undecided"
    NO_STATE_PROBE = "no_state_probe"
    WORK_EXISTS = "work_exists"


@dataclass(frozen=True)
class EntryPlanError:
    """One refusal of an entry plan: a documented code, the node it names and why."""

    code: EntryPlanRefusal
    node: str
    message: str
    reader: str | None = None
    key: str | None = None

    def to_dict(self) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "code": self.code.value,
            "node": self.node,
            "message": self.message,
        }
        if self.reader is not None:
            entry["reader"] = self.reader
        if self.key is not None:
            entry["key"] = self.key
        return entry


class EntryPlanRefused(Exception):
    """A request to start from an entry plan was refused before any node ran."""

    def __init__(
        self,
        code: EntryPlanRefusal,
        message: str,
        errors: tuple[EntryPlanError, ...] = (),
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.errors = errors
        self.details = dict(details or {})


@dataclass(frozen=True)
class AssumedNode:
    """What a plan supplies for one node it assumes: its outputs and the evidence for them."""

    outputs: Mapping[str, Any] = field(default_factory=dict)
    evidence: tuple[Mapping[str, Any], ...] = ()
    origin: str = ORIGIN_CALLER

    def to_dict(self) -> dict[str, Any]:
        return {
            "outputs": dict(self.outputs),
            "evidence": [dict(item) for item in self.evidence],
            "origin": self.origin,
        }


@dataclass(frozen=True)
class EntryPlan:
    """The nodes a run starts at, and the values supplied for each node it assumes.

    `entry_nodes` are the ids the run starts at (qualified `<node>/<inner>` for a
    node of a called pipeline); `assumed` maps every assumed node id to what the
    plan supplies for it. Every node that is neither assumed nor reused runs.
    """

    entry_nodes: tuple[str, ...] = ()
    assumed: Mapping[str, AssumedNode] = field(default_factory=dict)
    origin: str = ORIGIN_CALLER

    def to_dict(self) -> dict[str, Any]:
        return {
            "entry_nodes": list(self.entry_nodes),
            "assumed": {node: assumed.to_dict() for node, assumed in self.assumed.items()},
            "origin": self.origin,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True)

    @classmethod
    def from_dict(cls, document: Mapping[str, Any]) -> "EntryPlan":
        assumed = {
            str(node): AssumedNode(
                outputs=dict(body.get("outputs") or {}),
                evidence=tuple(dict(item) for item in body.get("evidence") or ()),
                origin=str(body.get("origin") or ORIGIN_CALLER),
            )
            for node, body in (document.get("assumed") or {}).items()
        }
        return cls(
            entry_nodes=tuple(str(node) for node in document.get("entry_nodes") or ()),
            assumed=assumed,
            origin=str(document.get("origin") or ORIGIN_CALLER),
        )

    @classmethod
    def from_json(cls, text: str) -> "EntryPlan":
        return cls.from_dict(json.loads(text))


def _split_head(node_id: str) -> tuple[str, str]:
    head, _separator, rest = node_id.partition("/")
    return head, rest


def own_scope(plan: EntryPlan) -> EntryPlan:
    """Return the part of *plan* about the nodes of the pipeline's own scope (no `/` in the id)."""
    return EntryPlan(
        entry_nodes=tuple(node for node in plan.entry_nodes if "/" not in node),
        assumed={node: value for node, value in plan.assumed.items() if "/" not in node},
        origin=plan.origin,
    )


def child_scope(plan: EntryPlan, head: str) -> EntryPlan:
    """Return the part of *plan* about the nodes inside the pipeline that node *head* calls."""
    prefix = f"{head}/"
    return EntryPlan(
        entry_nodes=tuple(
            node[len(prefix) :] for node in plan.entry_nodes if node.startswith(prefix)
        ),
        assumed={
            node[len(prefix) :]: value
            for node, value in plan.assumed.items()
            if node.startswith(prefix)
        },
        origin=plan.origin,
    )


def enters_called_pipeline(plan: EntryPlan, head: str) -> bool:
    """Return whether *plan* names a node inside the pipeline that node *head* calls."""
    prefix = f"{head}/"
    return any(node.startswith(prefix) for node in (*plan.entry_nodes, *plan.assumed))
