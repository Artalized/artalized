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

"""Derive the entry plan of one scope from the three sources (REQ-PIPELINE-136 AC-006).

The sources are consulted in the order of their cost, all of them free: the
recorded results of a source run, the state probe's result and a plan the caller
supplies. They decide in a different order (D-6): the caller's plan decides the
nodes it names, and for every other node the first source that decides wins, the
recorded result before the probe.

The function is pure, with data in and data out, so the rules are tested without
an engine. The adapter that reads the recorded rows and runs the probe lives in
`entry_plan_adapter`.
"""

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import Any

from artalized_pipeline.engine import _producers_by_consumer, topological_order
from artalized_pipeline.entry_plan import (
    ORIGIN_CALLER,
    ORIGIN_PROBE,
    ORIGIN_RECORDED,
    AssumedNode,
    EntryPlan,
    EntryPlanRefusal,
)
from artalized_pipeline.models import NodeType, PipelineConfig
from artalized_pipeline.run_continuation import (
    ASSUMED,
    REASON_REGION_INCOMPLETE,
    REASON_SESSION_UNAVAILABLE,
    REASON_UPSTREAM_RERUN,
    RERUN,
    REUSE,
)
from artalized_pipeline.state_probe_result import (
    NODE_DONE,
    NODE_NOT_DONE,
    NODE_UNDECIDED,
    StateProbeResult,
)

REASON_STATE_DONE = "state_done"
REASON_STATE_NOT_DONE = "state_not_done"
REASON_CALLER_ASSUMED = "caller_assumed"
REASON_CALLER_ENTRY = "caller_entry"
REASON_NOT_DECIDED = "not_decided"

# The recorded reasons that say the record cannot tell whether the node's work is still done.
_PROBE_DECIDES_REASONS = frozenset({"no_record", "definition_changed", REASON_SESSION_UNAVAILABLE})

CONTRADICTION_ORIGIN_PROBE = "probe"
CONTRADICTION_ORIGIN_ENGINE = "engine"


@dataclass(frozen=True)
class RecordedNode:
    """What the recorded results decided for one node (the reuse plan of a source run)."""

    decision: str
    reason: str | None = None
    source_node_run_id: str | None = None


@dataclass(frozen=True)
class NodePlanDecision:
    """The decision about one node, with the source that made it and why."""

    node_id: str
    decision: str
    origin: str
    reason: str | None = None
    outputs: Mapping[str, Any] = field(default_factory=dict)
    evidence: tuple[Mapping[str, Any], ...] = ()
    source_node_run_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "node_id": self.node_id,
            "decision": self.decision,
            "origin": self.origin,
            "reason": self.reason,
        }
        if self.decision == ASSUMED:
            entry["outputs"] = dict(self.outputs)
            entry["evidence"] = [dict(item) for item in self.evidence]
        if self.source_node_run_id is not None:
            entry["source_node_run_id"] = self.source_node_run_id
        return entry


@dataclass
class DerivedEntryPlan:
    """The derived decisions of one scope, the contradictions and undecided nodes, the differences."""

    decisions: dict[str, NodePlanDecision] = field(default_factory=dict)
    contradictions: list[dict[str, Any]] = field(default_factory=list)
    undecided: list[str] = field(default_factory=list)
    differences: list[dict[str, Any]] = field(default_factory=list)
    entry_nodes: tuple[str, ...] = ()

    def assumed(self) -> dict[str, NodePlanDecision]:
        return {node: item for node, item in self.decisions.items() if item.decision == ASSUMED}

    def reused(self) -> set[str]:
        return {node for node, item in self.decisions.items() if item.decision == REUSE}

    def refusal(self) -> tuple[EntryPlanRefusal, list[str]] | None:
        """Return the refusal and the nodes it lists, or `None` when the plan may start."""
        refusal: tuple[EntryPlanRefusal, list[str]] | None = None
        if self.contradictions:
            nodes = sorted({node for item in self.contradictions for node in item["nodes"]})
            refusal = (EntryPlanRefusal.STATE_CONTRADICTION, nodes)
        elif self.undecided:
            refusal = (EntryPlanRefusal.ENTRY_UNDECIDED, sorted(self.undecided))
        return refusal

    def to_entry_plan(self, prefix: str = "", origin: str = ORIGIN_PROBE) -> EntryPlan:
        """Render the plan: run nodes with no run producer are the entry nodes."""
        assumed = {
            f"{prefix}{node}": AssumedNode(
                outputs=dict(item.outputs), evidence=tuple(item.evidence), origin=item.origin
            )
            for node, item in self.assumed().items()
        }
        entry = tuple(f"{prefix}{node}" for node in self.entry_nodes) if assumed else ()
        return EntryPlan(entry_nodes=entry, assumed=assumed, origin=origin)


def _forced_region_run(
    config: PipelineConfig, decisions: Mapping[str, NodePlanDecision]
) -> dict[str, str]:
    """Return the members of a fan-out region that must run because another member runs."""
    forced: dict[str, str] = {}
    for fanout_id, region in config.fan_out_regions.items():
        members = [fanout_id, *region.interior_ids]
        if region.merge_id is not None:
            members.append(region.merge_id)
        present = [member for member in members if member in decisions]
        if any(decisions[member].decision == RERUN for member in present):
            for member in present:
                if decisions[member].decision != RERUN:
                    forced[member] = decisions[member].origin
    return forced


def _decide_once(
    config: PipelineConfig,
    *,
    recorded: Mapping[str, RecordedNode] | None,
    probe_result: StateProbeResult | None,
    caller_plan: EntryPlan | None,
    from_state: bool,
    forced_run: Mapping[str, str],
    probe_available: bool,
    gate_skipped: Collection[str],
) -> DerivedEntryPlan:
    order = [node.id for node in topological_order(config)]
    producers = _producers_by_consumer(config)
    caller_assumed = dict(caller_plan.assumed) if caller_plan is not None else {}
    caller_entry = set(caller_plan.entry_nodes) if caller_plan is not None else set()
    plan = DerivedEntryPlan()
    deferred: set[str] = set()
    region_members: dict[str, list[str]] = {}
    for fanout_id, region in config.fan_out_regions.items():
        members = [fanout_id, *region.interior_ids]
        if region.merge_id is not None:
            members.append(region.merge_id)
        for member in members:
            region_members[member] = members

    def region_follows_probe_reason(node_id: str) -> bool:
        return recorded is not None and any(
            member in recorded and recorded[member].reason in _PROBE_DECIDES_REASONS
            for member in region_members.get(node_id, ())
        )

    def available(node_id: str) -> bool:
        return plan.decisions[node_id].decision in (REUSE, ASSUMED)

    for node_id in order:
        upstream = [
            producer for producer in producers.get(node_id, ()) if producer in plan.decisions
        ]
        node_state = probe_result.state_of(node_id) if probe_result is not None else NODE_UNDECIDED
        decision: NodePlanDecision | None = None

        if node_id in caller_assumed:
            supplied = caller_assumed[node_id]
            decision = NodePlanDecision(
                node_id,
                ASSUMED,
                ORIGIN_CALLER,
                REASON_CALLER_ASSUMED,
                dict(supplied.outputs),
                tuple(supplied.evidence),
            )
            if node_state == NODE_NOT_DONE:
                plan.differences.append(
                    {"node_id": node_id, "caller": ASSUMED, "probe": NODE_NOT_DONE}
                )
        elif node_id in caller_entry:
            decision = NodePlanDecision(node_id, RERUN, ORIGIN_CALLER, REASON_CALLER_ENTRY)
            if node_state == NODE_DONE:
                plan.differences.append({"node_id": node_id, "caller": RERUN, "probe": NODE_DONE})
        elif node_id in forced_run:
            decision = NodePlanDecision(
                node_id, RERUN, forced_run[node_id], REASON_REGION_INCOMPLETE
            )

        if decision is None and recorded is not None and not from_state:
            decision = _recorded_decision(
                node_id,
                recorded.get(node_id),
                upstream,
                deferred,
                region_follows_probe_reason(node_id),
                probe_available,
            )
        if decision is None:
            deferred.add(node_id)
            decision = _probe_decision(
                node_id, node_state, probe_result, upstream, plan, available, gate_skipped
            )
        plan.decisions[node_id] = decision
    return plan


def _recorded_decision(
    node_id: str,
    record: RecordedNode | None,
    upstream: list[str],
    deferred: set[str],
    region_deferred: bool,
    probe_available: bool = True,
) -> NodePlanDecision | None:
    """Return the decision the recorded results make, or `None` when the probe must decide.

    The probe decides a node the record cannot speak for (`no_record`,
    `definition_changed`, `session_unavailable`) and a node that reruns only because
    of one of those (`upstream_rerun`, `region_incomplete`).
    """
    if record is None:
        return None
    result: NodePlanDecision | None = None
    if not probe_available and record.decision != REUSE:
        result = NodePlanDecision(node_id, RERUN, ORIGIN_RECORDED, record.reason)
    elif record.decision == REUSE:
        result = NodePlanDecision(
            node_id, REUSE, ORIGIN_RECORDED, None, source_node_run_id=record.source_node_run_id
        )
    elif record.reason in _PROBE_DECIDES_REASONS:
        result = None
    elif record.reason == REASON_UPSTREAM_RERUN and any(
        producer in deferred for producer in upstream
    ):
        result = None
    elif record.reason == REASON_REGION_INCOMPLETE and region_deferred:
        result = None
    else:
        result = NodePlanDecision(node_id, RERUN, ORIGIN_RECORDED, record.reason)
    return result


def _probe_decision(
    node_id: str,
    node_state: str,
    probe_result: StateProbeResult | None,
    upstream: list[str],
    plan: DerivedEntryPlan,
    available: Any,
    gate_skipped: Collection[str],
) -> NodePlanDecision:
    """Decide a node the recorded results left open, from the probe's state of it.

    A producer its own `when:` gate skips executes nothing, so it does not contradict a
    node the probe reports done.
    """
    upstream_runs = [producer for producer in upstream if not available(producer)]
    if node_state == NODE_DONE and probe_result is not None:
        listed = probe_result.nodes[node_id]
        executing = [producer for producer in upstream_runs if producer not in gate_skipped]
        if executing:
            plan.contradictions.append(
                {
                    "nodes": sorted([node_id, *executing]),
                    "statement": (
                        f"the state probe reports '{node_id}' done, but it reads from "
                        f"{sorted(executing)}, which run"
                    ),
                    "origin": CONTRADICTION_ORIGIN_ENGINE,
                }
            )
            return NodePlanDecision(node_id, RERUN, ORIGIN_PROBE, REASON_UPSTREAM_RERUN)
        return NodePlanDecision(
            node_id,
            ASSUMED,
            ORIGIN_PROBE,
            REASON_STATE_DONE,
            dict(listed.outputs),
            tuple(item.to_dict() for item in listed.evidence),
        )
    if node_state == NODE_NOT_DONE:
        return NodePlanDecision(node_id, RERUN, ORIGIN_PROBE, REASON_STATE_NOT_DONE)
    if upstream_runs:
        return NodePlanDecision(node_id, RERUN, ORIGIN_PROBE, REASON_UPSTREAM_RERUN)
    plan.undecided.append(node_id)
    return NodePlanDecision(node_id, RERUN, ORIGIN_PROBE, REASON_NOT_DECIDED)


def derive_entry_plan(
    config: PipelineConfig,
    *,
    recorded: Mapping[str, RecordedNode] | None = None,
    probe_result: StateProbeResult | None = None,
    caller_plan: EntryPlan | None = None,
    from_state: bool = False,
    probe_available: bool = True,
    gate_skipped: Collection[str] = (),
) -> DerivedEntryPlan:
    """Derive the decisions of one scope from the recorded results, the probe and the caller's plan.

    *recorded* is the reuse plan of a source run, or `None` when there is none or its
    workspace comparison reported a difference nobody accepted. `from_state` takes the
    probe for every node the caller's plan does not name. The caller's plan decides the
    nodes it names and a difference with the probe is recorded; a probe contradiction or
    undecided node is resolved only by the caller's plan deciding those nodes.
    `probe_available=False` (the pipeline declares no probe) makes the recorded results
    decide every node they cover, as before this requirement. `gate_skipped` names the
    nodes a falsy `when:` gate skips in this start: they execute nothing, so they neither
    contradict a done node that reads them nor are entry nodes.
    """
    forced_run: dict[str, str] = {}
    plan = DerivedEntryPlan()
    for _ in range(len(config.nodes) + 2):
        plan = _decide_once(
            config,
            recorded=recorded,
            probe_result=probe_result,
            caller_plan=caller_plan,
            from_state=from_state,
            forced_run=forced_run,
            probe_available=probe_available,
            gate_skipped=gate_skipped,
        )
        more = {
            member: origin
            for member, origin in _forced_region_run(config, plan.decisions).items()
            if member not in forced_run
        }
        if not more:
            break
        forced_run.update(more)

    decided_by_caller = (
        set(caller_plan.assumed) | set(caller_plan.entry_nodes)
        if caller_plan is not None
        else set()
    )
    plan.contradictions = [
        {
            "nodes": sorted(item.nodes),
            "statement": item.statement,
            "origin": CONTRADICTION_ORIGIN_PROBE,
        }
        for item in (probe_result.contradictions if probe_result is not None else ())
    ] + plan.contradictions
    plan.contradictions = [
        item for item in plan.contradictions if not set(item["nodes"]) <= decided_by_caller
    ]
    plan.undecided = [node for node in plan.undecided if node not in decided_by_caller]

    producers = _producers_by_consumer(config)
    executing = {
        node_id
        for node_id, item in plan.decisions.items()
        if item.decision == RERUN and node_id not in gate_skipped
    }
    plan.entry_nodes = tuple(
        node.id
        for node in topological_order(config)
        if node.id in executing and not executing.intersection(producers.get(node.id, ()))
    )
    return plan


def is_called_pipeline_node(config: PipelineConfig, node_id: str) -> bool:
    """Return whether *node_id* is a `pipeline` node, which a plan can enter."""
    return any(node.id == node_id and node.type == NodeType.PIPELINE for node in config.nodes)
