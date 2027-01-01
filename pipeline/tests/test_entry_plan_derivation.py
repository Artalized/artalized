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

"""The derivation of an entry plan from recorded results, a probe and the caller's plan (REQ-PIPELINE-136 AC-006)."""

from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import validate_pipeline_startup
from artalized_pipeline.entry_plan import AssumedNode, EntryPlan, EntryPlanRefusal
from artalized_pipeline.entry_plan_derivation import RecordedNode, derive_entry_plan
from artalized_pipeline.state_probe_result import (
    ProbeContradiction,
    ProbeEvidence,
    ProbeNodeState,
    StateProbeResult,
)


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    h.write_model_mapping(root)
    return root


def _chain(workspace: Path):
    """a -> b -> c -> d, each reading the previous node's `value`."""
    nodes: dict = {
        "a": {"type": "script", "script": "echo a", "outputs": {"value": {"type": "string"}}}
    }
    previous = "a"
    for name in "bcd":
        nodes[name] = {
            "type": "script",
            "script": f"echo {name}",
            "input": {"x": f"${{nodes.{previous}.value}}"},
            "outputs": {"value": {"type": "string"}},
        }
        previous = name
    path = h.write_pipeline(workspace, h.minimal_pipeline(nodes))
    return validate_pipeline_startup(workspace, path)


def _done(**outputs: str) -> ProbeNodeState:
    return ProbeNodeState(
        "done", outputs, (ProbeEvidence(kind="file", locator="x.md", verified=True),)
    )


def _probe(nodes: dict[str, ProbeNodeState], contradictions=()) -> StateProbeResult:
    return StateProbeResult(nodes=nodes, contradictions=tuple(contradictions))


def _decisions(derived) -> dict[str, tuple[str, str]]:
    return {node: (item.decision, item.origin) for node, item in derived.decisions.items()}


class TestTheProbeDecidesWhatTheRecordCannot:
    def test_done_nodes_are_assumed_with_the_reported_outputs_and_evidence(self, workspace):
        config = _chain(workspace)
        probe = _probe(
            {"a": _done(value="1"), "b": _done(value="2"), "c": ProbeNodeState("not_done")}
        )

        derived = derive_entry_plan(config, probe_result=probe)

        assert _decisions(derived) == {
            "a": ("assumed", "probe"),
            "b": ("assumed", "probe"),
            "c": ("rerun", "probe"),
            "d": ("rerun", "probe"),
        }
        assert derived.decisions["b"].outputs == {"value": "2"}
        assert derived.decisions["b"].evidence[0]["locator"] == "x.md"
        assert derived.decisions["d"].reason == "upstream_rerun"
        assert derived.refusal() is None
        plan = derived.to_entry_plan()
        assert plan.entry_nodes == ("c",)
        assert set(plan.assumed) == {"a", "b"}

    def test_a_pipeline_the_probe_finds_nothing_done_in_starts_at_the_first_node(self, workspace):
        config = _chain(workspace)
        probe = _probe({name: ProbeNodeState("not_done") for name in "abcd"})

        derived = derive_entry_plan(config, probe_result=probe)

        assert derived.assumed() == {}
        assert derived.to_entry_plan().entry_nodes == ()
        assert derived.refusal() is None

    def test_a_done_node_reading_a_node_that_runs_is_a_contradiction_the_engine_adds(
        self, workspace
    ):
        config = _chain(workspace)
        probe = _probe(
            {
                "a": ProbeNodeState("not_done"),
                "b": _done(value="2"),
                "c": ProbeNodeState("not_done"),
            }
        )

        derived = derive_entry_plan(config, probe_result=probe)

        refusal = derived.refusal()
        assert refusal is not None and refusal[0] is EntryPlanRefusal.STATE_CONTRADICTION
        assert refusal[1] == ["a", "b"]
        assert derived.contradictions[0]["origin"] == "engine"

    def test_a_probe_contradiction_is_listed_and_refuses(self, workspace):
        config = _chain(workspace)
        probe = _probe(
            {name: ProbeNodeState("not_done") for name in "abcd"},
            [ProbeContradiction(("b", "c"), "the plan says built, the branch is missing")],
        )

        derived = derive_entry_plan(config, probe_result=probe)

        assert derived.refusal() == (EntryPlanRefusal.STATE_CONTRADICTION, ["b", "c"])

    def test_an_undecided_node_with_decided_upstream_leaves_the_plan_undecided_there(
        self, workspace
    ):
        config = _chain(workspace)
        probe = _probe({"a": _done(value="1")})

        derived = derive_entry_plan(config, probe_result=probe)

        assert derived.refusal() == (EntryPlanRefusal.ENTRY_UNDECIDED, ["b"])
        assert derived.decisions["c"].reason == "upstream_rerun"

    def test_an_unlisted_node_is_undecided(self, workspace):
        config = _chain(workspace)

        derived = derive_entry_plan(config, probe_result=_probe({}))

        assert derived.refusal() == (EntryPlanRefusal.ENTRY_UNDECIDED, ["a"])


class TestTheRecordDecidesFirst:
    def _recorded(self, **reasons: str | None) -> dict[str, RecordedNode]:
        return {
            node: RecordedNode("reuse", None, f"run-{node}")
            if reason is None
            else RecordedNode("rerun", reason)
            for node, reason in reasons.items()
        }

    def test_a_reused_node_is_reused_and_a_failed_node_runs_without_asking_the_probe(
        self, workspace
    ):
        config = _chain(workspace)
        recorded = self._recorded(a=None, b="failed", c="upstream_rerun", d="upstream_rerun")

        derived = derive_entry_plan(config, recorded=recorded, probe_result=_probe({}))

        assert _decisions(derived) == {
            "a": ("reuse", "recorded"),
            "b": ("rerun", "recorded"),
            "c": ("rerun", "recorded"),
            "d": ("rerun", "recorded"),
        }
        assert derived.decisions["a"].source_node_run_id == "run-a"
        assert derived.refusal() is None

    def test_no_record_definition_changed_and_session_unavailable_go_to_the_probe(self, workspace):
        config = _chain(workspace)
        recorded = self._recorded(a=None, b="no_record", c="upstream_rerun", d="upstream_rerun")
        probe = _probe(
            {"b": _done(value="2"), "c": _done(value="3"), "d": ProbeNodeState("not_done")}
        )

        derived = derive_entry_plan(config, recorded=recorded, probe_result=probe)

        assert _decisions(derived) == {
            "a": ("reuse", "recorded"),
            "b": ("assumed", "probe"),
            "c": ("assumed", "probe"),
            "d": ("rerun", "probe"),
        }

    def test_from_state_takes_the_probe_for_every_node(self, workspace):
        config = _chain(workspace)
        recorded = self._recorded(a=None, b=None, c="failed", d="upstream_rerun")
        probe = _probe({"a": _done(value="1"), "b": ProbeNodeState("not_done")})

        derived = derive_entry_plan(config, recorded=recorded, probe_result=probe, from_state=True)

        assert derived.decisions["a"].origin == "probe"
        assert derived.decisions["b"].decision == "rerun"
        assert derived.decisions["b"].origin == "probe"


class TestTheCallersPlanDecidesTheNodesItNames:
    def test_the_caller_wins_and_a_difference_with_the_probe_is_recorded(self, workspace):
        config = _chain(workspace)
        caller = EntryPlan(
            entry_nodes=("c",),
            assumed={
                "a": AssumedNode({"value": "mine"}),
                "b": AssumedNode({"value": "also"}),
            },
        )
        probe = _probe(
            {
                "a": ProbeNodeState("not_done"),
                "b": _done(value="2"),
                "c": _done(value="3"),
                "d": ProbeNodeState("not_done"),
            }
        )

        derived = derive_entry_plan(config, probe_result=probe, caller_plan=caller)

        assert _decisions(derived)["a"] == ("assumed", "caller")
        assert derived.decisions["a"].outputs == {"value": "mine"}
        assert _decisions(derived)["c"] == ("rerun", "caller")
        assert {"node_id": "a", "caller": "assumed", "probe": "not_done"} in derived.differences
        assert {"node_id": "c", "caller": "rerun", "probe": "done"} in derived.differences
        assert derived.refusal() is None

    def test_the_caller_deciding_the_nodes_proceeds_over_a_contradiction_and_undecided_nodes(
        self, workspace
    ):
        config = _chain(workspace)
        probe = _probe(
            {"a": ProbeNodeState("not_done")},
            [ProbeContradiction(("a", "b"), "conflict")],
        )
        caller = EntryPlan(
            entry_nodes=("c",),
            assumed={"a": AssumedNode({"value": "1"}), "b": AssumedNode({"value": "2"})},
        )

        derived = derive_entry_plan(config, probe_result=probe, caller_plan=caller)

        assert derived.refusal() is None

    def test_a_caller_plan_alone_decides_a_pipeline_without_a_probe(self, workspace):
        config = _chain(workspace)
        caller = EntryPlan(
            entry_nodes=("c",),
            assumed={"a": AssumedNode({"value": "1"}), "b": AssumedNode({"value": "2"})},
        )

        derived = derive_entry_plan(config, caller_plan=caller)

        assert derived.refusal() is None
        assert (
            _decisions(derived)["d"] == ("rerun", "caller")
            or derived.decisions["d"].decision == "rerun"
        )
        assert derived.to_entry_plan().entry_nodes == ("c",)

    def test_without_any_source_the_first_node_is_undecided(self, workspace):
        config = _chain(workspace)

        derived = derive_entry_plan(config)

        assert derived.refusal() == (EntryPlanRefusal.ENTRY_UNDECIDED, ["a"])


class TestFanOutRegions:
    def test_a_region_with_a_member_that_runs_runs_whole(self, workspace):
        body = h.minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "spread": {
                    "type": "fan-out",
                    "items": ["a", "b"],
                    "input": {"u": "${nodes.begin.output}"},
                },
                "work": {
                    "type": "script",
                    "script": "echo done",
                    "outputs": {"output": "stdout"},
                    "input": {"u": "${nodes.spread.output}", "item": "${item.value}"},
                },
                "join": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
            }
        )
        config = validate_pipeline_startup(workspace, h.write_pipeline(workspace, body))
        probe = _probe(
            {
                "begin": _done(output=""),
                "spread": _done(output="s"),
                "work": ProbeNodeState("not_done"),
                "join": ProbeNodeState("not_done"),
            }
        )

        derived = derive_entry_plan(config, probe_result=probe)

        assert derived.decisions["begin"].decision == "assumed"
        for member in ("spread", "work", "join"):
            assert derived.decisions[member].decision == "rerun"
