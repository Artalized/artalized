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

"""One validator checks every entry plan before any node runs (REQ-PIPELINE-136 AC-003)."""

from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import validate_pipeline_startup
from artalized_pipeline.entry_plan import AssumedNode, EntryPlan, EntryPlanRefusal
from artalized_pipeline.entry_plan_validator import validate_entry_plan


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    h.write_model_mapping(root)
    return root


def _chain(extra: dict | None = None, outputs: dict | None = None) -> dict:
    nodes = {
        "a": {"type": "script", "script": "echo a", "outputs": {"value": {"type": "string"}}},
        "b": {
            "type": "script",
            "script": "echo b",
            "input": {"x": "${nodes.a.value}"},
            "outputs": {"result": {"type": "string"}, "count": {"type": "number"}},
        },
        "c": {
            "type": "script",
            "script": "echo c",
            "input": {"y": "${nodes.b.result}"},
            "outputs": {"output": "stdout"},
        },
    }
    nodes.update(extra or {})
    body = h.minimal_pipeline(nodes)
    if outputs:
        body["pipeline"]["outputs"] = outputs
    return body


def _config(workspace: Path, body: dict):
    path = h.write_pipeline(workspace, body)
    return validate_pipeline_startup(workspace, path)


def _plan(entry: list[str], **assumed: dict) -> EntryPlan:
    return EntryPlan(
        entry_nodes=tuple(entry),
        assumed={node: AssumedNode(outputs=outputs) for node, outputs in assumed.items()},
    )


def _codes(errors) -> list[tuple[EntryPlanRefusal, str]]:
    return [(error.code, error.node) for error in errors]


class TestAClosedPlanIsAccepted:
    def test_a_plan_supplying_what_the_running_nodes_read_has_no_error(self, workspace):
        config = _config(workspace, _chain())
        plan = _plan(["c"], a={"value": "x"}, b={"result": "r"})

        assert validate_entry_plan(config, plan, workspace_root=workspace) == []

    def test_an_empty_string_is_a_value(self, workspace):
        config = _config(workspace, _chain())
        plan = _plan(["b"], a={"value": ""})

        assert validate_entry_plan(config, plan, workspace_root=workspace) == []

    def test_a_reused_node_needs_no_supplied_value(self, workspace):
        config = _config(workspace, _chain())
        plan = _plan(["c"], b={"result": "r"})

        errors = validate_entry_plan(config, plan, workspace_root=workspace, reused={"a"})

        assert errors == []


class TestUnknownNode:
    def test_an_entry_node_the_pipeline_does_not_contain_is_refused(self, workspace):
        config = _config(workspace, _chain())

        errors = validate_entry_plan(config, _plan(["ghost"]), workspace_root=workspace)

        assert _codes(errors) == [(EntryPlanRefusal.UNKNOWN_NODE, "ghost")]

    def test_an_assumed_node_the_pipeline_does_not_contain_is_refused(self, workspace):
        config = _config(workspace, _chain())

        errors = validate_entry_plan(
            config, _plan(["a"], ghost={"value": "x"}), workspace_root=workspace
        )

        assert (EntryPlanRefusal.UNKNOWN_NODE, "ghost") in _codes(errors)

    def test_an_entry_node_inside_a_fan_out_region_is_refused(self, workspace):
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
        config = _config(workspace, body)

        errors = validate_entry_plan(config, _plan(["work"]), workspace_root=workspace)

        assert _codes(errors) == [(EntryPlanRefusal.UNKNOWN_NODE, "work")]


class TestNotClosed:
    def test_an_assumed_node_reading_from_a_node_that_runs_is_refused(self, workspace):
        config = _config(workspace, _chain())
        plan = _plan(["a"], b={"result": "r"})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert _codes(errors) == [(EntryPlanRefusal.NOT_CLOSED, "b")]
        assert "'a'" in errors[0].message


class TestMissingUpstreamOutput:
    def test_a_node_that_runs_reading_a_value_the_plan_does_not_supply_names_all_three(
        self, workspace
    ):
        config = _config(workspace, _chain())
        plan = _plan(["b"], a={})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert _codes(errors) == [(EntryPlanRefusal.MISSING_UPSTREAM_OUTPUT, "a")]
        assert errors[0].reader == "b"
        assert errors[0].key == "value"

    def test_an_edge_condition_reading_a_missing_value_is_refused(self, workspace):
        extra = {
            "conditional": {
                "type": "script",
                "script": "echo conditional",
                "input": {"x": {"from": "${nodes.b.count}", "when": "nodes.b.count > 1"}},
            }
        }
        config = _config(workspace, _chain(extra))
        plan = _plan(["c", "conditional"], a={"value": "x"}, b={"result": "r"})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert any(
            error.code is EntryPlanRefusal.MISSING_UPSTREAM_OUTPUT
            and error.reader == "conditional"
            and error.key == "count"
            for error in errors
        )

    def test_an_ends_run_message_reading_a_missing_value_is_refused(self, workspace):
        extra = {
            "stopper": {
                "type": "script",
                "script": "echo stopper",
                "input": {"x": "${nodes.a.value}"},
                "ends_run": {"status": "halted", "message": "stopped on ${nodes.b.result}"},
            }
        }
        config = _config(workspace, _chain(extra))
        plan = _plan(["c", "stopper"], a={"value": "x"}, b={"count": 1})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert any(
            error.code is EntryPlanRefusal.MISSING_UPSTREAM_OUTPUT
            and error.reader == "stopper"
            and error.key == "result"
            for error in errors
        )

    def test_a_declared_pipeline_output_reading_a_missing_value_is_refused(self, workspace):
        body = _chain(outputs={"report": {"type": "string", "value": "${nodes.b.result}"}})
        config = _config(workspace, body)
        plan = _plan(["c"], a={"value": "x"}, b={"count": 1})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert any(
            error.code is EntryPlanRefusal.MISSING_UPSTREAM_OUTPUT
            and error.reader == "outputs.report"
            for error in errors
        )


class TestInvalidOutput:
    def test_a_key_the_node_does_not_declare_is_refused(self, workspace):
        config = _config(workspace, _chain())
        plan = _plan(["b"], a={"value": "x", "nope": "y"})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert _codes(errors) == [(EntryPlanRefusal.INVALID_OUTPUT, "a")]
        assert errors[0].key == "nope"

    def test_a_value_that_does_not_satisfy_the_declared_type_is_refused(self, workspace):
        config = _config(workspace, _chain())
        plan = _plan(["c"], a={"value": "x"}, b={"result": "r", "count": "many"})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert _codes(errors) == [(EntryPlanRefusal.INVALID_OUTPUT, "b")]
        assert errors[0].key == "count"


class TestSessionUnavailable:
    def test_a_node_that_runs_resuming_the_session_of_an_assumed_node_is_refused(self, workspace):
        body = h.minimal_pipeline(
            {
                "plan": {"type": "agent", "prompt": "plan it"},
                "build": {
                    "type": "agent",
                    "prompt": "build it ${nodes.plan.output}",
                    "context": "shared",
                    "base_session": "plan",
                },
            }
        )
        config = _config(workspace, body)
        plan = _plan(["build"], plan={"output": "the plan"})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert (EntryPlanRefusal.SESSION_UNAVAILABLE, "plan") in _codes(errors)
        assert any(error.reader == "build" for error in errors)


class TestRegionIncomplete:
    def _region(self, workspace: Path):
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
        return _config(workspace, body)

    def test_a_partly_assumed_region_is_refused(self, workspace):
        config = self._region(workspace)
        plan = _plan([], begin={"output": ""}, spread={"output": "s"})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert (EntryPlanRefusal.REGION_INCOMPLETE, "spread") in _codes(errors)

    def test_a_region_assumed_whole_is_accepted(self, workspace):
        config = self._region(workspace)
        plan = _plan(
            [],
            begin={"output": ""},
            spread={"output": "s"},
            work={"output": "w"},
            join={"output": "j"},
        )

        assert validate_entry_plan(config, plan, workspace_root=workspace) == []


class TestCalledPipelines:
    def _write_child(self, workspace: Path) -> None:
        directory = workspace / ".artalized" / "pipelines"
        directory.mkdir(parents=True, exist_ok=True)
        child = {
            "pipeline": {
                "id": "child",
                "nodes": {
                    "first": {
                        "type": "script",
                        "script": "echo first",
                        "outputs": {"value": {"type": "string"}},
                    },
                    "second": {
                        "type": "script",
                        "script": "echo second",
                        "input": {"x": "${nodes.first.value}"},
                        "outputs": {"output": "stdout"},
                    },
                },
                "outputs": {"result": {"type": "string", "value": "${nodes.second.output}"}},
            }
        }
        (directory / "child.yaml").write_text(yaml.dump(child))

    def _parent(self, workspace: Path):
        self._write_child(workspace)
        body = h.minimal_pipeline(
            {"call": {"type": "pipeline", "pipeline": "child"}},
        )
        return _config(workspace, body)

    def test_a_qualified_node_of_an_entered_callee_is_validated_inside_it(self, workspace):
        config = self._parent(workspace)
        plan = _plan(["call/second"], **{"call/first": {"value": "x"}})

        assert validate_entry_plan(config, plan, workspace_root=workspace) == []

    def test_an_error_inside_the_callee_carries_the_qualified_id(self, workspace):
        config = self._parent(workspace)
        plan = _plan(["call/second"], **{"call/first": {"wrong": "x"}})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert (EntryPlanRefusal.INVALID_OUTPUT, "call/first") in _codes(errors)

    def test_a_node_inside_a_callee_that_is_itself_assumed_is_refused(self, workspace):
        config = self._parent(workspace)
        plan = _plan([], call={"result": "r"}, **{"call/first": {"value": "x"}})

        errors = validate_entry_plan(config, plan, workspace_root=workspace)

        assert (EntryPlanRefusal.UNKNOWN_NODE, "call/first") in _codes(errors)

    def test_an_assumed_call_node_supplies_the_declared_outputs_of_its_callee(self, workspace):
        config = self._parent(workspace)

        ok = validate_entry_plan(config, _plan([], call={"result": "r"}), workspace_root=workspace)
        bad = validate_entry_plan(config, _plan([], call={"wrong": "r"}), workspace_root=workspace)

        assert ok == []
        assert _codes(bad) == [(EntryPlanRefusal.INVALID_OUTPUT, "call")]
