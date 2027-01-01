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

"""Starting a run from an entry plan: assumed nodes execute nothing (REQ-PIPELINE-136 AC-002).

Every node is a script, so no model is called. A plan is recorded on the run row as the
server does, and the engine reads it back.
"""

from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.entry_plan import AssumedNode, EntryPlan, EntryPlanRefused
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.run_continuation_plan import build_continuation_plan


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    h.write_model_mapping(root)
    return root


def _count(counter: Path) -> int:
    return len(counter.read_text().splitlines()) if counter.exists() else 0


def _three_nodes(counters: dict[str, Path], seen: Path, flag: Path | None = None) -> dict:
    guard = f"test -f {flag} && " if flag is not None else ""
    return {
        "first": {
            "type": "script",
            "script": f"echo x >> {counters['first']}; "
            'printf \'{"value": "from-first"}\' > "$ARTALIZED_OUTPUT_FILE"',
            "outputs": {"value": {"type": "string"}},
        },
        "second": {
            "type": "script",
            "script": f"echo x >> {counters['second']}; "
            'printf \'{"result": "from-second"}\' > "$ARTALIZED_OUTPUT_FILE"',
            "input": {"x": "${nodes.first.value}"},
            "outputs": {"result": {"type": "string"}},
        },
        "third": {
            "type": "script",
            "script": f'echo x >> {counters["third"]}; {guard}echo "$ARTALIZED_INPUT_y" > {seen}',
            "input": {"y": "${nodes.second.result}"},
            "outputs": {"output": "stdout"},
        },
    }


def _counters(workspace: Path) -> dict[str, Path]:
    return {name: workspace / f"{name}.count" for name in ("first", "second", "third")}


def _new_run(store: IdentityStore, **overrides) -> str:
    branch = store.get_or_create_branch("test-pipeline", "main")
    run = store.create_run("test-pipeline", branch["id"], "api", "snapshot", **overrides)
    store.transition_run(run["id"], "running")
    return run["id"]


def _execute(workspace: Path, pipeline_path: Path, store: IdentityStore, run_id: str) -> None:
    run_pipeline(
        "test-pipeline",
        pipeline_path,
        workspace,
        h.make_store(workspace),
        run_id=run_id,
        identity_store=store,
        hitl_db_path=workspace / "identity.db",
    )


def _plan_run(store: IdentityStore, plan: EntryPlan, **overrides) -> str:
    run_id = _new_run(store, **overrides)
    store.record_entry_plan(run_id, {"plan": plan.to_dict(), "decisions": [], "origin": "caller"})
    return run_id


def _rows(store: IdentityStore, run_id: str) -> dict[str, dict]:
    return {row["node_id"]: row for row in store.list_node_runs(run_id)}


class TestEnteringAtTheThirdNode:
    def test_the_first_two_scripts_do_not_run_and_the_third_reads_the_supplied_value(
        self, workspace
    ):
        counters, seen = _counters(workspace), workspace / "seen"
        pipeline_path = h.write_pipeline(
            workspace, h.minimal_pipeline(_three_nodes(counters, seen))
        )
        store = h.make_identity_store(workspace)
        plan = EntryPlan(
            entry_nodes=("third",),
            assumed={
                "first": AssumedNode(outputs={"value": "supplied-first"}),
                "second": AssumedNode(outputs={"result": "supplied-second"}),
            },
        )
        run_id = _plan_run(store, plan)

        _execute(workspace, pipeline_path, store, run_id)

        assert (_count(counters["first"]), _count(counters["second"])) == (0, 0)
        assert _count(counters["third"]) == 1
        assert seen.read_text().strip() == "supplied-second"
        rows = _rows(store, run_id)
        for assumed in ("first", "second"):
            assert rows[assumed]["status"] == "completed"
            assert rows[assumed]["assumed"] == 1
            assert rows[assumed]["reused_from_node_run_id"] is None
        assert rows["third"]["assumed"] == 0
        assert store.transition_run(run_id, "completed")["status"] == "completed"

    def test_no_usage_is_recorded_for_an_assumed_node(self, workspace):
        counters, seen = _counters(workspace), workspace / "seen"
        pipeline_path = h.write_pipeline(
            workspace, h.minimal_pipeline(_three_nodes(counters, seen))
        )
        store = h.make_identity_store(workspace)
        plan = EntryPlan(
            entry_nodes=("third",),
            assumed={
                "first": AssumedNode(outputs={"value": "a"}),
                "second": AssumedNode(outputs={"result": "b"}),
            },
        )
        run_id = _plan_run(store, plan)

        _execute(workspace, pipeline_path, store, run_id)

        rows = _rows(store, run_id)
        usage_ids = {row["id"] for row in store.list_node_runs(run_id) if row["assumed"]}
        assert usage_ids == {rows["first"]["id"], rows["second"]["id"]}
        for node_run_id in usage_ids:
            assert store.get_node_run(node_run_id).get("input_tokens") in (None, 0)

    def test_a_plan_the_validator_refuses_stops_the_run_before_any_node_runs(self, workspace):
        counters, seen = _counters(workspace), workspace / "seen"
        pipeline_path = h.write_pipeline(
            workspace, h.minimal_pipeline(_three_nodes(counters, seen))
        )
        store = h.make_identity_store(workspace)
        plan = EntryPlan(
            entry_nodes=("third",),
            assumed={"second": AssumedNode(outputs={"result": "b"})},
        )
        run_id = _plan_run(store, plan)

        with pytest.raises(EntryPlanRefused) as refusal:
            _execute(workspace, pipeline_path, store, run_id)

        assert refusal.value.code.value == "not_closed"
        assert [_count(path) for path in counters.values()] == [0, 0, 0]
        assert store.list_node_runs(run_id) == []


class TestOneLevelDeepInACalledPipeline:
    def _write(self, workspace: Path, counters: dict[str, Path], seen: Path) -> Path:
        directory = workspace / ".artalized" / "pipelines"
        directory.mkdir(parents=True, exist_ok=True)
        child = {
            "pipeline": {
                "id": "child",
                "nodes": _three_nodes(counters, seen),
                "outputs": {"result": {"type": "string", "value": "${nodes.third.output}"}},
            }
        }
        (directory / "child.yaml").write_text(yaml.dump(child))
        parent = h.minimal_pipeline({"call": {"type": "pipeline", "pipeline": "child"}})
        return h.write_pipeline(workspace, parent)

    def test_the_nodes_of_an_entered_callee_carry_their_own_decisions(self, workspace):
        counters, seen = _counters(workspace), workspace / "seen"
        pipeline_path = self._write(workspace, counters, seen)
        store = h.make_identity_store(workspace)
        plan = EntryPlan(
            entry_nodes=("call/third",),
            assumed={
                "call/first": AssumedNode(outputs={"value": "a"}),
                "call/second": AssumedNode(outputs={"result": "nested-supplied"}),
            },
        )
        run_id = _plan_run(store, plan)

        _execute(workspace, pipeline_path, store, run_id)

        assert (_count(counters["first"]), _count(counters["second"])) == (0, 0)
        assert seen.read_text().strip() == "nested-supplied"
        rows = store.list_node_runs(run_id)
        nested_assumed = [row for row in rows if row["assumed"]]
        assert {row["node_id"] for row in nested_assumed} == {"first", "second"}
        assert all("/" in (row["variable_scope"] or "") for row in nested_assumed)

    def test_an_assumed_call_node_supplies_the_callee_outputs_as_one_result(self, workspace):
        counters, seen = _counters(workspace), workspace / "seen"
        directory = workspace / ".artalized" / "pipelines"
        self._write(workspace, counters, seen)
        parent = h.minimal_pipeline(
            {
                "call": {"type": "pipeline", "pipeline": "child"},
                "report": {
                    "type": "script",
                    "script": f'echo "$ARTALIZED_INPUT_r" > {seen}',
                    "input": {"r": "${nodes.call.result}"},
                    "outputs": {"output": "stdout"},
                },
            }
        )
        pipeline_path = h.write_pipeline(workspace, parent)
        store = h.make_identity_store(workspace)
        plan = EntryPlan(
            entry_nodes=("report",), assumed={"call": AssumedNode(outputs={"result": "whole"})}
        )
        run_id = _plan_run(store, plan)

        _execute(workspace, pipeline_path, store, run_id)

        assert directory.exists()
        assert [_count(path) for path in counters.values()] == [0, 0, 0]
        assert seen.read_text().strip() == "whole"
        assert _rows(store, run_id)["call"]["assumed"] == 1


class TestAContinuationKeepsAssumedNodes:
    def test_the_third_node_fails_and_the_continuation_keeps_the_first_two_assumed(self, workspace):
        counters, seen, flag = _counters(workspace), workspace / "seen", workspace / "flag"
        pipeline_path = h.write_pipeline(
            workspace, h.minimal_pipeline(_three_nodes(counters, seen, flag))
        )
        store = h.make_identity_store(workspace)
        plan = EntryPlan(
            entry_nodes=("third",),
            assumed={
                "first": AssumedNode(outputs={"value": "a"}),
                "second": AssumedNode(outputs={"result": "kept"}),
            },
        )
        source_id = _plan_run(store, plan)
        with pytest.raises(Exception):
            _execute(workspace, pipeline_path, store, source_id)
        store.transition_run(source_id, "failed", failure_reason="third failed")
        flag.write_text("fixed")

        entries = build_continuation_plan(
            workspace_root=workspace,
            pipeline_path=pipeline_path,
            state=h.make_store(workspace),
            identity_store=store,
            source_run_id=source_id,
        )
        decisions = {entry["node_id"]: (entry["decision"], entry["reason"]) for entry in entries}
        continuation_id = _new_run(store, parent_run_id=source_id, is_continuation=True)
        _execute(workspace, pipeline_path, store, continuation_id)

        assert decisions["first"] == ("reuse", None)
        assert decisions["second"] == ("reuse", None)
        assert decisions["third"][0] == "rerun"
        assert (_count(counters["first"]), _count(counters["second"])) == (0, 0)
        assert seen.read_text().strip() == "kept"
        rows = _rows(store, continuation_id)
        assert rows["first"]["assumed"] == 1 and rows["second"]["assumed"] == 1
        assert rows["third"]["assumed"] == 0
        assert store.transition_run(continuation_id, "completed")["status"] == "completed"


class TestThePlanIsRecordedRedactedAndCapped:
    def test_a_secret_shaped_fragment_is_redacted_and_a_huge_record_is_capped(self, workspace):
        store = h.make_identity_store(workspace)
        run_id = _new_run(store)
        record = {
            "plan": {"entry_nodes": ["third"], "assumed": {}, "origin": "caller"},
            "decisions": [{"node_id": "first", "decision": "assumed", "origin": "caller"}],
            "probe_result": {
                "note": "token=sk-abcdefghijklmnop1234567890 leaked",
                "pad": "x" * 200000,
            },
        }

        store.record_entry_plan(run_id, record)

        stored = store.get_run(run_id)
        assert stored["started_from_entry_plan"] == 1
        assert "sk-abcdefghijklmnop1234567890" not in stored["entry_plan"]
        assert len(stored["entry_plan"]) <= 65536
        assert store.get_entry_plan_record(run_id)["decisions"][0]["node_id"] == "first"


class TestTheEnginePlanIsNotTheRedactedRecord:
    """The plan the validator approved is the plan the engine executes (bug-001, bug-002)."""

    def test_a_secret_shaped_supplied_value_reaches_the_downstream_node_unredacted(self, workspace):
        counters, seen = _counters(workspace), workspace / "seen"
        pipeline_path = h.write_pipeline(
            workspace, h.minimal_pipeline(_three_nodes(counters, seen))
        )
        store = h.make_identity_store(workspace)
        secret_shaped = "token=sk-abcdefghijklmnop1234567890"
        plan = EntryPlan(
            entry_nodes=("third",),
            assumed={
                "first": AssumedNode(outputs={"value": "a"}),
                "second": AssumedNode(outputs={"result": secret_shaped}),
            },
        )
        run_id = _plan_run(store, plan)

        _execute(workspace, pipeline_path, store, run_id)

        assert seen.read_text().strip() == secret_shaped
        assert "sk-abcdefghijklmnop1234567890" not in store.get_run(run_id)["entry_plan"]

    def test_a_supplied_value_over_the_display_cap_reaches_the_downstream_node_whole(
        self, workspace
    ):
        counters, seen = _counters(workspace), workspace / "seen"
        pipeline_path = h.write_pipeline(
            workspace, h.minimal_pipeline(_three_nodes(counters, seen))
        )
        store = h.make_identity_store(workspace)
        long_value = "v" * 9000
        plan = EntryPlan(
            entry_nodes=("third",),
            assumed={
                "first": AssumedNode(outputs={"value": "a"}),
                "second": AssumedNode(outputs={"result": long_value}),
            },
        )
        run_id = _plan_run(store, plan)

        _execute(workspace, pipeline_path, store, run_id)

        assert seen.read_text().strip() == long_value
        assert len(store.get_run(run_id)["entry_plan"]) <= 65536

    def test_a_display_record_over_the_cap_still_decodes(self, workspace):
        store = h.make_identity_store(workspace)
        run_id = _new_run(store)
        record = {
            "plan": {"entry_nodes": ["third"], "assumed": {}, "origin": "caller"},
            "decisions": [
                {"node_id": f"node-{index}", "decision": "assumed", "origin": "caller"}
                for index in range(20000)
            ],
        }

        store.record_entry_plan(run_id, record)

        decoded = store.get_entry_plan_record(run_id)
        assert decoded["truncated"] is True
        assert decoded["plan"]["entry_nodes"] == ["third"]


class TestReEntryAfterAPartialSeed:
    def test_the_nodes_not_yet_seeded_are_seeded_on_re_entry(self, workspace, monkeypatch):
        counters, seen = _counters(workspace), workspace / "seen"
        pipeline_path = h.write_pipeline(
            workspace, h.minimal_pipeline(_three_nodes(counters, seen))
        )
        store = h.make_identity_store(workspace)
        plan = EntryPlan(
            entry_nodes=("third",),
            assumed={
                "first": AssumedNode(outputs={"value": "supplied-first"}),
                "second": AssumedNode(outputs={"result": "supplied-second"}),
            },
        )
        run_id = _plan_run(store, plan)
        original = IdentityStore.create_assumed_node_run
        calls: list[str] = []

        def dying_after_the_first(self, run, node_id, **kwargs):
            if calls:
                raise RuntimeError("engine died while seeding")
            calls.append(node_id)
            return original(self, run, node_id, **kwargs)

        monkeypatch.setattr(IdentityStore, "create_assumed_node_run", dying_after_the_first)
        with pytest.raises(RuntimeError):
            _execute(workspace, pipeline_path, store, run_id)
        monkeypatch.setattr(IdentityStore, "create_assumed_node_run", original)

        _execute(workspace, pipeline_path, store, run_id)

        rows = _rows(store, run_id)
        assert rows["first"]["assumed"] == 1 and rows["second"]["assumed"] == 1
        assert [row["node_id"] for row in store.list_node_runs(run_id) if row["assumed"]].count(
            "first"
        ) == 1
        assert (_count(counters["first"]), _count(counters["second"])) == (0, 0)
        assert seen.read_text().strip() == "supplied-second"


class TestAFreshRunExecutesNoPlan:
    def test_a_plan_recorded_for_a_fresh_start_over_existing_work_runs_every_node(self, workspace):
        counters, seen = _counters(workspace), workspace / "seen"
        pipeline_path = h.write_pipeline(
            workspace, h.minimal_pipeline(_three_nodes(counters, seen))
        )
        store = h.make_identity_store(workspace)
        plan = EntryPlan(
            entry_nodes=("third",),
            assumed={
                "first": AssumedNode(outputs={"value": "a"}),
                "second": AssumedNode(outputs={"result": "b"}),
            },
        )
        run_id = _new_run(store)
        store.record_entry_plan(
            run_id,
            {"plan": plan.to_dict(), "decisions": []},
            started_from_entry_plan=False,
            fresh_over_existing_work=True,
        )

        _execute(workspace, pipeline_path, store, run_id)

        assert store.get_executable_entry_plan(run_id) is None
        assert [_count(counters[name]) for name in ("first", "second", "third")] == [1, 1, 1]
