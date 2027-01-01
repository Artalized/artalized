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

"""A continuation inside called pipelines, fan-out regions and retry regions (REQ-PIPELINE-134 AC-006).

Child pipelines are stand-ins written under `.artalized/pipelines/`; every node is a
script, so no model is called.
"""

import json
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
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


def _write_child(workspace: Path, name: str, nodes: dict, outputs: dict | None = None) -> None:
    directory = workspace / ".artalized" / "pipelines"
    directory.mkdir(parents=True, exist_ok=True)
    body = {"id": name, "nodes": nodes}
    if outputs:
        body["outputs"] = outputs
    (directory / f"{name}.yaml").write_text(yaml.dump({"pipeline": body}))


def _counting(counter: Path, output: str, requires: Path | None = None) -> dict:
    guard = f"test -f {requires} && " if requires is not None else ""
    return {
        "type": "script",
        "script": f"echo x >> {counter}; {guard}echo {output}",
        "outputs": {"output": "stdout"},
    }


def _count(counter: Path) -> int:
    return len(counter.read_text().splitlines()) if counter.exists() else 0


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


def _fail_source(workspace: Path, pipeline_path: Path, store: IdentityStore) -> str:
    source_id = _new_run(store)
    with pytest.raises(Exception):
        _execute(workspace, pipeline_path, store, source_id)
    store.transition_run(source_id, "failed", failure_reason="failed")
    return source_id


def _continue(workspace: Path, pipeline_path: Path, store: IdentityStore, source_id: str) -> str:
    continuation_id = _new_run(store, parent_run_id=source_id, is_continuation=True)
    _execute(workspace, pipeline_path, store, continuation_id)
    return continuation_id


def _plan(workspace, pipeline_path, store, source_id) -> dict[str, tuple[str, str | None]]:
    entries = build_continuation_plan(
        workspace_root=workspace,
        pipeline_path=pipeline_path,
        state=h.make_store(workspace),
        identity_store=store,
        source_run_id=source_id,
    )
    return {entry["node_id"]: (entry["decision"], entry["reason"]) for entry in entries}


class TestFailureInsideCalledPipelines:
    def _two_levels(self, workspace: Path, counters: dict[str, Path], flag: Path, leaf_extra=None):
        _write_child(
            workspace,
            "leaf",
            {
                "leaf_first": _counting(counters["leaf_first"], "leaf-first"),
                "leaf_second": {
                    **_counting(counters["leaf_second"], "leaf-second", requires=flag),
                    "input": {"upstream": "${nodes.leaf_first.output}"},
                    **(leaf_extra or {}),
                },
            },
            outputs={"result": {"type": "string", "value": "${nodes.leaf_second.output}"}},
        )
        _write_child(
            workspace,
            "mid",
            {
                "mid_first": _counting(counters["mid_first"], "mid-first"),
                "call_leaf": {
                    "type": "pipeline",
                    "pipeline": "leaf",
                    "input": {"upstream_output": "${nodes.mid_first.output}"},
                },
            },
            outputs={"result": {"type": "string", "value": "${nodes.call_leaf.result}"}},
        )
        return h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "top_first": {
                        **_counting(counters["top_first"], "top-first"),
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "call_mid": {
                        "type": "pipeline",
                        "pipeline": "mid",
                        "input": {"upstream_output": "${nodes.top_first.output}"},
                    },
                    "after": {
                        **_counting(counters["after"], "after"),
                        "input": {"upstream_output": "${nodes.call_mid.result}"},
                    },
                }
            ),
        )

    def _counters(self, workspace: Path) -> dict[str, Path]:
        return {
            name: workspace / f"{name}.count"
            for name in ("top_first", "mid_first", "leaf_first", "leaf_second", "after")
        }

    def test_a_failure_two_levels_deep_is_continued_from_the_failed_node(self, workspace):
        counters = self._counters(workspace)
        flag = workspace / "flag"
        pipeline_path = self._two_levels(workspace, counters, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        flag.write_text("fixed")

        plan = _plan(workspace, pipeline_path, store, source_id)
        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        assert plan["top_first"] == ("reuse", None)
        assert plan["call_mid"][0] == "rerun"
        assert plan["call_mid/mid_first"] == ("reuse", None)
        assert plan["call_mid/call_leaf/leaf_first"] == ("reuse", None)
        assert plan["call_mid/call_leaf/leaf_second"] == ("rerun", "failed")
        assert [_count(counters[name]) for name in ("top_first", "mid_first", "leaf_first")] == [
            1,
            1,
            1,
        ]
        assert _count(counters["leaf_second"]) == 2
        assert _count(counters["after"]) == 1
        completed = {
            row["node_id"]
            for row in store.list_node_runs(continuation_id)
            if row["status"] == "completed"
        }
        assert {"top_first", "call_mid", "after"} <= completed

    def test_a_completed_pipeline_node_is_reused_as_one_result(self, workspace):
        counters = self._counters(workspace)
        flag = workspace / "flag"
        pipeline_path = self._two_levels(workspace, counters, flag)
        flag.write_text("fixed")
        store = h.make_identity_store(workspace)
        source_id = _new_run(store)
        _execute(workspace, pipeline_path, store, source_id)
        store.transition_run(source_id, "failed", failure_reason="a later node failed")

        plan = _plan(workspace, pipeline_path, store, source_id)

        assert plan["call_mid"] == ("reuse", None)
        assert not any(key.startswith("call_mid/") for key in plan)

    def test_a_callee_ending_ends_the_continuation_as_it_ends_a_first_run(self, workspace):
        counters = self._counters(workspace)
        flag = workspace / "flag"
        pipeline_path = self._two_levels(
            workspace,
            counters,
            flag,
            leaf_extra={"ends_run": {"status": "completed", "message": "done in the callee"}},
        )
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        flag.write_text("fixed")

        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        run = store.get_run(continuation_id)
        assert run["end_status"] == "completed"
        assert run["end_message"] == "done in the callee"
        assert _count(counters["after"]) == 0
        assert _count(counters["leaf_first"]) == 1


class TestFanOutRegion:
    def _pipeline(self, workspace: Path, counter: Path, flag: Path) -> Path:
        return h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "spread": {
                        "type": "fan-out",
                        "items": ["a", "b"],
                        "input": {"u": "${nodes.begin.output}"},
                    },
                    "work": {
                        "type": "script",
                        "script": (
                            "ITEM=$(python3 -c 'import json,sys; print(json.load(sys.stdin)[\"item\"])'); "
                            f'echo "$ITEM" >> {counter}; '
                            f'if [ "$ITEM" = b ]; then test -f {flag} || exit 1; fi; echo done'
                        ),
                        "outputs": {"output": "stdout"},
                        "input": {"u": "${nodes.spread.output}", "item": "${item.value}"},
                    },
                    "join": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
                }
            ),
        )

    def test_an_incomplete_region_reruns_whole(self, workspace):
        counter = workspace / "work.count"
        flag = workspace / "flag"
        pipeline_path = self._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        executed_before = _count(counter)
        flag.write_text("fixed")

        plan = _plan(workspace, pipeline_path, store, source_id)
        _continue(workspace, pipeline_path, store, source_id)

        assert plan["begin"] == ("reuse", None)
        region_reasons = {plan[key][1] for key in ("spread", "work", "join")}
        # Concurrent branches: the failing branch may end first and cancel its sibling.
        assert region_reasons & {"region_incomplete", "failed", "cancelled"}
        assert all(plan[key][0] == "rerun" for key in ("spread", "work", "join"))
        assert _count(counter) - executed_before == 2

    def test_a_completed_region_is_reused_whole(self, workspace):
        counter = workspace / "work.count"
        flag = workspace / "flag"
        flag.write_text("fixed")
        pipeline_path = self._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _new_run(store)
        _execute(workspace, pipeline_path, store, source_id)
        store.transition_run(source_id, "failed", failure_reason="a later failure")
        executed_before = _count(counter)

        plan = _plan(workspace, pipeline_path, store, source_id)
        _continue(workspace, pipeline_path, store, source_id)

        assert all(plan[key][0] == "reuse" for key in ("begin", "spread", "work", "join"))
        assert _count(counter) == executed_before

    def test_a_changed_fan_out_items_list_reruns_the_whole_region(self, workspace):
        counter = workspace / "work.count"
        flag = workspace / "flag"
        flag.write_text("fixed")
        pipeline_path = self._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _new_run(store)
        _execute(workspace, pipeline_path, store, source_id)
        store.transition_run(source_id, "failed", failure_reason="a later failure")
        executed_before = _count(counter)
        pipeline_path.write_text(pipeline_path.read_text().replace("- b", "- c"))

        plan = _plan(workspace, pipeline_path, store, source_id)
        _continue(workspace, pipeline_path, store, source_id)

        assert plan["begin"] == ("reuse", None)
        assert all(plan[key][0] == "rerun" for key in ("spread", "work", "join"))
        assert _count(counter) - executed_before == 2


class TestSequentialFanOutContinuation:
    """REQ-BUG-035 AC-003: a sequential fan-out resumes at the branch that failed."""

    def _pipeline(self, workspace: Path, counter: Path, flag: Path, items=("a", "b", "c")) -> Path:
        return h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "spread": {
                        "type": "fan-out",
                        "items": list(items),
                        "concurrency": "sequential",
                        "outputs": {"results": "${nodes.work.output}[]"},
                        "input": {"u": "${nodes.begin.output}"},
                    },
                    "work": {
                        "type": "script",
                        "script": (
                            "ITEM=$(python3 -c 'import json,sys; print(json.load(sys.stdin)[\"item\"])'); "
                            f'echo "$ITEM" >> {counter}; '
                            f'if [ "$ITEM" = b ]; then test -f {flag} || exit 1; fi; echo "out-$ITEM"'
                        ),
                        "outputs": {"output": "stdout"},
                        "input": {"u": "${nodes.spread.output}", "item": "${item.value}"},
                    },
                    "join": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
                }
            ),
        )

    def _results(self, workspace: Path, run_id: str) -> list:
        raw = h.make_store(workspace).get_variable(run_id, "nodes.spread.output", "results")
        return [json.loads(value)["output"] for value in json.loads(raw)]

    def test_the_continuation_reuses_completed_branches_and_resumes_at_the_failed_one(
        self, workspace
    ):
        counter = workspace / "work.count"
        flag = workspace / "flag"
        pipeline_path = self._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        assert counter.read_text().split() == ["a", "b"]
        flag.write_text("fixed")

        plan = _plan(workspace, pipeline_path, store, source_id)
        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        assert plan["begin"] == ("reuse", None)
        assert plan["spread.branches.0"] == ("reuse", None)
        assert "spread.branches.1" not in plan
        assert counter.read_text().split() == ["a", "b", "b", "c"]
        assert self._results(workspace, continuation_id) == ["out-a", "out-b", "out-c"]
        rows = h.make_store(workspace).get_instance_rows(
            "test-pipeline", "spread", run_id=continuation_id
        )
        assert [row["status"] for row in rows] == ["complete"] * 3
        reused = [
            row
            for row in store.list_node_runs(continuation_id)
            if row.get("reused_from_node_run_id") and "branches" in row["node_id"]
        ]
        assert [row["item_key"] for row in reused] == ["spread/0"]

    def test_a_changed_items_list_reruns_every_branch(self, workspace):
        counter = workspace / "work.count"
        flag = workspace / "flag"
        pipeline_path = self._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        flag.write_text("fixed")
        self._pipeline(workspace, counter, flag, items=("a", "b", "d"))

        plan = _plan(workspace, pipeline_path, store, source_id)
        _continue(workspace, pipeline_path, store, source_id)

        assert not any(".branches." in key for key in plan)
        assert counter.read_text().split() == ["a", "b", "a", "b", "d"]

    def test_a_parallel_fan_out_still_reruns_whole(self, workspace):
        counter = workspace / "work.count"
        flag = workspace / "flag"
        pipeline_path = self._pipeline(workspace, counter, flag)
        document = yaml.safe_load(pipeline_path.read_text())
        document["pipeline"]["nodes"]["spread"].pop("concurrency")
        pipeline_path.write_text(yaml.dump(document))
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        branches_run_by_the_source = len(counter.read_text().split())
        flag.write_text("fixed")

        plan = _plan(workspace, pipeline_path, store, source_id)
        _continue(workspace, pipeline_path, store, source_id)

        assert not any(".branches." in key for key in plan)
        # Parallel branches run concurrently, so which branches the failed source got to start
        # before its failure cancelled the rest is not fixed, and neither is the order in which
        # the continuation's branches finish. Only the set the continuation ran is stable: every
        # branch.
        continuation_branches = counter.read_text().split()[branches_run_by_the_source:]
        assert sorted(continuation_branches) == ["a", "b", "c"]

    def _branch_retry_pipeline(
        self,
        workspace: Path,
        failing_item: str,
        *,
        fails_on: str = "= 2",
        outer_retry: bool = False,
    ) -> Path:
        """Branches `first -> gate? -> decide` that always retry, twice at most.

        `decide` of *failing_item* fails on the executions *fails_on* selects until the file `flag`
        exists. `gate` runs in the first attempt only, so a finished branch skipped it last.
        """
        calls = workspace / "calls"
        item = "ITEM=$(python3 -c 'import json,sys; print(json.load(sys.stdin)[\"item\"])'); "
        count = f'N=$(grep -c "^$0 $ITEM$" {calls}); '

        def script(name: str, body: str) -> str:
            record = f'echo "{name} $ITEM" >> {calls}; '
            return item + record + count.replace("$0", name) + body

        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "spread": {
                "type": "fan-out",
                "items": ["a", "b", "c"],
                "concurrency": "sequential",
                "input": {"u": "${nodes.begin.output}"},
            },
            "first": {
                "type": "script",
                "script": script(
                    "first",
                    'if [ "$N" = 1 ]; then G=open; else G=shut; fi; '
                    'printf \'{"gate": "%s"}\' "$G" > "$ARTALIZED_OUTPUT_FILE"',
                ),
                "outputs": {"gate": {"type": "string"}},
                "input": {"u": "${nodes.spread.output}", "item": "${item.value}"},
            },
            "gate": {
                "type": "script",
                "script": script("gate", "echo ok"),
                "outputs": {"output": "stdout"},
                "input": {
                    "u": {"from": "${nodes.first.gate}", "when": "nodes.first.gate == 'open'"},
                    "item": "${item.value}",
                },
            },
            "decide": {
                "type": "script",
                "script": script(
                    "decide",
                    f'if [ "$ITEM" = {failing_item} ] && [ "$N" {fails_on} ] '
                    f"&& [ ! -f {workspace / 'flag'} ]; then exit 1; fi; "
                    'printf \'{"verdict": "retry"}\' > "$ARTALIZED_OUTPUT_FILE"',
                ),
                "outputs": {"verdict": {"type": "string"}},
                "input": {
                    "u": "${nodes.first.gate}",
                    "g": "${nodes.gate.output}",
                    "item": "${item.value}",
                },
                "retry": {
                    "max_attempts": 2,
                    "from": "first",
                    "when": "nodes.decide.verdict == 'retry'",
                },
            },
            "join": {"type": "merge", "input": {"u": "${nodes.decide.verdict}"}},
        }
        if outer_retry:
            nodes["outer"] = {
                "type": "script",
                "script": 'printf \'{"again": "yes"}\' > "$ARTALIZED_OUTPUT_FILE"',
                "outputs": {"again": {"type": "string"}},
                "input": {"u": "${nodes.join.output}"},
                "retry": {
                    "max_attempts": 1,
                    "from": "spread",
                    "when": "nodes.outer.again == 'yes'",
                },
            }
        return h.write_pipeline(workspace, h.minimal_pipeline(nodes))

    def _calls(self, workspace: Path, node_id: str) -> list[str]:
        lines = (workspace / "calls").read_text().splitlines()
        return [line.split()[1] for line in lines if line.split()[0] == node_id]

    def _branch_attempts(self, store, run_id: str, node_id: str, index: int) -> list[tuple]:
        return [
            (row["attempt"], row["status"])
            for row in store.list_node_runs(run_id)
            if row["node_id"] == f"spread.branches.{index}.nodes.{node_id}"
        ]

    def _decide_budget(self, workspace, pipeline_path, store, source_id) -> str | None:
        entries = build_continuation_plan(
            workspace_root=workspace,
            pipeline_path=pipeline_path,
            state=h.make_store(workspace),
            identity_store=store,
            source_run_id=source_id,
        )
        by_id = {entry["node_id"]: entry for entry in entries}
        return by_id["decide"].get("retry_budget")

    def test_a_branch_retry_continues_with_the_attempts_left(self, workspace):
        pipeline_path = self._branch_retry_pipeline(workspace, "b")
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        assert self._calls(workspace, "first") == ["a"] * 3 + ["b"] * 2
        (workspace / "flag").write_text("fixed")

        budget = self._decide_budget(workspace, pipeline_path, store, source_id)
        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        # `a` is taken over, `b` has the attempt that failed and one retry left, `c` all three.
        assert self._calls(workspace, "first")[5:] == ["b"] * 2 + ["c"] * 3
        assert budget == "continued"
        attempts = {
            index: [
                attempt
                for attempt, _ in self._branch_attempts(store, continuation_id, "first", index)
            ]
            for index in range(3)
        }
        assert attempts == {0: [3], 1: [2, 3], 2: [1, 2, 3]}
        assert self._branch_attempts(store, continuation_id, "gate", 0) == [(3, "skipped")]

    def test_a_branch_retry_in_the_first_branch_continues_with_nothing_to_reuse(self, workspace):
        pipeline_path = self._branch_retry_pipeline(workspace, "a")
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        (workspace / "flag").write_text("fixed")

        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        assert self._calls(workspace, "first") == ["a"] * 4 + ["b"] * 3 + ["c"] * 3
        assert self._branch_attempts(store, continuation_id, "decide", 0) == [
            (2, "completed"),
            (3, "completed"),
        ]

    def test_a_branch_retry_keeps_its_count_over_a_second_continuation(self, workspace):
        pipeline_path = self._branch_retry_pipeline(workspace, "b", fails_on="-ge 2")
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        second_id = _new_run(store, parent_run_id=source_id, is_continuation=True)
        with pytest.raises(Exception):
            _execute(workspace, pipeline_path, store, second_id)
        store.transition_run(second_id, "failed", failure_reason="failed")
        (workspace / "flag").write_text("fixed")

        third_id = _continue(workspace, pipeline_path, store, second_id)

        assert [a for a, _ in self._branch_attempts(store, third_id, "first", 1)] == [2, 3]

    def test_a_branch_retry_starts_over_when_the_item_changed(self, workspace):
        pipeline_path = self._branch_retry_pipeline(workspace, "a")
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        (workspace / "flag").write_text("fixed")
        document = yaml.safe_load(pipeline_path.read_text())
        document["pipeline"]["nodes"]["spread"]["items"] = ["d", "b"]
        pipeline_path.write_text(yaml.dump(document))

        _continue(workspace, pipeline_path, store, source_id)

        assert self._calls(workspace, "first")[2:] == ["d"] * 3 + ["b"] * 3

    def test_an_outer_retry_after_a_branch_retry_repeats_every_branch(self, workspace):
        """What the continuation took over holds for the first round of the fan-out only."""
        pipeline_path = self._branch_retry_pipeline(workspace, "b", outer_retry=True)
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        (workspace / "flag").write_text("fixed")

        _continue(workspace, pipeline_path, store, source_id)

        second_round = ["a"] * 3 + ["b"] * 3 + ["c"] * 3
        assert self._calls(workspace, "first")[5:] == ["b"] * 2 + ["c"] * 3 + second_round

    def test_a_branch_retry_starts_over_after_an_incomplete_run(self, workspace):
        pipeline_path = self._branch_retry_pipeline(workspace, "b")
        document = yaml.safe_load(pipeline_path.read_text())
        nodes = document["pipeline"]["nodes"]
        nodes["spread"]["policy"] = "partial_success"
        nodes["stop"] = {
            "type": "script",
            "script": "echo stopping",
            "input": {"u": "${nodes.join.output}"},
            "ends_run": {"status": "halted", "message": "stopped"},
        }
        pipeline_path.write_text(yaml.dump(document))
        store = h.make_identity_store(workspace)
        source_id = _new_run(store)
        _execute(workspace, pipeline_path, store, source_id)
        assert store.transition_run(source_id, "completed")["status"] == "incomplete"
        assert self._calls(workspace, "first") == ["a"] * 3 + ["b"] * 2 + ["c"] * 3
        (workspace / "flag").write_text("fixed")

        _continue(workspace, pipeline_path, store, source_id)

        assert self._calls(workspace, "first")[8:] == ["b"] * 3 + ["c"] * 3


class TestRetryRegion:
    def _pipeline(self, workspace: Path, counter: Path, flag: Path) -> Path:
        decide = (
            f"echo x >> {counter}; "
            f'if [ "$(wc -l < {counter})" -ge 2 ] && [ ! -f {flag} ]; then exit 1; fi; '
            'printf \'{"verdict": "retry"}\' > "$ARTALIZED_OUTPUT_FILE"'
        )
        return h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "entry": {
                        "type": "script",
                        "script": "echo go",
                        "outputs": {"output": "stdout"},
                    },
                    "decide": {
                        "type": "script",
                        "script": decide,
                        "input": {"value": "${nodes.entry.output}"},
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": 1,
                            "from": "entry",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                    "downstream": {
                        "type": "script",
                        "script": "echo after",
                        "outputs": {"output": "stdout"},
                        "input": {"value": "${nodes.decide.verdict}"},
                    },
                }
            ),
        )

    def test_the_continuation_continues_from_the_attempt_count_the_source_reached(self, workspace):
        counter = workspace / "decide.count"
        flag = workspace / "flag"
        pipeline_path = self._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        assert _count(counter) == 2
        flag.write_text("fixed")

        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        # The source spent its one retry; the continuation runs the failed attempt again,
        # still says "retry", and falls through to downstream instead of retrying again.
        assert _count(counter) == 3
        rows = {row["node_id"] for row in store.list_node_runs(continuation_id)}
        assert "downstream" in rows

    def test_a_source_run_without_a_retry_record_counts_from_the_attempt_number(self, workspace):
        counter = workspace / "decide.count"
        flag = workspace / "flag"
        pipeline_path = self._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        h.make_store(workspace).clear_scope(source_id, "nodes.decide.retry")
        flag.write_text("fixed")

        _continue(workspace, pipeline_path, store, source_id)

        assert _count(counter) == 3

    def _nested_pipeline(self, workspace: Path, counters: dict[str, Path], fails_on: str) -> Path:
        def deciding(name: str, upstream: str, max_attempts: int) -> dict:
            return {
                "type": "script",
                "script": f"echo x >> {counters[name]}; "
                'printf \'{"verdict": "retry"}\' > "$ARTALIZED_OUTPUT_FILE"',
                "input": {"value": upstream},
                "outputs": {"verdict": {"type": "string"}},
                "retry": {
                    "max_attempts": max_attempts,
                    "from": "entry",
                    "when": f"nodes.{name}.verdict == 'retry'",
                },
            }

        entry = (
            f"echo x >> {counters['entry']}; "
            f'case "$(wc -l < {counters["entry"]} | tr -d " ")" in {fails_on}) exit 1;; esac; echo go'
        )
        return h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "entry": {
                        "type": "script",
                        "script": entry,
                        "outputs": {"output": "stdout"},
                    },
                    "inner": deciding("inner", "${nodes.entry.output}", 1),
                    "outer": deciding("outer", "${nodes.inner.verdict}", 3),
                }
            ),
        )

    @pytest.mark.parametrize(
        ("fails_on", "continuations"),
        [
            pytest.param("3", 1, id="first-step-of-the-second-outer-round"),
            pytest.param("2", 1, id="inner-retry-before-any-outer-retry"),
            pytest.param("3|4", 2, id="second-continuation"),
        ],
    )
    def test_a_retry_around_a_retry_keeps_the_rounds_it_has_left(
        self, workspace, fails_on, continuations
    ):
        counters = {name: workspace / f"{name}.count" for name in ("entry", "inner", "outer")}
        pipeline_path = self._nested_pipeline(workspace, counters, fails_on)
        store = h.make_identity_store(workspace)
        run_id = _fail_source(workspace, pipeline_path, store)
        for _ in range(continuations - 1):
            run_id = _new_run(store, parent_run_id=run_id, is_continuation=True)
            with pytest.raises(Exception):
                _execute(workspace, pipeline_path, store, run_id)
            store.transition_run(run_id, "failed", failure_reason="failed")

        _continue(workspace, pipeline_path, store, run_id)

        # As in an uninterrupted run: four outer rounds of two inner ones, plus the failures.
        assert _count(counters["outer"]) == 4
        assert _count(counters["inner"]) == 8
        assert _count(counters["entry"]) == 8 + continuations


class TestCalledPipelineWhoseNodesAreAllReused:
    """A calling node that runs again reports what a fresh execution reports."""

    def _pipeline(self, workspace: Path, counters: dict[str, Path], flag: Path) -> Path:
        _write_child(
            workspace,
            "callee",
            {
                "callee_first": _counting(counters["callee_first"], "callee-first"),
                "callee_last": {
                    **_counting(counters["callee_last"], "callee-last"),
                    "input": {"upstream": "${nodes.callee_first.output}"},
                },
            },
            outputs={"result": {"type": "string", "value": "${nodes.callee_last.output}"}},
        )
        return h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "prepare": {
                        **_counting(counters["prepare"], "prepare"),
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "call": {
                        "type": "pipeline",
                        "pipeline": "callee",
                        "input": {"upstream_output": "${nodes.prepare.output}"},
                    },
                    "report": {
                        "type": "script",
                        "script": f"test -f {flag} && echo reported",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "whole": "${nodes.call.output}",
                            "declared": "${nodes.call.result}",
                        },
                    },
                }
            ),
        )

    def test_the_calling_node_records_the_output_of_the_last_reused_node(self, workspace):
        counters = {
            name: workspace / f"{name}.count" for name in ("prepare", "callee_first", "callee_last")
        }
        flag = workspace / "flag"
        pipeline_path = self._pipeline(workspace, counters, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        flag.write_text("fixed")
        continuation_id = _new_run(
            store, parent_run_id=source_id, is_continuation=True, continuation_rerun=["call"]
        )

        plan = {
            entry["node_id"]: (entry["decision"], entry["reason"])
            for entry in build_continuation_plan(
                workspace_root=workspace,
                pipeline_path=pipeline_path,
                state=h.make_store(workspace),
                identity_store=store,
                source_run_id=source_id,
                rerun=["call"],
            )
        }
        _execute(workspace, pipeline_path, store, continuation_id)

        assert plan["prepare"] == ("reuse", None)
        assert plan["call"] == ("rerun", "requested")
        assert plan["call/callee_first"] == ("reuse", None)
        assert plan["call/callee_last"] == ("reuse", None)
        assert _count(counters["prepare"]) == 1
        assert _count(counters["callee_first"]) == 1
        assert _count(counters["callee_last"]) == 1
        state = h.make_store(workspace)
        for key in ("whole", "declared"):
            fresh = state.get_variable(source_id, "nodes.report.input", key)
            assert fresh
            assert state.get_variable(continuation_id, "nodes.report.input", key) == fresh
        rows = {row["node_id"]: row for row in store.list_node_runs(continuation_id)}
        source_rows = {row["node_id"]: row for row in store.list_node_runs(source_id)}
        assert rows["call"]["output"] == source_rows["call"]["output"] is not None
        assert rows["report"]["status"] == "completed"


class TestCalledPipelineAfterNewWork:
    """A called pipeline works on what earlier nodes leave behind, which its inputs do not show."""

    def _pipeline(self, workspace: Path, seen: Path, check: dict, after_check: dict) -> Path:
        work = workspace / "work"
        _write_child(
            workspace,
            "check",
            {
                "read_work": {
                    "type": "script",
                    "script": f"wc -l < {work} | tee -a {seen}",
                    "outputs": {"output": "stdout"},
                },
                "judge": {**check, "input": {"upstream": "${nodes.read_work.output}"}},
            },
            outputs={"result": {"type": "string", "value": "${nodes.read_work.output}"}},
        )
        return h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "implement": {
                        "type": "script",
                        "script": f"echo x >> {work}; echo done",
                        "outputs": {"output": "stdout"},
                    },
                    "call_check": {
                        "type": "pipeline",
                        "pipeline": "check",
                        "input": {"upstream_output": "${nodes.implement.output}"},
                    },
                    **after_check,
                }
            ),
        )

    def test_it_runs_whole_when_a_node_before_it_runs_again(self, workspace):
        flag, seen = workspace / "flag", workspace / "seen"
        judge = _counting(workspace / "judge.count", "ok", requires=flag)
        pipeline_path = self._pipeline(workspace, seen, judge, {})
        store = h.make_identity_store(workspace)
        source_id = _fail_source(workspace, pipeline_path, store)
        flag.write_text("fixed")

        plan = {
            entry["node_id"]: (entry["decision"], entry["reason"])
            for entry in build_continuation_plan(
                workspace_root=workspace,
                pipeline_path=pipeline_path,
                state=h.make_store(workspace),
                identity_store=store,
                source_run_id=source_id,
                rerun=["implement"],
            )
        }
        continuation_id = _new_run(
            store, parent_run_id=source_id, is_continuation=True, continuation_rerun=["implement"]
        )
        _execute(workspace, pipeline_path, store, continuation_id)

        assert plan["call_check"] == ("rerun", "failed")
        assert plan["call_check/read_work"] == ("rerun", "upstream_rerun")
        assert seen.read_text().split() == ["1", "2"]

    def test_a_new_round_does_not_take_over_the_same_round_of_the_source_run(self, workspace):
        seen = workspace / "seen"
        decide = {
            "type": "script",
            "script": 'printf \'{"verdict": "retry"}\' > "$ARTALIZED_OUTPUT_FILE"',
            "input": {"value": "${nodes.call_check.result}"},
            "outputs": {"verdict": {"type": "string"}},
            "retry": {
                "max_attempts": 1,
                "from": "implement",
                "when": "nodes.decide.verdict == 'retry'",
            },
        }
        stop = {
            "type": "script",
            "script": "echo stopping",
            "input": {"value": "${nodes.decide.verdict}"},
            "ends_run": {"status": "halted", "message": "budget spent"},
        }
        pipeline_path = self._pipeline(
            workspace,
            seen,
            _counting(workspace / "judge.count", "ok"),
            {"decide": decide, "stop": stop},
        )
        store = h.make_identity_store(workspace)
        source_id = _new_run(store)
        _execute(workspace, pipeline_path, store, source_id)
        assert store.transition_run(source_id, "completed")["status"] == "incomplete"
        assert seen.read_text().split() == ["1", "2"]

        _continue(workspace, pipeline_path, store, source_id)

        assert seen.read_text().split() == ["1", "2", "3"]
