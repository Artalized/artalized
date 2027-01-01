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

"""Continuing a run that ended `incomplete` (REQ-PIPELINE-136 AC-001).

Every node is a script, so no model is called. A run that a node ended `halted`, or
whose `delivery_verdict` node reported `fail`, ends `incomplete`; its continuation
runs the node that declared the outcome again with the reason `ended_run`.
"""

from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.run_continuation import (
    CONTINUABLE_RUN_STATUSES,
    REASON_CODES,
    retry_budget_run_id,
    run_ended_incomplete,
)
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


def _counting(counter: Path, output: str) -> dict:
    return {
        "type": "script",
        "script": f"echo x >> {counter}; echo {output}",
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


def _end_incomplete(workspace: Path, pipeline_path: Path, store: IdentityStore) -> str:
    """Run the pipeline once; the declared ending settles the run as `incomplete`."""
    source_id = _new_run(store)
    _execute(workspace, pipeline_path, store, source_id)
    settled = store.transition_run(source_id, "completed")
    assert settled["status"] == "incomplete"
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


def _entries(workspace, pipeline_path, store, source_id) -> dict[str, dict]:
    entries = build_continuation_plan(
        workspace_root=workspace,
        pipeline_path=pipeline_path,
        state=h.make_store(workspace),
        identity_store=store,
        source_run_id=source_id,
    )
    return {entry["node_id"]: entry for entry in entries}


def _ready_gate(flag: Path) -> dict:
    """A gate that halts the run while `flag` is absent."""
    return {
        "type": "script",
        "script": (
            f"if [ -f {flag} ]; then printf '{{\"ready\": true}}'; "
            f'else printf \'{{"ready": false}}\'; fi > "$ARTALIZED_OUTPUT_FILE"'
        ),
        "input": {"value": "${nodes.prepare.output}"},
        "outputs": {"ready": {"type": "boolean"}},
        "ends_run": {
            "status": "halted",
            "message": "waiting for the flag",
            "when": {"output": "ready", "equals": False},
        },
    }


class TestTheStatuses:
    def test_incomplete_is_continuable_and_completed_is_not(self) -> None:
        assert CONTINUABLE_RUN_STATUSES == ("failed", "cancelled", "incomplete")
        assert "completed" not in CONTINUABLE_RUN_STATUSES

    def test_ended_run_is_a_reason_code(self) -> None:
        assert "ended_run" in REASON_CODES


class TestTheRecordOfAnIncompleteRun:
    def test_a_halted_run_is_recognised_so_the_engine_keeps_its_record(self, workspace):
        counter, flag = workspace / "prepare.count", workspace / "ready"
        pipeline_path = TestAConditionalHaltIsContinued()._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        halted_id = _new_run(store)
        _execute(workspace, pipeline_path, store, halted_id)
        flag.write_text("ready")
        finished_id = _new_run(store)
        _execute(workspace, pipeline_path, store, finished_id)

        assert run_ended_incomplete(store, halted_id) is True
        assert run_ended_incomplete(store, finished_id) is False


class TestAConditionalHaltIsContinued:
    def _pipeline(self, workspace: Path, counter: Path, flag: Path) -> Path:
        return h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "prepare": _counting(counter, "prepared"),
                    "gate": _ready_gate(flag),
                    "finish": {
                        "type": "script",
                        "script": "echo finished",
                        "input": {"ready": "${nodes.gate.ready}"},
                    },
                }
            ),
        )

    def test_the_gate_runs_again_once_the_flag_exists_and_the_run_completes(self, workspace):
        counter, flag = workspace / "prepare.count", workspace / "ready"
        pipeline_path = self._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _end_incomplete(workspace, pipeline_path, store)
        assert _count(counter) == 1
        flag.write_text("ready")

        plan = _plan(workspace, pipeline_path, store, source_id)
        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        assert plan["prepare"] == ("reuse", None)
        assert plan["gate"] == ("rerun", "ended_run")
        assert plan["finish"] == ("rerun", "upstream_rerun")
        assert _count(counter) == 1
        ran = {row["node_id"] for row in store.list_node_runs(continuation_id)}
        assert {"gate", "finish"} <= ran
        settled = store.transition_run(continuation_id, "completed")
        assert settled["status"] == "completed"

    def test_the_gate_halts_again_while_the_flag_is_still_absent(self, workspace):
        counter, flag = workspace / "prepare.count", workspace / "ready"
        pipeline_path = self._pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _end_incomplete(workspace, pipeline_path, store)

        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        assert _count(counter) == 1
        assert store.transition_run(continuation_id, "completed")["status"] == "incomplete"


class TestAnUnconditionalEndingBehindARoutingNode:
    def _pipeline(self, workspace: Path, counter: Path) -> Path:
        return h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "prepare": _counting(counter, "prepared"),
                    "route": {
                        "type": "script",
                        "script": "echo routed",
                        "input": {"value": "${nodes.prepare.output}"},
                        "outputs": {"output": "stdout"},
                    },
                    "stop": {
                        "type": "script",
                        "script": "echo stopping",
                        "input": {"value": "${nodes.route.output}"},
                        "outputs": {"output": "stdout"},
                        "ends_run": {"status": "halted", "message": "stopped"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"value": "${nodes.stop.output}"},
                    },
                }
            ),
        )

    def test_the_ending_node_and_the_node_leading_to_it_run_again_and_earlier_nodes_are_reused(
        self, workspace
    ):
        counter = workspace / "prepare.count"
        pipeline_path = self._pipeline(workspace, counter)
        store = h.make_identity_store(workspace)
        source_id = _end_incomplete(workspace, pipeline_path, store)

        plan = _plan(workspace, pipeline_path, store, source_id)

        assert plan["prepare"] == ("reuse", None)
        assert plan["route"] == ("rerun", "ended_run")
        assert plan["stop"] == ("rerun", "ended_run")
        assert plan["after"] == ("rerun", "upstream_rerun")

    def test_a_failed_ending_keeps_the_rule_of_the_earlier_requirement(self, workspace):
        pipeline_path = h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "prepare": _counting(workspace / "c", "prepared"),
                    "stop": {
                        "type": "script",
                        "script": "echo stopping",
                        "input": {"value": "${nodes.prepare.output}"},
                        "ends_run": {"status": "failed", "message": "broke"},
                    },
                }
            ),
        )
        store = h.make_identity_store(workspace)
        source_id = _new_run(store)
        with pytest.raises(Exception):
            _execute(workspace, pipeline_path, store, source_id)
        store.transition_run(source_id, "failed", failure_reason="broke")

        plan = _plan(workspace, pipeline_path, store, source_id)

        assert plan["prepare"] == ("reuse", None)
        assert plan["stop"] == ("rerun", "failed")


class TestADeliveryVerdictThatFailed:
    def test_the_verdict_node_runs_again_with_ended_run(self, workspace):
        flag = workspace / "delivered"
        counter = workspace / "prepare.count"
        pipeline_path = h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "prepare": _counting(counter, "prepared"),
                    "judge": {
                        "type": "script",
                        "script": (
                            f"if [ -f {flag} ]; then v=pass; else v=fail; fi; "
                            'printf \'{"verdict": "%s", "why": "checked"}\' "$v" '
                            '> "$ARTALIZED_OUTPUT_FILE"'
                        ),
                        "input": {"value": "${nodes.prepare.output}"},
                        "outputs": {
                            "verdict": {"type": "enum", "values": ["pass", "fail"]},
                            "why": {"type": "string"},
                        },
                        "delivery_verdict": {"output": "verdict", "reason": "why"},
                    },
                }
            ),
        )
        store = h.make_identity_store(workspace)
        source_id = _end_incomplete(workspace, pipeline_path, store)
        flag.write_text("yes")

        plan = _plan(workspace, pipeline_path, store, source_id)
        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        assert plan["prepare"] == ("reuse", None)
        assert plan["judge"] == ("rerun", "ended_run")
        assert _count(counter) == 1
        assert store.transition_run(continuation_id, "completed")["status"] == "completed"


class TestARetryRegionAfterAnIncompleteRun:
    def _pipeline(self, workspace: Path, counter: Path) -> Path:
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
                        "script": (
                            f"echo x >> {counter}; "
                            'printf \'{"verdict": "retry"}\' > "$ARTALIZED_OUTPUT_FILE"'
                        ),
                        "input": {"value": "${nodes.entry.output}"},
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": 1,
                            "from": "entry",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                    "stop": {
                        "type": "script",
                        "script": "echo stopping",
                        "input": {"value": "${nodes.decide.verdict}"},
                        "ends_run": {"status": "halted", "message": "budget spent"},
                    },
                }
            ),
        )

    def test_a_region_with_a_node_that_runs_again_starts_with_its_full_budget(self, workspace):
        counter = workspace / "decide.count"
        pipeline_path = self._pipeline(workspace, counter)
        store = h.make_identity_store(workspace)
        source_id = _end_incomplete(workspace, pipeline_path, store)
        assert _count(counter) == 2

        entries = _entries(workspace, pipeline_path, store, source_id)
        _continue(workspace, pipeline_path, store, source_id)

        assert entries["decide"]["reason"] == "ended_run"
        assert entries["decide"]["retry_budget"] == "full"
        assert _count(counter) == 4

    def test_a_failed_source_run_still_continues_from_the_attempt_count_reached(self, workspace):
        counter, flag = workspace / "decide.count", workspace / "flag"
        decide = (
            f"echo x >> {counter}; "
            f'if [ "$(wc -l < {counter})" -ge 2 ] && [ ! -f {flag} ]; then exit 1; fi; '
            'printf \'{"verdict": "retry"}\' > "$ARTALIZED_OUTPUT_FILE"'
        )
        pipeline_path = h.write_pipeline(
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
                }
            ),
        )
        store = h.make_identity_store(workspace)
        source_id = _new_run(store)
        with pytest.raises(Exception):
            _execute(workspace, pipeline_path, store, source_id)
        store.transition_run(source_id, "failed", failure_reason="failed")

        entries = _entries(workspace, pipeline_path, store, source_id)

        assert entries["decide"]["retry_budget"] == "continued"


class TestTheRunWhoseRetryBudgetAScriptSpends:
    """A script keeps its record of a retry loop under this id, so it must change exactly when the budget starts over."""

    def test_it_follows_failed_sources_and_stops_at_an_incomplete_one(self, workspace):
        flag, seen = workspace / "flag", workspace / "seen"
        pipeline_path = h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "work": {
                        "type": "script",
                        "script": (
                            f'echo "$ARTALIZED_RETRY_BUDGET_RUN_ID" >> {seen}; '
                            f"if [ ! -f {flag} ]; then exit 1; fi; echo done"
                        ),
                        "outputs": {"output": "stdout"},
                    },
                    "stop": {
                        "type": "script",
                        "script": "echo stopping",
                        "input": {"value": "${nodes.work.output}"},
                        "ends_run": {"status": "halted", "message": "stop"},
                    },
                }
            ),
        )
        store = h.make_identity_store(workspace)

        def fail(**overrides) -> str:
            run_id = _new_run(store, **overrides)
            with pytest.raises(Exception):
                _execute(workspace, pipeline_path, store, run_id)
            store.transition_run(run_id, "failed", failure_reason="failed")
            return run_id

        first = fail()
        second = fail(parent_run_id=first, is_continuation=True)
        flag.touch()
        third = _continue(workspace, pipeline_path, store, second)
        store.transition_run(third, "completed")
        flag.unlink()
        fourth = _new_run(store, parent_run_id=third, is_continuation=True)

        assert seen.read_text().split() == [first, first, first]
        assert retry_budget_run_id(store, fourth) == fourth
