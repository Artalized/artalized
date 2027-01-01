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

"""The deciding-node delivery verdict and the terminal ``incomplete`` run status (REQ-PIPELINE-112).

A pipeline declares one node whose verdict decides delivery through that node's
own declared outputs. A run whose deciding verdict fails ends ``incomplete`` --
distinct from ``completed`` and from ``failed`` with an error -- naming the node
and its reason; a passing verdict ends ``completed`` and a node error still ends
``failed``. A malformed declaration is refused at startup.
"""

import json
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    _resolve_delivery_verdict_failure,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import (
    IdentityStore,
    InvalidStateTransition,
    RunFailureKind,
    RunStatus,
)

_VERDICT_OUTPUTS = {
    "verdict": {"type": "enum", "values": ["pass", "fail"]},
    "reason": {"type": "string", "required": False},
}


def _deciding_pipeline(**decider_overrides) -> dict:
    """A three-node chain whose middle node decides delivery."""
    decider = {
        "type": "script",
        "script": "decide.sh",
        "input": {"upstream": "${nodes.build.output}"},
        "outputs": dict(_VERDICT_OUTPUTS),
        "delivery_verdict": {"output": "verdict", "reason": "reason"},
    }
    decider.update(decider_overrides)
    return {
        "build": {"type": "script", "script": "build.sh", "outputs": {"output": "stdout"}},
        "decide": decider,
        "report": {
            "type": "script",
            "script": "report.sh",
            "outputs": {"output": "stdout"},
            "input": {"upstream": "${nodes.decide.verdict}"},
        },
    }


def _drive(tmp_path: Path, nodes: dict, decide_output: dict | None):
    """Run ``nodes`` with a scripted ``decide`` node; return (executed, identity_store, run_id)."""
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    store = h.make_store(tmp_path)
    h.register(store, "test-pipeline")
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("test-pipeline", "main")
    run = identity_store.create_run(
        pipeline_id="test-pipeline",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    executed: list[str] = []

    def fake_execute(node, *args, **kwargs):
        executed.append(node.id)
        if node.id == "decide":
            return json.dumps(decide_output), None
        if node.output_schema:
            return json.dumps({"output": "ok"}), None
        return "ok", None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            "test-pipeline",
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    return executed, identity_store, run["id"]


class TestDeclarationParsing:
    def test_declaration_is_parsed_onto_the_node(self, tmp_path):
        path = h.write_pipeline(tmp_path, h.minimal_pipeline(_deciding_pipeline()))
        config = load_pipeline_config(path)
        deciding = next(node for node in config.nodes if node.id == "decide")
        assert deciding.delivery_verdict.output == "verdict"
        assert deciding.delivery_verdict.reason == "reason"
        assert next(node for node in config.nodes if node.id == "build").delivery_verdict is None

    @pytest.mark.parametrize(
        ("declaration", "fragment"),
        [
            ("verdict", "must be a mapping"),
            ({"output": "verdict"}, "missing required key"),
            ({"output": "verdict", "reason": "reason", "extra": 1}, "unexpected key"),
            ({"output": "", "reason": "reason"}, "non-empty string"),
            ({"output": "verdict", "reason": 7}, "non-empty string"),
        ],
    )
    def test_malformed_declaration_is_refused_at_load(self, tmp_path, declaration, fragment):
        path = h.write_pipeline(
            tmp_path, h.minimal_pipeline(_deciding_pipeline(delivery_verdict=declaration))
        )
        with pytest.raises(PipelineStartupError) as error:
            load_pipeline_config(path)
        assert fragment in str(error.value)


class TestStartupValidation:
    def test_well_formed_declaration_validates(self, tmp_path):
        path = h.write_pipeline(tmp_path, h.minimal_pipeline(_deciding_pipeline()))
        validate_pipeline_startup(tmp_path, path)

    def test_undeclared_verdict_output_is_refused(self, tmp_path):
        nodes = _deciding_pipeline(delivery_verdict={"output": "missing", "reason": "reason"})
        path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError) as error:
            validate_pipeline_startup(tmp_path, path)
        assert "'delivery_verdict.output' names 'missing'" in str(error.value)

    def test_undeclared_reason_output_is_refused(self, tmp_path):
        nodes = _deciding_pipeline(delivery_verdict={"output": "verdict", "reason": "missing"})
        path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError) as error:
            validate_pipeline_startup(tmp_path, path)
        assert "'delivery_verdict.reason' names 'missing'" in str(error.value)

    def test_verdict_that_is_not_a_pass_fail_enum_is_refused(self, tmp_path):
        outputs = {**_VERDICT_OUTPUTS, "verdict": {"type": "enum", "values": ["ok", "bad"]}}
        path = h.write_pipeline(tmp_path, h.minimal_pipeline(_deciding_pipeline(outputs=outputs)))
        with pytest.raises(PipelineStartupError) as error:
            validate_pipeline_startup(tmp_path, path)
        assert "enum of exactly 'pass' and 'fail'" in str(error.value)

    def test_reason_that_is_not_a_string_is_refused(self, tmp_path):
        outputs = {**_VERDICT_OUTPUTS, "reason": {"type": "boolean", "required": False}}
        path = h.write_pipeline(tmp_path, h.minimal_pipeline(_deciding_pipeline(outputs=outputs)))
        with pytest.raises(PipelineStartupError) as error:
            validate_pipeline_startup(tmp_path, path)
        assert "must be a string output" in str(error.value)

    def test_a_second_deciding_node_is_refused(self, tmp_path):
        nodes = _deciding_pipeline()
        nodes["report"] = {
            **nodes["report"],
            "outputs": dict(_VERDICT_OUTPUTS),
            "delivery_verdict": {"output": "verdict", "reason": "reason"},
        }
        path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError) as error:
            validate_pipeline_startup(tmp_path, path)
        assert "already declared by node 'decide'" in str(error.value)


class TestRunTerminalState:
    def test_failing_verdict_settles_the_run_incomplete_naming_node_and_reason(self, tmp_path):
        executed, store, run_id = _drive(
            tmp_path,
            _deciding_pipeline(),
            {"verdict": "fail", "reason": "open-feedback: 2 findings remain"},
        )
        store.transition_run(run_id, RunStatus.COMPLETED)
        run = store.get_run(run_id)

        assert run["status"] == RunStatus.INCOMPLETE.value
        assert run["failure_reason"] == "decide: open-feedback: 2 findings remain"
        assert run["failure_kind"] == RunFailureKind.VERDICT_FAILED.value
        assert run["end_timestamp"] is not None
        # The run is not stopped: every node downstream of the decider still ran.
        assert executed == ["build", "decide", "report"]

    def test_passing_verdict_settles_the_run_completed(self, tmp_path):
        _, store, run_id = _drive(tmp_path, _deciding_pipeline(), {"verdict": "pass"})
        store.transition_run(run_id, RunStatus.COMPLETED)
        run = store.get_run(run_id)

        assert run["status"] == RunStatus.COMPLETED.value
        assert run["failure_reason"] is None

    def test_failing_verdict_without_a_reason_still_names_the_node(self, tmp_path):
        _, store, run_id = _drive(tmp_path, _deciding_pipeline(), {"verdict": "fail"})
        store.transition_run(run_id, RunStatus.COMPLETED)

        assert store.get_run(run_id)["failure_reason"] == "decide: no reason reported"

    def test_a_node_error_after_a_failing_verdict_still_ends_failed(self, tmp_path):
        _, store, run_id = _drive(
            tmp_path, _deciding_pipeline(), {"verdict": "fail", "reason": "gate failed"}
        )
        store.transition_run(
            run_id,
            RunStatus.FAILED,
            failure_reason="report: boom",
            failure_kind=RunFailureKind.NODE_FAILURE,
        )
        run = store.get_run(run_id)

        assert run["status"] == RunStatus.FAILED.value
        assert run["failure_kind"] == RunFailureKind.NODE_FAILURE.value
        assert run["failure_reason"] == "report: boom"

    def test_a_pipeline_declaring_no_verdict_is_unaffected(self, tmp_path):
        nodes = _deciding_pipeline()
        del nodes["decide"]["delivery_verdict"]
        _, store, run_id = _drive(tmp_path, nodes, {"verdict": "fail", "reason": "ignored"})
        store.transition_run(run_id, RunStatus.COMPLETED)

        assert store.get_run(run_id)["status"] == RunStatus.COMPLETED.value

    def test_a_deciding_node_that_never_ran_delivers_as_before(self, tmp_path):
        path = h.write_pipeline(tmp_path, h.minimal_pipeline(_deciding_pipeline()))
        config = load_pipeline_config(path)

        # The deciding node is not among the completed nodes: it reported no verdict.
        assert _resolve_delivery_verdict_failure(config, {"build"}, lambda *_args: "fail") is None

    def test_a_rerun_that_now_passes_clears_the_recorded_failure(self, tmp_path):
        _, store, run_id = _drive(
            tmp_path, _deciding_pipeline(), {"verdict": "fail", "reason": "gate failed"}
        )
        store.record_run_verdict(run_id, None)
        store.transition_run(run_id, RunStatus.COMPLETED)
        run = store.get_run(run_id)

        assert run["status"] == RunStatus.COMPLETED.value
        assert run["failure_reason"] is None


class TestIncompleteStatus:
    def _running_run(self, tmp_path: Path) -> tuple[IdentityStore, str]:
        tmp_path.mkdir(parents=True, exist_ok=True)
        store = h.make_identity_store(tmp_path)
        branch = store.get_or_create_branch("p", "main")
        run = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        store.transition_run(run["id"], RunStatus.RUNNING)
        return store, run["id"]

    def test_incomplete_is_terminal_and_reachable_only_from_running(self, tmp_path):
        store = h.make_identity_store(tmp_path)
        branch = store.get_or_create_branch("p", "main")
        pending = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        with pytest.raises(InvalidStateTransition):
            store.transition_run(pending["id"], RunStatus.INCOMPLETE)

        _, run_id = self._running_run(tmp_path / "running")
        store.transition_run(pending["id"], RunStatus.RUNNING)
        store.transition_run(
            pending["id"], RunStatus.INCOMPLETE, failure_reason="decide: gate failed"
        )
        assert store.get_run(pending["id"])["status"] == "incomplete"
        for target in (RunStatus.RUNNING, RunStatus.COMPLETED, RunStatus.FAILED):
            with pytest.raises(InvalidStateTransition):
                store.transition_run(pending["id"], target)
        assert run_id

    def test_a_completed_run_carries_no_failure(self, tmp_path):
        store, run_id = self._running_run(tmp_path)
        with pytest.raises(ValueError):
            store.transition_run(run_id, RunStatus.COMPLETED, failure_reason="nope")


class TestRunsStatusMigration:
    def test_a_database_with_the_old_check_gains_incomplete_and_keeps_its_rows(self, tmp_path):
        db_path = tmp_path / "legacy.db"
        store = IdentityStore(db_path)
        branch = store.get_or_create_branch("p", "main")
        run = store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        store.transition_run(run["id"], RunStatus.RUNNING)
        store.create_node_run(run["id"], "a")

        # Rewind `runs` to the CHECK constraint that predates 'incomplete' (and 'waiting', which
        # followed it): a legacy list ends at 'cancelled', where the migration looks for it.
        with sqlite3.connect(db_path) as conn:
            sql = conn.execute("SELECT sql FROM sqlite_master WHERE name = 'runs'").fetchone()[0]
            legacy = sql.replace(", 'incomplete', 'waiting'", "")
            assert legacy != sql
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("ALTER TABLE runs RENAME TO runs_current")
            conn.execute(legacy)
            conn.execute("INSERT INTO runs SELECT * FROM runs_current")
            conn.execute("DROP TABLE runs_current")
            conn.commit()

        migrated = IdentityStore(db_path)
        assert migrated.get_run(run["id"])["status"] == "running"
        assert len(migrated.list_node_runs(run["id"])) == 1
        migrated.transition_run(run["id"], RunStatus.INCOMPLETE, failure_reason="decide: nope")
        assert migrated.get_run(run["id"])["status"] == "incomplete"
        with sqlite3.connect(db_path) as conn:
            assert (
                "incomplete"
                in conn.execute("SELECT sql FROM sqlite_master WHERE name = 'runs'").fetchone()[0]
            )
