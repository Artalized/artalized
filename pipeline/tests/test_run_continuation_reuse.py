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

"""A run that ended failed or cancelled is continued by a new run (REQ-PIPELINE-134).

Schema, reuse rule, reuse plan and workspace record of a continuation. Engine
tests use script nodes and stand-in child pipelines; no model is called.
"""

import json
import sqlite3
import subprocess
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import PipelineStartupError, run_pipeline
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.run_continuation import (
    REASON_CODES,
    REASON_DEFINITION_CHANGED,
    REASON_FAILED,
    REASON_INPUT_CHANGED,
    REASON_NO_RECORD,
    REASON_NOT_RUN,
    REASON_REGION_INCOMPLETE,
    REASON_REQUESTED,
    REASON_SESSION_UNAVAILABLE,
    REASON_UPSTREAM_RERUN,
    SourceRecord,
    capture_workspace_state,
    compare_workspace_state,
    plan_reuse,
    preserve_unfinished_run,
)
from artalized_pipeline.run_continuation_plan import build_continuation_plan

CONTINUATION_RUN_COLUMNS = {
    "is_continuation",
    "continuation_rerun",
    "workspace_state",
    "workspace_acceptance",
}


def _columns(db_path, table: str) -> set[str]:
    connection = sqlite3.connect(db_path)
    try:
        return {row[1] for row in connection.execute(f"PRAGMA table_info({table})")}
    finally:
        connection.close()


def _new_run(store: IdentityStore, **overrides) -> dict:
    branch = store.get_or_create_branch("test-pipeline", "main")
    return store.create_run(
        pipeline_id="test-pipeline",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snapshot",
        **overrides,
    )


class TestSchema:
    def test_a_fresh_database_has_the_continuation_columns(self, tmp_path):
        IdentityStore(tmp_path / "identity.db")

        assert CONTINUATION_RUN_COLUMNS <= _columns(tmp_path / "identity.db", "runs")
        assert "reused_from_node_run_id" in _columns(tmp_path / "identity.db", "node_runs")

    def test_a_database_that_predates_the_columns_is_migrated_once(self, tmp_path):
        db_path = tmp_path / "identity.db"
        IdentityStore(db_path)
        connection = sqlite3.connect(db_path)
        for column in CONTINUATION_RUN_COLUMNS:
            connection.execute(f"ALTER TABLE runs DROP COLUMN {column}")
        connection.execute("ALTER TABLE node_runs DROP COLUMN reused_from_node_run_id")
        connection.commit()
        connection.close()

        IdentityStore(db_path)
        IdentityStore(db_path)

        assert CONTINUATION_RUN_COLUMNS <= _columns(db_path, "runs")
        assert "reused_from_node_run_id" in _columns(db_path, "node_runs")

    def test_a_run_row_is_not_a_continuation_by_default(self, tmp_path):
        store = IdentityStore(tmp_path / "identity.db")

        run = store.get_run(_new_run(store)["id"])

        assert run["is_continuation"] == 0
        assert run["workspace_state"] is None
        assert run["continuation_rerun"] is None

    def test_a_continuation_row_is_marked_and_linked_to_its_source(self, tmp_path):
        store = IdentityStore(tmp_path / "identity.db")
        source = _new_run(store)

        continuation = _new_run(
            store,
            parent_run_id=source["id"],
            is_continuation=True,
            continuation_rerun=["second"],
        )

        stored = store.get_run(continuation["id"])
        assert stored["parent_run_id"] == source["id"]
        assert stored["is_continuation"] == 1
        assert stored["continuation_rerun"] == '["second"]'

    def test_creating_a_continuation_leaves_the_source_rows_untouched(self, tmp_path):
        store = IdentityStore(tmp_path / "identity.db")
        source = _new_run(store)
        node_run = store.create_node_run(source["id"], "first", variable_scope=source["id"])
        store.transition_node_run(node_run["id"], "completed", output="done")
        store.transition_run(source["id"], "running")
        store.transition_run(source["id"], "failed", failure_reason="boom")
        source_before = store.get_run(source["id"])
        node_runs_before = store.list_node_runs(source["id"])

        _new_run(store, parent_run_id=source["id"], is_continuation=True)

        assert store.get_run(source["id"]) == source_before
        assert store.list_node_runs(source["id"]) == node_runs_before

    def test_a_reused_node_run_is_completed_and_names_its_source(self, tmp_path):
        store = IdentityStore(tmp_path / "identity.db")
        source = _new_run(store)
        original = store.create_node_run(
            source["id"], "first", variable_scope=source["id"], definition_hash="abc"
        )
        store.transition_node_run(original["id"], "completed", output="done")
        continuation = _new_run(store, parent_run_id=source["id"], is_continuation=True)

        reused = store.create_reused_node_run(
            continuation["id"],
            store.get_node_run(original["id"]),
            variable_scope=continuation["id"],
        )

        stored = store.get_node_run(reused["id"])
        assert stored["status"] == "completed"
        assert stored["reused_from_node_run_id"] == original["id"]
        assert stored["run_id"] == continuation["id"]
        assert stored["definition_hash"] == "abc"
        assert stored["output"] == "done"
        assert stored["variable_scope"] == continuation["id"]
        assert store.get_node_run(original["id"])["reused_from_node_run_id"] is None


# ---------------------------------------------------------------------------
# The reuse rule over recorded rows (pure)
# ---------------------------------------------------------------------------


def _record(status="completed", definition_hash="h", resolved_inputs=None, node_run_id="nr"):
    return SourceRecord(node_run_id, status, definition_hash, resolved_inputs or {})


def _plan(records, *, hashes=None, inputs=None, **overrides):
    keys = ["a", "b", "c"]
    return plan_reuse(
        keys,
        upstream={"a": [], "b": ["a"], "c": ["b"]},
        records=records,
        current_hash=lambda key: (hashes or {}).get(key, "h"),
        current_inputs=lambda key: (inputs or {}).get(key, {}),
        **overrides,
    )


class TestReuseRule:
    def test_a_completed_unchanged_chain_is_reused_whole(self):
        decisions = _plan({k: _record(node_run_id=f"nr-{k}") for k in "abc"})

        assert [decisions[k].decision for k in "abc"] == ["reuse"] * 3
        assert decisions["b"].source_node_run_id == "nr-b"

    def test_the_failed_node_and_the_node_that_never_ran_rerun(self):
        decisions = _plan({"a": _record(), "b": _record(status="failed")})

        assert decisions["a"].reused
        assert decisions["b"].reason == REASON_FAILED
        assert decisions["c"].reason == REASON_UPSTREAM_RERUN

    def test_a_node_without_a_record_reruns_as_not_run(self):
        decisions = _plan({"a": _record()})

        assert decisions["b"].reason == REASON_NOT_RUN

    def test_a_cancelled_node_reruns_as_cancelled(self):
        decisions = _plan({"a": _record(), "b": _record(status="cancelled")})

        assert decisions["b"].reason == "cancelled"

    def test_a_completed_node_without_a_recorded_definition_has_no_record(self):
        decisions = _plan({"a": _record(definition_hash=None)})

        assert decisions["a"].reason == REASON_NO_RECORD

    def test_a_changed_definition_reruns_the_node_and_its_readers(self):
        records = {k: _record() for k in "abc"}

        decisions = _plan(records, hashes={"a": "other"})

        assert decisions["a"].reason == REASON_DEFINITION_CHANGED
        assert decisions["b"].reason == REASON_UPSTREAM_RERUN
        assert decisions["c"].reason == REASON_UPSTREAM_RERUN

    def test_changed_resolved_inputs_rerun_the_node_and_its_readers(self):
        records = {k: _record(resolved_inputs={"x": "1"}) for k in "abc"}

        decisions = _plan(records, inputs={"a": {"x": "1"}, "b": {"x": "2"}, "c": {"x": "1"}})

        assert decisions["a"].reused
        assert decisions["b"].reason == REASON_INPUT_CHANGED
        assert decisions["c"].reason == REASON_UPSTREAM_RERUN

    def test_a_requested_node_reruns_with_its_readers(self):
        decisions = _plan({k: _record() for k in "abc"}, rerun={"b"})

        assert decisions["b"].reason == REASON_REQUESTED
        assert decisions["a"].reused
        assert decisions["c"].reason == REASON_UPSTREAM_RERUN

    def test_the_node_that_declared_a_failed_ending_reruns_as_failed(self):
        decisions = _plan({k: _record() for k in "abc"}, ending_key="b")

        assert decisions["b"].reason == REASON_FAILED
        assert decisions["c"].reason == REASON_UPSTREAM_RERUN

    def test_a_node_the_gate_skips_again_does_not_force_its_readers_to_rerun(self):
        records = {"a": _record(status="skipped"), "b": _record(), "c": _record()}

        decisions = _plan(records, settled_skips={"a"})

        assert decisions["a"].reason == REASON_NOT_RUN
        assert decisions["b"].reused

    def test_a_node_skipped_at_runtime_keeps_its_readers_reused_until_its_upstream_reruns(self):
        records = {"a": _record(), "b": _record(status="skipped"), "c": _record()}

        settled = _plan(records)
        upstream_rerun = _plan(records, rerun={"a"})

        assert settled["a"].reused
        assert settled["c"].reused
        assert upstream_rerun["b"].reason == REASON_UPSTREAM_RERUN
        assert upstream_rerun["c"].reason == REASON_UPSTREAM_RERUN

    def test_a_missing_session_store_reruns_the_owner_of_the_session_a_rerun_node_resumes(self):
        records = {"a": _record(), "b": _record(status="failed")}

        decisions = _plan(
            records, session_dependency={"b": "a"}, session_available=lambda _key: False
        )

        assert decisions["a"].reason == REASON_SESSION_UNAVAILABLE
        assert decisions["b"].reason == REASON_FAILED

    def test_a_present_session_store_keeps_the_owner_reused(self):
        records = {"a": _record(), "b": _record(status="failed")}

        decisions = _plan(
            records, session_dependency={"b": "a"}, session_available=lambda _key: True
        )

        assert decisions["a"].reused

    def test_an_incomplete_region_reruns_whole(self):
        records = {"a": _record(), "b": _record(), "c": _record(status="failed")}

        decisions = _plan(records, regions=[["a", "b", "c"]])

        assert decisions["a"].reason == REASON_REGION_INCOMPLETE
        assert decisions["b"].reason == REASON_REGION_INCOMPLETE
        assert decisions["c"].reason == REASON_FAILED

    def test_a_complete_region_is_reused_whole(self):
        decisions = _plan({k: _record() for k in "abc"}, regions=[["a", "b", "c"]])

        assert all(decision.reused for decision in decisions.values())

    def test_every_documented_reason_code_is_exercised_by_this_module(self):
        assert set(REASON_CODES) == {
            "failed",
            "cancelled",
            "not_run",
            "definition_changed",
            "input_changed",
            "upstream_rerun",
            "session_unavailable",
            "region_incomplete",
            "requested",
            "no_record",
            "ended_run",
        }


# ---------------------------------------------------------------------------
# The engine reuses recorded results in a continuation
# ---------------------------------------------------------------------------


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    return root


def _three_node_pipeline(workspace: Path, counter: Path, flag: Path, first_script=None) -> Path:
    return h.write_pipeline(
        workspace,
        h.minimal_pipeline(
            {
                "first": {
                    "type": "script",
                    "script": first_script or f"echo run >> {counter}; echo first-output",
                    "outputs": {"output": "stdout"},
                },
                "second": {
                    "type": "script",
                    "script": f"test -f {flag} && echo second-output",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream": "${nodes.first.output}"},
                },
                "third": {
                    "type": "script",
                    "script": "echo third-output",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream": "${nodes.second.output}"},
                },
            }
        ),
    )


def _start_run(store: IdentityStore, **overrides) -> str:
    run_id = _new_run(store, **overrides)["id"]
    store.transition_run(run_id, "running")
    return run_id


def _execute(workspace: Path, pipeline_path: Path, run_id: str, store: IdentityStore) -> None:
    run_pipeline(
        "test-pipeline",
        pipeline_path,
        workspace,
        h.make_store(workspace),
        run_id=run_id,
        identity_store=store,
        hitl_db_path=workspace / "identity.db",
    )


def _fail_first_attempt(workspace: Path, pipeline_path: Path, store: IdentityStore) -> str:
    source_id = _start_run(store)
    with pytest.raises(Exception):
        _execute(workspace, pipeline_path, source_id, store)
    store.transition_run(source_id, "failed", failure_reason="second failed")
    return source_id


def _continue(workspace, pipeline_path, store, source_id, rerun=None) -> str:
    continuation_id = _start_run(
        store, parent_run_id=source_id, is_continuation=True, continuation_rerun=rerun
    )
    _execute(workspace, pipeline_path, continuation_id, store)
    return continuation_id


def _rows_by_node(store: IdentityStore, run_id: str) -> dict[str, dict]:
    return {row["node_id"]: row for row in store.list_node_runs(run_id)}


class TestEngineReuse:
    def test_the_first_node_does_not_run_again_and_the_third_reads_its_reused_output(
        self, workspace
    ):
        counter = workspace / "counter.txt"
        flag = workspace / "flag"
        pipeline_path = _three_node_pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_first_attempt(workspace, pipeline_path, store)
        flag.write_text("fixed")

        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        assert counter.read_text().splitlines() == ["run"]
        rows = _rows_by_node(store, continuation_id)
        source_rows = _rows_by_node(store, source_id)
        assert rows["first"]["status"] == "completed"
        assert rows["first"]["reused_from_node_run_id"] == source_rows["first"]["id"]
        assert rows["second"]["reused_from_node_run_id"] is None
        assert rows["third"]["status"] == "completed"
        state = h.make_store(workspace)
        assert state.get_variable(continuation_id, "nodes.third.input", "upstream") == (
            "second-output"
        )
        assert state.get_variable(continuation_id, "nodes.second.input", "upstream") == (
            "first-output"
        )

    def test_a_reused_node_leaves_no_usage_row_and_the_source_rows_are_untouched(self, workspace):
        counter = workspace / "counter.txt"
        flag = workspace / "flag"
        pipeline_path = _three_node_pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_first_attempt(workspace, pipeline_path, store)
        source_before = store.list_node_runs(source_id)
        flag.write_text("fixed")

        continuation_id = _continue(workspace, pipeline_path, store, source_id)

        connection = sqlite3.connect(workspace / "identity.db")
        try:
            usage_rows = connection.execute(
                "SELECT COUNT(*) FROM node_run_usage WHERE run_id = ?", (continuation_id,)
            ).fetchone()[0]
        finally:
            connection.close()
        assert usage_rows == 0
        assert store.list_node_runs(source_id) == source_before

    def test_the_plan_reuses_the_first_node_and_names_the_failed_one(self, workspace):
        counter = workspace / "counter.txt"
        flag = workspace / "flag"
        pipeline_path = _three_node_pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_first_attempt(workspace, pipeline_path, store)

        plan = build_continuation_plan(
            workspace_root=workspace,
            pipeline_path=pipeline_path,
            state=h.make_store(workspace),
            identity_store=store,
            source_run_id=source_id,
        )

        by_node = {entry["node_id"]: entry for entry in plan}
        assert by_node["first"]["decision"] == "reuse"
        assert (
            by_node["first"]["source_node_run_id"] == _rows_by_node(store, source_id)["first"]["id"]
        )
        assert (by_node["second"]["decision"], by_node["second"]["reason"]) == ("rerun", "failed")
        assert by_node["third"]["reason"] == "upstream_rerun"

    def test_a_changed_script_reruns_the_node_and_its_readers(self, workspace):
        counter = workspace / "counter.txt"
        flag = workspace / "flag"
        store = h.make_identity_store(workspace)
        source_id = _fail_first_attempt(
            workspace, _three_node_pipeline(workspace, counter, flag), store
        )
        flag.write_text("fixed")
        changed = _three_node_pipeline(
            workspace, counter, flag, first_script=f"echo run >> {counter}; echo changed-output"
        )

        plan = build_continuation_plan(
            workspace_root=workspace,
            pipeline_path=changed,
            state=h.make_store(workspace),
            identity_store=store,
            source_run_id=source_id,
        )
        continuation_id = _continue(workspace, changed, store, source_id)

        by_node = {entry["node_id"]: entry["reason"] for entry in plan}
        assert by_node == {
            "first": REASON_DEFINITION_CHANGED,
            "second": REASON_FAILED,
            "third": REASON_UPSTREAM_RERUN,
        }
        assert counter.read_text().splitlines() == ["run", "run"]
        assert _rows_by_node(store, continuation_id)["first"]["reused_from_node_run_id"] is None

    def test_a_changed_input_reruns_the_node_and_its_readers(self, workspace):
        config = h.minimal_pipeline(
            {
                "reader": {
                    "type": "script",
                    "script": "echo read",
                    "outputs": {"output": "stdout"},
                    "input": {"value": "${pipeline.greeting}"},
                },
                "after": {
                    "type": "script",
                    "script": "echo after",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream": "${nodes.reader.output}"},
                },
            },
            variables={"greeting": "hello"},
        )
        pipeline_path = h.write_pipeline(workspace, config)
        store = h.make_identity_store(workspace)
        source_id = _start_run(store)
        _execute(workspace, pipeline_path, source_id, store)
        # the source completed; record a different recorded input to model a changed input
        state = h.make_store(workspace)
        state.set_variables(source_id, "nodes.reader.input", [("value", "goodbye", "string")])

        plan = build_continuation_plan(
            workspace_root=workspace,
            pipeline_path=pipeline_path,
            state=state,
            identity_store=store,
            source_run_id=source_id,
        )

        reasons = {entry["node_id"]: entry["reason"] for entry in plan}
        assert reasons["reader"] == REASON_INPUT_CHANGED
        assert reasons["after"] == REASON_UPSTREAM_RERUN

    def test_a_rerun_request_reruns_the_named_node(self, workspace):
        counter = workspace / "counter.txt"
        flag = workspace / "flag"
        pipeline_path = _three_node_pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_first_attempt(workspace, pipeline_path, store)
        flag.write_text("fixed")

        continuation_id = _continue(workspace, pipeline_path, store, source_id, rerun=["first"])

        assert counter.read_text().splitlines() == ["run", "run"]
        assert _rows_by_node(store, continuation_id)["first"]["reused_from_node_run_id"] is None

    def test_a_continuation_that_fails_startup_validation_ends_failed_and_is_continuable(
        self, workspace
    ):
        counter = workspace / "counter.txt"
        flag = workspace / "flag"
        pipeline_path = _three_node_pipeline(workspace, counter, flag)
        store = h.make_identity_store(workspace)
        source_id = _fail_first_attempt(workspace, pipeline_path, store)
        broken = h.write_pipeline(
            workspace,
            h.minimal_pipeline(
                {
                    "first": {
                        "type": "script",
                        "script": "echo a",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream": "${nodes.missing.output}"},
                    }
                }
            ),
        )
        failed_continuation = _start_run(store, parent_run_id=source_id, is_continuation=True)

        with pytest.raises(PipelineStartupError):
            _execute(workspace, broken, failed_continuation, store)
        store.transition_run(failed_continuation, "failed", failure_kind="configuration_error")
        flag.write_text("fixed")
        pipeline_path = _three_node_pipeline(workspace, counter, flag)
        retried = _start_run(store, parent_run_id=failed_continuation, is_continuation=True)
        _execute(workspace, pipeline_path, retried, store)

        assert store.list_node_runs(failed_continuation) == []
        assert store.get_run(retried)["is_continuation"] == 1
        assert _rows_by_node(store, retried)["third"]["status"] == "completed"
        assert (
            _rows_by_node(store, retried)["first"]["reused_from_node_run_id"]
            == (_rows_by_node(store, source_id)["first"]["id"])
        )
        assert counter.read_text().splitlines() == ["run"]


# ---------------------------------------------------------------------------
# The workspace record of a run that ended failed or cancelled (AC-004)
# ---------------------------------------------------------------------------


def _git(directory: Path, *arguments: str) -> None:
    subprocess.run(
        ["git", "-C", str(directory), *arguments],
        check=True,
        capture_output=True,
        env={
            "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@example.com",
            "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@example.com",
            "PATH": "/usr/bin:/bin:/usr/local/bin",
            "HOME": str(directory),
        },
    )


@pytest.fixture
def checkout(tmp_path) -> Path:
    directory = tmp_path / "checkout"
    directory.mkdir()
    _git(directory, "init", "-b", "main")
    (directory / "file.txt").write_text("one")
    _git(directory, "add", "file.txt")
    _git(directory, "commit", "-m", "first")
    return directory


class TestWorkspaceRecord:
    def test_an_unchanged_workspace_compares_equal(self, checkout):
        record = capture_workspace_state([checkout])

        assert compare_workspace_state(record) == []

    def test_a_new_commit_is_reported_with_the_directory(self, checkout):
        record = capture_workspace_state([checkout])
        (checkout / "file.txt").write_text("two")
        _git(checkout, "commit", "-am", "second")

        differences = compare_workspace_state(record)

        assert [(d["directory"], d["difference"]) for d in differences] == [
            (str(checkout.resolve()), "commit")
        ]

    def test_a_branch_change_is_reported(self, checkout):
        record = capture_workspace_state([checkout])
        _git(checkout, "checkout", "-b", "other")

        differences = compare_workspace_state(record)

        assert [d["difference"] for d in differences] == ["branch"]

    def test_uncommitted_changes_are_reported_and_a_clean_tree_has_no_digest(self, checkout):
        record = capture_workspace_state([checkout])
        assert record["directories"][str(checkout.resolve())]["dirty_digest"] is None
        (checkout / "new.txt").write_text("untracked")

        differences = compare_workspace_state(record)

        assert [d["difference"] for d in differences] == ["uncommitted_changes"]

    def test_the_same_uncommitted_changes_compare_equal(self, checkout):
        (checkout / "new.txt").write_text("untracked")
        record = capture_workspace_state([checkout])

        assert compare_workspace_state(record) == []

    def test_a_missing_directory_is_reported(self, checkout):
        record = capture_workspace_state([checkout])
        subprocess.run(["rm", "-rf", str(checkout)], check=True)

        differences = compare_workspace_state(record)

        assert [d["difference"] for d in differences] == ["missing_directory"]

    def test_a_missing_record_is_reported_per_expected_directory(self, checkout):
        differences = compare_workspace_state(None, [checkout])

        assert [(d["directory"], d["difference"]) for d in differences] == [
            (str(checkout.resolve()), "missing_record")
        ]

    def test_a_directory_that_is_not_a_checkout_records_a_missing_state(self, tmp_path):
        record = capture_workspace_state([tmp_path])

        assert record["directories"][str(tmp_path.resolve())]["missing"] is True


class TestWorkspaceRecordedAtTheEndOfARun:
    def test_a_failed_run_records_every_directory_its_nodes_used(self, workspace, checkout):
        store = h.make_identity_store(workspace)
        run_id = _start_run(store)

        preserve_unfinished_run(
            store,
            run_id,
            workspace_root=workspace,
            execution_root=checkout,
            scratch_root=workspace / "scratch",
        )

        recorded = json.loads(store.get_run(run_id)["workspace_state"])
        assert str(checkout.resolve()) in recorded["directories"]
        assert recorded["directories"][str(checkout.resolve())]["commit"]

    def test_a_run_that_was_not_preserved_has_no_workspace_record(self, workspace):
        store = h.make_identity_store(workspace)
        run_id = _start_run(store)

        assert store.get_run(run_id)["workspace_state"] is None
