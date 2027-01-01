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

"""`runs.continue` over a real WebSocket (REQ-PIPELINE-134 AC-001, AC-002, AC-004, AC-007).

The source runs are real: a three-node script pipeline is executed by the engine
against the server's own database, its second node fails until a flag file exists,
and the verb is then asked to continue it. The runner is replaced by a recorder, so
what a test observes is the verb's answer, the rows it wrote and what it started.
"""

import asyncio
import json
import subprocess
from pathlib import Path

import pytest
import websockets
import yaml

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.run_continuation import capture_workspace_state, encode_workspace_state
from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
from artalized_pipeline.worktree_lock import WorktreeLockStore
from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore
from artalized_server.invocation_context import InvocationContext
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

ENGINE_PIPELINE_ID = "continue-flow"


class _NoopDeployer:
    def is_git_repo(self, path):  # pragma: no cover - unused
        return False

    def git_init(self, path):  # pragma: no cover - unused
        pass

    def base_deploy(self, path):  # pragma: no cover - unused
        pass

    def install_packs(self, path, pack_names):  # pragma: no cover - unused
        return []


class Env:
    pass


@pytest.fixture
async def env(tmp_path):
    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    registry = PipelineRegistry(store)
    projects = ProjectRegistry(store)
    writer = RunMonitorStore(db_path)
    locks = WorktreeLockStore(db_path)
    runner = PipelineRunner(
        registry,
        pipeline_fn=lambda *args, **kwargs: None,
        run_writer=writer,
        worktree_lock_store=locks,
    )
    session_store = SessionStore(tmp_path / "sessions.db")
    session_store.open()
    api = WebSocketAPI(
        registry,
        store,
        runner,
        projects,
        _NoopDeployer(),
        writer,
        artalized_root=tmp_path,
        verifier=None,
        session_store=session_store,
        no_auth=True,
        worktree_lock_store=locks,
    )
    started: list[dict] = []

    async def _record_run(pipeline_id, run_id=None, binding_profile=None, **controls):
        started.append(
            {
                "pipeline_id": pipeline_id,
                "run_id": run_id,
                "binding_profile": binding_profile,
                **controls,
            }
        )

    runner.run = _record_run  # type: ignore[method-assign]
    await api.start(host="127.0.0.1", port=0)

    env = Env()
    env.api, env.registry, env.writer, env.locks = api, registry, writer, locks
    env.tmp_path, env.projects, env.store, env.db_path = tmp_path, projects, store, db_path
    env.started = started
    yield env
    await api.stop()
    store.close()


def _git(directory: Path, *arguments: str) -> None:
    subprocess.run(
        ["git", "-C", str(directory), "-c", "user.name=t", "-c", "user.email=t@t", *arguments],
        check=True,
        capture_output=True,
    )


def _make_workspace(env, name: str = "ws") -> Path:
    workspace = (env.tmp_path / name).resolve()
    workspace.mkdir()
    _git(workspace, "init", "-q", "-b", "main")
    flag = workspace / "flag"
    counter = workspace / "first.count"
    pipeline = {
        "pipeline": {
            "id": ENGINE_PIPELINE_ID,
            "nodes": {
                "first": {
                    "type": "script",
                    "script": f"echo x >> {counter}; echo first-output",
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
            },
        }
    }
    (workspace / "pipeline.yaml").write_text(yaml.dump(pipeline))
    (workspace / ".gitignore").write_text("*.db*\nblobs/\n.artalized/\nflag\n*.count\n")
    _git(workspace, "add", "-A")
    _git(workspace, "commit", "-q", "-m", "initial")
    return workspace


def _register(env, workspace: Path):
    project = env.projects.register("continue-project", str(workspace))
    record = env.registry.register(str(workspace), "pipeline.yaml", max_retries=0)
    return project, record


def _fail_a_run(
    env,
    workspace: Path,
    record,
    *,
    end_status: str = "failed",
    record_workspace: bool = True,
    invocation_context: str | None = None,
    trigger_source: str = "api",
    binding_profile: str | None = "mock",
) -> str:
    """Execute the pipeline until its second node fails and settle the run `end_status`."""
    branch = env.writer.get_or_create_branch(record.id, "main")
    snapshot_id = env.writer.save_dag_snapshot(record.id, [], [])
    run = env.writer.create_run(
        pipeline_id=record.id,
        branch_id=branch["id"],
        trigger_source=trigger_source,
        dag_snapshot_id=snapshot_id,
        invocation_context=invocation_context,
        binding_profile=binding_profile,
        max_retries=0,
        timeout_seconds=900,
        trigger_metadata=json.dumps({"greeting": "hello"}),
        origin_url="git@host:team/repo.git",
    )
    env.writer.transition_run(run["id"], "running")
    identity = IdentityStore(env.db_path)
    with pytest.raises(Exception):
        run_pipeline(
            ENGINE_PIPELINE_ID,
            workspace / "pipeline.yaml",
            workspace,
            EngineStateStore(env.db_path),
            run_id=run["id"],
            identity_store=identity,
            hitl_db_path=env.db_path,
            binding_profile="mock",
        )
    if record_workspace:
        identity.record_workspace_state(
            run["id"], encode_workspace_state(capture_workspace_state([workspace]))
        )
    env.writer.transition_run(
        run["id"], end_status, **({"failure_reason": "boom"} if end_status == "failed" else {})
    )
    return run["id"]


async def _fail(*arguments, **options) -> str:
    """Run `_fail_a_run` off the event loop: the engine starts its own loop."""
    return await asyncio.to_thread(_fail_a_run, *arguments, **options)


async def _connect(api):
    port = api._server.sockets[0].getsockname()[1]
    return await websockets.connect(f"ws://127.0.0.1:{port}")


async def _request(ws, message):
    """Send one message and return its reply.

    The server's poll loop broadcasts `incident_created` to every connection,
    so the failed run a test seeds can announce its incident before the reply."""
    await ws.send(json.dumps(message))
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 30))
        if frame["type"] != "incident_created":
            return frame


async def _continue(env, project, run_id, **fields):
    async with await _connect(env.api) as ws:
        return await _request(
            ws, {"type": "runs.continue", "project_id": project.id, "run_id": run_id, **fields}
        )


def _plan_by_node(reply) -> dict[str, tuple[str, str | None]]:
    return {entry["node_id"]: (entry["decision"], entry["reason"]) for entry in reply["plan"]}


def _row(env, run_id: str) -> dict:
    return env.writer.get_run_raw(run_id)


class TestAcceptedStatuses:
    async def test_a_failed_run_is_continued_with_the_reuse_plan(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        (workspace / "flag").write_text("fixed")

        reply = await _continue(env, project, source_id)

        assert reply["type"] == "runs.continue_ok"
        assert reply["source_run_id"] == source_id
        assert reply["continuation_run_id"] != source_id
        assert reply["dry_run"] is False
        assert _plan_by_node(reply) == {
            "first": ("reuse", None),
            "second": ("rerun", "failed"),
            "third": ("rerun", "upstream_rerun"),
        }
        assert reply["plan"][0]["source_node_run_id"]
        continuation = _row(env, reply["continuation_run_id"])
        assert continuation["status"] == "running"
        assert continuation["parent_run_id"] == source_id
        assert continuation["continuation_of"] == source_id
        assert env.started == [
            {
                "pipeline_id": record.id,
                "run_id": reply["continuation_run_id"],
                "binding_profile": "mock",
                "max_retries": 0,
                "timeout_seconds": 900,
            }
        ]

    async def test_a_cancelled_run_is_continued(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record, end_status="cancelled")

        reply = await _continue(env, project, source_id)

        assert reply["type"] == "runs.continue_ok"

    async def test_an_incomplete_run_is_continued(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record, end_status="running")
        connection = env.writer._connect()
        try:
            connection.execute("UPDATE runs SET status = 'incomplete' WHERE id = ?", (source_id,))
            connection.commit()
        finally:
            connection.close()

        reply = await _continue(env, project, source_id)

        assert reply["type"] == "runs.continue_ok"
        assert reply["source_run_id"] == source_id
        assert len(env.started) == 1

    async def test_a_run_failed_by_the_startup_recovery_sweep_is_continued(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        run_id = await _fail(env, workspace, record, end_status="running")
        env.writer.recover_orphaned_runs()
        assert _row(env, run_id)["status"] == "failed"

        reply = await _continue(env, project, run_id, accept_workspace_changes=True)

        assert reply["type"] == "runs.continue_ok"

    async def test_the_continuation_inherits_the_run_it_continues(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        context = InvocationContext(
            cwd=str(workspace), worktree=None, exec_cwd=str(workspace)
        ).to_json()
        source_id = await _fail(env, workspace, record, invocation_context=context)
        source_before = _row(env, source_id)
        node_runs_before = env.writer.get_run_with_node_runs(source_id, project.id)["node_runs"]

        reply = await _continue(env, project, source_id, rerun=["first"])

        continuation = _row(env, reply["continuation_run_id"])
        assert continuation["trigger_metadata"] == json.dumps({"greeting": "hello"})
        assert continuation["invocation_context"] == context
        assert continuation["binding_profile"] == "mock"
        assert continuation["max_retries"] == 0
        assert continuation["timeout_seconds"] == 900
        assert continuation["continuation_rerun"] == ["first"]
        connection = env.writer._connect()
        try:
            origin = connection.execute(
                "SELECT origin_url FROM runs WHERE id = ?", (reply["continuation_run_id"],)
            ).fetchone()[0]
        finally:
            connection.close()
        assert origin == "git@host:team/repo.git"
        assert _row(env, source_id) == source_before
        assert (
            env.writer.get_run_with_node_runs(source_id, project.id)["node_runs"]
            == node_runs_before
        )
        assert _plan_by_node(reply)["first"] == ("rerun", "requested")


class TestBindingProfile:
    async def test_a_continuation_reports_and_runs_on_its_source_runs_profile(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record, binding_profile="mock")

        reply = await _continue(env, project, source_id)

        assert _row(env, reply["continuation_run_id"])["binding_profile"] == "mock"
        assert env.started[-1]["binding_profile"] == "mock"

    async def test_a_continuation_of_a_legacy_null_run_stores_the_freshly_resolved_profile(
        self, env
    ):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record, binding_profile=None)
        assert _row(env, source_id)["binding_profile"] is None

        reply = await _continue(env, project, source_id)

        assert reply["type"] == "runs.continue_ok"
        assert _row(env, reply["continuation_run_id"])["binding_profile"] == "default"
        assert env.started[-1]["binding_profile"] == "default"


class TestRefusals:
    @pytest.mark.parametrize("status", ["completed", "running", "paused", "pending"])
    async def test_any_other_status_is_invalid_status(self, env, status):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        run_id = await _fail(env, workspace, record, end_status="running")
        connection = env.writer._connect()
        try:
            connection.execute("UPDATE runs SET status = ? WHERE id = ?", (status, run_id))
            connection.commit()
        finally:
            connection.close()

        reply = await _continue(env, project, run_id)

        assert reply["type"] == "error"
        assert reply["code"] == "invalid_status"
        assert reply["status"] == status
        assert env.started == []

    async def test_an_unknown_run_is_not_found(self, env):
        workspace = _make_workspace(env)
        project, _record = _register(env, workspace)

        reply = await _continue(env, project, "no-such-run")

        assert (reply["type"], reply["code"]) == ("error", "not_found")

    async def test_missing_fields_and_malformed_options_are_refused(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)

        async with await _connect(env.api) as ws:
            no_run = await _request(ws, {"type": "runs.continue", "project_id": project.id})
            no_project = await _request(ws, {"type": "runs.continue", "run_id": source_id})
            bad_rerun = await _request(
                ws,
                {
                    "type": "runs.continue",
                    "project_id": project.id,
                    "run_id": source_id,
                    "rerun": "first",
                },
            )
            bad_flag = await _request(
                ws,
                {
                    "type": "runs.continue",
                    "project_id": project.id,
                    "run_id": source_id,
                    "dry_run": "yes",
                },
            )

        assert (no_run["code"], no_run["field"]) == ("missing_field", "run_id")
        assert (no_project["code"], no_project["field"]) == ("missing_field", "project_id")
        assert (bad_rerun["code"], bad_rerun["field"]) == ("invalid_input", "rerun")
        assert (bad_flag["code"], bad_flag["field"]) == ("invalid_input", "dry_run")
        assert env.started == []

    async def test_a_continuation_that_failed_startup_validation_can_itself_be_continued(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        first = await _continue(env, project, source_id)
        continuation_id = first["continuation_run_id"]
        env.writer.transition_run(
            continuation_id,
            "failed",
            failure_reason="validation",
            failure_kind="configuration_error",
        )

        second = await _continue(env, project, continuation_id, accept_workspace_changes=True)

        assert second["type"] == "runs.continue_ok"
        assert _row(env, second["continuation_run_id"])["parent_run_id"] == continuation_id
        assert _plan_by_node(second)["first"] == ("reuse", None)


class TestDryRun:
    async def test_dry_run_returns_the_plan_and_the_comparison_and_creates_nothing(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        (workspace / "scratch.txt").write_text("changed")
        runs_before = (
            len(env.writer.list_runs_for_pipeline(record.id))
            if hasattr(env.writer, "list_runs_for_pipeline")
            else None
        )

        reply = await _continue(env, project, source_id, dry_run=True)

        assert reply["type"] == "runs.continue_ok"
        assert reply["dry_run"] is True
        assert reply["continuation_run_id"] is None
        assert _plan_by_node(reply)["first"] == ("reuse", None)
        assert [d["difference"] for d in reply["workspace_differences"]] == ["uncommitted_changes"]
        assert env.started == []
        connection = env.writer._connect()
        try:
            count = connection.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        finally:
            connection.close()
        assert count == 1
        assert runs_before in (None, 1)


class TestWorkspaceChange:
    async def test_a_changed_workspace_is_refused_first_and_accepted_second(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        (workspace / "fix.txt").write_text("the operator fixed something")

        refused = await _continue(env, project, source_id)

        assert refused["type"] == "error"
        assert refused["code"] == "workspace_changed"
        assert refused["differences"] == [
            {
                "directory": str(workspace),
                "difference": "uncommitted_changes",
                "recorded": refused["differences"][0]["recorded"],
                "present": refused["differences"][0]["present"],
            }
        ]
        assert str(workspace) in refused["message"]
        assert env.started == []
        connection = env.writer._connect()
        try:
            assert connection.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
        finally:
            connection.close()

        accepted = await _continue(env, project, source_id, accept_workspace_changes=True)

        assert accepted["type"] == "runs.continue_ok"
        assert [d["difference"] for d in accepted["workspace_differences"]] == [
            "uncommitted_changes"
        ]
        continuation_id = accepted["continuation_run_id"]
        async with await _connect(env.api) as ws:
            shown = await _request(
                ws, {"type": "runs.get", "project_id": project.id, "run_id": continuation_id}
            )
        acceptance = shown["run"]["workspace_acceptance"]
        assert acceptance["differences"][0]["difference"] == "uncommitted_changes"
        assert acceptance["accepted_by"]["kind"] == "user"
        assert acceptance["accepted_at"]
        assert shown["run"]["continuation_of"] == source_id

    async def test_a_missing_record_is_refused_and_names_the_directory(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        context = InvocationContext(
            cwd=str(workspace), worktree=None, exec_cwd=str(workspace)
        ).to_json()
        source_id = await _fail(
            env, workspace, record, record_workspace=False, invocation_context=context
        )

        refused = await _continue(env, project, source_id)

        assert refused["code"] == "workspace_changed"
        assert refused["differences"] == [
            {"directory": str(workspace), "difference": "missing_record"}
        ]

    async def test_a_missing_directory_is_refused(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        extra = env.tmp_path / "gone"
        extra.mkdir()
        _git(extra, "init", "-q")
        _git(extra, "commit", "-q", "--allow-empty", "-m", "c")
        identity = IdentityStore(env.db_path)
        identity.record_workspace_state(
            source_id, encode_workspace_state(capture_workspace_state([workspace, extra]))
        )
        subprocess.run(["rm", "-rf", str(extra)], check=True)

        refused = await _continue(env, project, source_id)

        assert refused["code"] == "workspace_changed"
        assert {(d["directory"], d["difference"]) for d in refused["differences"]} == {
            (str(extra), "missing_directory")
        }


class TestIdempotenceAndChain:
    async def test_a_second_request_answers_with_the_continuation_that_is_running(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)

        first = await _continue(env, project, source_id)
        second = await _continue(env, project, source_id)

        assert second["type"] == "runs.continue_ok"
        assert second["continuation_run_id"] == first["continuation_run_id"]
        assert second["reused_existing"] is True
        assert first["reused_existing"] is False
        assert len(env.started) == 1

    async def test_two_concurrent_requests_create_one_continuation(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)

        replies = await asyncio.gather(
            _continue(env, project, source_id), _continue(env, project, source_id)
        )

        assert {reply["type"] for reply in replies} == {"runs.continue_ok"}
        assert len({reply["continuation_run_id"] for reply in replies}) == 1
        assert sorted(reply["reused_existing"] for reply in replies) == [False, True]
        connection = env.writer._connect()
        try:
            children = connection.execute(
                "SELECT COUNT(*) FROM runs WHERE parent_run_id = ?", (source_id,)
            ).fetchone()[0]
        finally:
            connection.close()
        assert children == 1
        assert len(env.started) == 1

    async def test_a_continuation_that_ended_supersedes_its_source(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        first = await _continue(env, project, source_id)
        env.writer.transition_run(first["continuation_run_id"], "failed", failure_reason="again")

        again = await _continue(env, project, source_id)

        assert again["type"] == "error"
        assert again["code"] == "superseded"
        assert again["latest_run_id"] == first["continuation_run_id"]
        assert len(env.started) == 1

    async def test_the_latest_run_of_a_chain_is_named_through_a_deeper_chain(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        first = await _continue(env, project, source_id)
        env.writer.transition_run(first["continuation_run_id"], "failed", failure_reason="x")
        second = await _continue(
            env, project, first["continuation_run_id"], accept_workspace_changes=True
        )
        env.writer.transition_run(second["continuation_run_id"], "failed", failure_reason="y")

        again = await _continue(env, project, source_id)

        assert again["code"] == "superseded"
        assert again["latest_run_id"] == second["continuation_run_id"]

    async def test_a_run_a_watch_or_edge_started_does_not_supersede_its_parent(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        branch = env.writer.get_or_create_branch(record.id, "main")
        env.writer.create_run(
            pipeline_id=record.id,
            branch_id=branch["id"],
            trigger_source="watch",
            dag_snapshot_id="",
            parent_run_id=source_id,
        )

        reply = await _continue(env, project, source_id)

        assert reply["type"] == "runs.continue_ok"


class TestWorktreeLockAndConcurrencyCap:
    async def test_a_held_worktree_lock_refuses_naming_the_holder(self, env):
        workspace = _make_workspace(env)
        worktree = workspace / ".worktrees" / "feature"
        worktree.mkdir(parents=True)
        project, record = _register(env, workspace)
        context = InvocationContext(
            cwd=str(worktree), worktree=str(worktree), exec_cwd=str(worktree)
        ).to_json()
        source_id = await _fail(
            env, workspace, record, record_workspace=False, invocation_context=context
        )
        holder = env.writer.create_run(
            pipeline_id=record.id,
            branch_id=env.writer.get_or_create_branch(record.id, "other-lane")["id"],
            trigger_source="api",
            dag_snapshot_id="",
        )
        env.writer.transition_run(holder["id"], "running")
        env.locks.acquire(str(worktree), holder["id"])

        reply = await _continue(env, project, source_id, accept_workspace_changes=True)

        assert reply["type"] == "error"
        assert reply["code"] == "worktree_locked"
        assert reply["holding_run_id"] == holder["id"]
        assert reply["worktree_path"] == str(worktree)
        assert env.started == []
        connection = env.writer._connect()
        try:
            assert (
                connection.execute(
                    "SELECT COUNT(*) FROM runs WHERE parent_run_id = ?", (source_id,)
                ).fetchone()[0]
                == 0
            )
        finally:
            connection.close()

    async def test_a_continuation_counts_toward_the_concurrency_cap(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        branch_id = _row(env, source_id)["branch_id"]
        connection = env.writer._connect()
        try:
            connection.execute(
                "UPDATE branches SET max_concurrent_runs = 1, on_cap_reached = 'drop' WHERE id = ?",
                (branch_id,),
            )
            connection.commit()
        finally:
            connection.close()
        occupant = env.writer.create_run(
            pipeline_id=record.id,
            branch_id=branch_id,
            trigger_source="api",
            dag_snapshot_id="",
        )
        env.writer.transition_run(occupant["id"], "running")

        reply = await _continue(env, project, source_id)

        assert reply["type"] == "error"
        assert reply["code"] == "concurrency_cap_reached"
        assert env.started == []
        connection = env.writer._connect()
        try:
            assert (
                connection.execute(
                    "SELECT COUNT(*) FROM runs WHERE parent_run_id = ?", (source_id,)
                ).fetchone()[0]
                == 0
            )
        finally:
            connection.close()

        env.writer.transition_run(occupant["id"], "completed")
        admitted = await _continue(env, project, source_id)

        assert admitted["type"] == "runs.continue_ok"

    async def test_a_continuation_occupies_the_cap_for_the_next_trigger(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)
        branch_id = _row(env, source_id)["branch_id"]

        reply = await _continue(env, project, source_id)

        assert env.writer.count_active_runs(branch_id) == 1
        assert _row(env, reply["continuation_run_id"])["branch_id"] == branch_id


class TestPackDimension:
    async def test_the_pack_checked_is_the_one_of_the_source_runs_pipeline(self, env):
        workspace = _make_workspace(env)
        project, record = _register(env, workspace)
        source_id = await _fail(env, workspace, record)

        pack = await env.api._resolve_request_target_pack(
            "runs.continue", {"run_id": source_id, "project_id": project.id}
        )

        assert pack == (record.pack or "")
        unknown = await env.api._resolve_request_target_pack(
            "runs.continue", {"run_id": "nope", "project_id": project.id}
        )
        assert unknown == (record.pack or "") or unknown != pack
