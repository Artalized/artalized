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

"""worktrees.list and worktree_lock_changed over a real WebSocket (REQ-PLATFORM-058)."""

import asyncio
import json
import subprocess

import pytest
import websockets

from artalized_pipeline.worktree_lock import WorktreeLockStore
from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore
from artalized_server.invocation_context import InvocationContext
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore
from tests.state_poll import stop_state_poll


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
    runner.set_worktree_lock_listener(api.notify_worktree_lock_change)
    await api.start(host="127.0.0.1", port=0)
    await stop_state_poll(api)

    env = Env()
    env.api, env.registry, env.writer, env.locks, env.runner = api, registry, writer, locks, runner
    env.tmp_path = tmp_path
    env.projects = projects
    env.store = store
    yield env
    await api.stop()
    store.close()


def _make_project(env, name):
    workspace = (env.tmp_path / name).resolve()
    worktree = workspace / ".worktrees" / "feature"
    worktree.mkdir(parents=True)
    (workspace / f"{name}-flow.yaml").write_text("pipeline:\n  id: flow\n  nodes: {}\n")
    project = env.projects.register(name, str(workspace))
    record = env.registry.register(str(workspace), f"{name}-flow.yaml", max_retries=0)
    return project, record, str(worktree)


def _seed_run(env, pipeline_id, worktree):
    branch = env.writer.get_or_create_branch(pipeline_id, "main")
    snapshot_id = env.writer.save_dag_snapshot(pipeline_id, [], [])
    context = InvocationContext(cwd=worktree, worktree=worktree, exec_cwd=worktree)
    return env.writer.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
        invocation_context=context.to_json(),
    )


async def _connect(api):
    port = api._server.sockets[0].getsockname()[1]
    return await websockets.connect(f"ws://127.0.0.1:{port}")


async def _request(ws, message):
    await ws.send(json.dumps(message))
    return json.loads(await asyncio.wait_for(ws.recv(), 10))


async def _subscribe(env, project_id):
    ws = await _connect(env.api)
    reply = await _request(
        ws, {"type": "runs.subscribe", "scope": "project", "scope_id": project_id}
    )
    assert reply["type"] == "runs_subscribed"
    return ws


async def test_list_returns_held_lock_with_all_fields(env):
    project, record, worktree = _make_project(env, "alpha")
    run = _seed_run(env, record.id, worktree)
    env.writer.transition_run(run["id"], "running")
    env.locks.acquire(worktree, run["id"])

    async with await _connect(env.api) as ws:
        reply = await _request(ws, {"type": "worktrees.list", "project_id": project.id})

    assert reply["type"] == "worktrees_list"
    assert reply["project_id"] == project.id
    assert len(reply["worktrees"]) == 1
    entry = reply["worktrees"][0]
    assert entry["worktree_path"] == worktree
    assert entry["run_id"] == run["id"]
    assert entry["pipeline_id"] == record.id
    assert entry["pipeline_name"] == "alpha-flow"
    assert entry["acquired_at"]


async def test_list_omits_stale_unheld_and_other_project_locks(env):
    project, record, worktree = _make_project(env, "alpha")
    other_project, other_record, other_worktree = _make_project(env, "beta")
    stale = _seed_run(env, record.id, worktree)
    env.writer.transition_run(stale["id"], "running")
    env.locks.acquire(worktree, stale["id"])
    env.writer.transition_run(stale["id"], "failed", failure_reason="x")
    foreign = _seed_run(env, other_record.id, other_worktree)
    env.writer.transition_run(foreign["id"], "running")
    env.locks.acquire(other_worktree, foreign["id"])

    async with await _connect(env.api) as ws:
        reply = await _request(ws, {"type": "worktrees.list", "project_id": project.id})
        other = await _request(ws, {"type": "worktrees.list", "project_id": other_project.id})

    assert reply["worktrees"] == []
    assert [w["run_id"] for w in other["worktrees"]] == [foreign["id"]]


async def test_list_requires_project_id(env):
    async with await _connect(env.api) as ws:
        reply = await _request(ws, {"type": "worktrees.list"})

    assert reply["type"] == "error"
    assert reply["field"] == "project_id"


async def test_git_state_alone_never_marks_a_worktree_held(env, tmp_path):
    project, _record, _worktree = _make_project(env, "gamma")
    repo = tmp_path / "gamma" / "repo"
    repo.mkdir()
    git = ["git", "-C", str(repo)]
    subprocess.run(git + ["init", "-q"], check=True)
    subprocess.run(
        git
        + ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "c"],
        check=True,
    )
    (repo / "dirty.txt").write_text("modified")

    async with await _connect(env.api) as ws:
        reply = await _request(ws, {"type": "worktrees.list", "project_id": project.id})

    assert reply["worktrees"] == []


async def test_subscriber_receives_acquired_and_released_frames(env):
    project, record, worktree = _make_project(env, "alpha")
    run = _seed_run(env, record.id, worktree)
    subscriber = await _subscribe(env, project.id)

    async with subscriber:
        await env.runner.run(record.id, run_id=run["id"])
        frames = []
        while len(frames) < 2:
            frame = json.loads(await asyncio.wait_for(subscriber.recv(), 10))
            if frame["type"] == "worktree_lock_changed":
                frames.append(frame)

    assert [f["change"] for f in frames] == ["acquired", "released"]
    assert frames[0] == {
        "type": "worktree_lock_changed",
        "project_id": project.id,
        "change": "acquired",
        "worktree_path": worktree,
        "run_id": run["id"],
        "pipeline_id": record.id,
        "previous_run_id": None,
    }


async def test_subscriber_receives_reclaimed_frame_naming_previous_holder(env):
    project, record, worktree = _make_project(env, "alpha")
    stale = _seed_run(env, record.id, worktree)
    env.writer.transition_run(stale["id"], "running")
    env.locks.acquire(worktree, stale["id"])
    env.writer.transition_run(stale["id"], "failed", failure_reason="x")
    run = _seed_run(env, record.id, worktree)
    subscriber = await _subscribe(env, project.id)

    async with subscriber:
        await env.runner.run(record.id, run_id=run["id"])
        first = json.loads(await asyncio.wait_for(subscriber.recv(), 10))

    assert first["change"] == "reclaimed"
    assert first["run_id"] == run["id"]
    assert first["previous_run_id"] == stale["id"]


async def test_other_project_subscriber_receives_nothing(env):
    _project, record, worktree = _make_project(env, "alpha")
    other_project, _other_record, _other_worktree = _make_project(env, "beta")
    run = _seed_run(env, record.id, worktree)
    subscriber = await _subscribe(env, other_project.id)

    async with subscriber:
        await env.runner.run(record.id, run_id=run["id"])
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(subscriber.recv(), 0.5)


async def test_trigger_is_refused_while_worktree_is_held(env):
    _project, record, worktree = _make_project(env, "alpha")
    holder = _seed_run(env, record.id, worktree)
    env.writer.transition_run(holder["id"], "running")
    env.locks.acquire(worktree, holder["id"])

    async with await _connect(env.api) as ws:
        reply = await _request(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
                "invocation_context": {"cwd": worktree, "worktree": worktree},
            },
        )

    assert reply["type"] == "error"
    assert reply["code"] == "worktree_locked"
    assert reply["holding_run_id"] == holder["id"]
    assert reply["worktree_path"] == worktree


async def test_trigger_of_a_pipeline_declining_the_lock_is_not_refused_while_worktree_is_held(env):
    # DEV-001: an observer pipeline never takes the lock, so the held worktree does not refuse it.
    _project, held_record, worktree = _make_project(env, "alpha")
    pipeline_file = env.tmp_path / "observer.yaml"
    pipeline_file.write_text("pipeline:\n  id: observer\n  worktree_lock: false\n")
    observer = env.registry.register(str(env.tmp_path / "alpha"), str(pipeline_file), max_retries=0)
    holder = _seed_run(env, held_record.id, worktree)
    env.writer.transition_run(holder["id"], "running")
    env.locks.acquire(worktree, holder["id"])

    async with await _connect(env.api) as ws:
        reply = await _request(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": observer.id,
                "invocation_context": {"cwd": worktree, "worktree": worktree},
            },
        )

    assert reply.get("code") != "worktree_locked"
