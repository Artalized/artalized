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

"""lines.list and line_of_work_changed over a real WebSocket (REQ-PLATFORM-059)."""

import asyncio
import json
import sqlite3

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

    env = Env()
    env.api, env.registry, env.writer, env.locks, env.runner = api, registry, writer, locks, runner
    env.tmp_path = tmp_path
    env.projects = projects
    env.store = store
    yield env
    await api.stop()
    store.close()


STAGES = [
    {"name": "plan", "pipelines": ["plan-pipe"]},
    {"name": "build", "pipelines": ["build-pipe"]},
]


def _make_project(env, name):
    workspace = (env.tmp_path / name).resolve()
    pack = workspace / ".artalized" / "packs" / "demo"
    (pack / "pipelines").mkdir(parents=True)
    manifest = {
        "name": "demo",
        "line_of_work": {
            "key": {"from": "input", "name": "item"},
            "stages": STAGES,
        },
    }
    (pack / "manifest.json").write_text(json.dumps(manifest))
    records = {}
    for pipeline in ("plan-pipe", "build-pipe"):
        (pack / "pipelines" / f"{pipeline}.yaml").write_text("name: x\n")
        records[pipeline] = env.registry.register(
            str(workspace), f"demo:pipelines/{pipeline}.yaml", max_retries=0
        )
    project = env.projects.register(name, str(workspace))
    return project, records, workspace


def _seed_run(env, record, item, worktree=None):
    branch = env.writer.get_or_create_branch(record.id, "main")
    snapshot_id = env.writer.save_dag_snapshot(record.id, [], [])
    context = (
        InvocationContext(cwd=worktree, worktree=worktree, exec_cwd=worktree).to_json()
        if worktree
        else None
    )
    return env.writer.create_run(
        pipeline_id=record.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
        trigger_metadata=json.dumps({"item": item}),
        invocation_context=context,
    )


def _open_hitl(env, run_id):
    with sqlite3.connect(env.tmp_path / "state.db") as conn:
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
            "VALUES (?, ?, 'ask', 'hitl_needed', '2999-01-01T00:00:00Z')",
            (f"nr-{run_id}", run_id),
        )


async def _connect(api):
    port = api._server.sockets[0].getsockname()[1]
    return await websockets.connect(f"ws://127.0.0.1:{port}")


async def _request(ws, message):
    await ws.send(json.dumps(message))
    return json.loads(await asyncio.wait_for(ws.recv(), 10))


async def _lines(env, project_id):
    async with await _connect(env.api) as ws:
        reply = await _request(ws, {"type": "lines.list", "project_id": project_id})
    assert reply["type"] == "lines_list"
    return {line["line_id"]: line for line in reply["lines"]}


async def test_list_reports_each_state_with_members_worktree_and_activity(env):
    project, records, workspace = _make_project(env, "alpha")
    worktree = str(workspace / ".worktrees" / "feature")
    running = _seed_run(env, records["plan-pipe"], "A", worktree)
    env.writer.transition_run(running["id"], "running")
    waiting = _seed_run(env, records["plan-pipe"], "B")
    env.writer.transition_run(waiting["id"], "running")
    _open_hitl(env, waiting["id"])
    failed = _seed_run(env, records["plan-pipe"], "C")
    env.writer.transition_run(failed["id"], "failed", failure_reason="boom")
    idle = _seed_run(env, records["plan-pipe"], "D")
    env.writer.transition_run(idle["id"], "completed")
    done_plan = _seed_run(env, records["plan-pipe"], "E")
    env.writer.transition_run(done_plan["id"], "completed")
    done_build = _seed_run(env, records["build-pipe"], "E")
    env.writer.transition_run(done_build["id"], "completed")

    lines = await _lines(env, project.id)

    assert {key: line["state"] for key, line in lines.items()} == {
        "demo:A": "running",
        "demo:B": "waiting_on_human",
        "demo:C": "failed",
        "demo:D": "idle",
        "demo:E": "done",
    }
    assert lines["demo:A"]["worktree"] == worktree
    assert lines["demo:A"]["current_stage"] == "plan"
    assert lines["demo:A"]["last_activity"]
    assert lines["demo:D"]["idle_since"] == lines["demo:D"]["last_activity"]
    assert lines["demo:A"]["idle_since"] is None
    assert {run["run_id"] for run in lines["demo:E"]["runs"]} == {
        done_plan["id"],
        done_build["id"],
    }
    assert lines["demo:E"]["current_stage"] == "build"


async def test_list_requires_project_id(env):
    async with await _connect(env.api) as ws:
        reply = await _request(ws, {"type": "lines.list"})

    assert reply["type"] == "error"
    assert reply["field"] == "project_id"


async def test_other_projects_runs_never_appear(env):
    project, records, _ = _make_project(env, "alpha")
    other, other_records, _ = _make_project(env, "beta")
    _seed_run(env, records["plan-pipe"], "A")
    foreign = _seed_run(env, other_records["plan-pipe"], "Z")

    mine = await _lines(env, project.id)
    theirs = await _lines(env, other.id)

    assert set(mine) == {"demo:A"}
    assert [run["run_id"] for run in theirs["demo:Z"]["runs"]] == [foreign["id"]]


async def _next_line_frame(ws, key):
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 10))
        if frame["type"] == "line_of_work_changed" and frame["line"]["key"] == key:
            return frame["line"]


async def test_change_frame_fires_on_status_transition_and_hitl_open(env):
    project, records, _ = _make_project(env, "alpha")
    run = _seed_run(env, records["plan-pipe"], "A")
    env.writer.transition_run(run["id"], "running")

    async with await _connect(env.api) as ws:
        reply = await _request(
            ws, {"type": "runs.subscribe", "scope": "project", "scope_id": project.id}
        )
        assert reply["type"] == "runs_subscribed"
        first = await _next_line_frame(ws, "A")
        assert first["state"] == "running"

        _open_hitl(env, run["id"])
        waiting = await _next_line_frame(ws, "A")
        assert waiting["state"] == "waiting_on_human"

        env.writer.transition_run(run["id"], "failed", failure_reason="boom")
        with sqlite3.connect(env.tmp_path / "state.db") as conn:
            conn.execute("UPDATE node_runs SET status = 'failed' WHERE run_id = ?", (run["id"],))
        failed = await _next_line_frame(ws, "A")
        assert failed["state"] == "failed"
