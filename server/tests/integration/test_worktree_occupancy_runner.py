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

"""Worktree occupancy at the server-launched run boundary (REQ-PLATFORM-058)."""

import asyncio
import threading

import pytest

from artalized_pipeline.worktree_lock import WorktreeLockStore
from artalized_server.invocation_context import InvocationContext
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore


@pytest.fixture
def env(tmp_path):
    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    registry = PipelineRegistry(store)
    writer = RunMonitorStore(db_path)
    locks = WorktreeLockStore(db_path)
    worktree = tmp_path / "wt"
    worktree.mkdir()
    yield registry, writer, locks, str(worktree.resolve())
    store.close()


def _seed_run(writer, pipeline_id, worktree=None):
    branch = writer.get_or_create_branch(pipeline_id, "main")
    snapshot_id = writer.save_dag_snapshot(pipeline_id, [], [])
    context_json = None
    if worktree is not None:
        context_json = InvocationContext(
            cwd=worktree, worktree=worktree, exec_cwd=worktree
        ).to_json()
    return writer.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
        invocation_context=context_json,
    )


def _make_runner(registry, writer, locks, pipeline_fn, events):
    runner = PipelineRunner(
        registry,
        pipeline_fn=pipeline_fn,
        run_writer=writer,
        worktree_lock_store=locks,
    )

    async def listener(event):
        events.append(event)

    runner.set_worktree_lock_listener(listener)
    return runner


def _noop(pipeline_id, workspace_path, pipeline_config, **kwargs):
    return None


def _raising(pipeline_id, workspace_path, pipeline_config, **kwargs):
    raise RuntimeError("boom")


async def test_lock_held_while_running_and_released_after_success(env):
    registry, writer, locks, worktree = env
    record = registry.register("/ws", "p.yaml", max_retries=0)
    run = _seed_run(writer, record.id, worktree)
    started, proceed = threading.Event(), threading.Event()
    observed = {}

    def blocking(pipeline_id, workspace_path, pipeline_config, **kwargs):
        observed["lock"] = locks.get_lock(worktree)
        started.set()
        proceed.wait(10)

    events = []
    runner = _make_runner(registry, writer, locks, blocking, events)
    task = asyncio.create_task(runner.run(record.id, run_id=run["id"]))
    await asyncio.to_thread(started.wait, 10)
    proceed.set()
    await task

    assert observed["lock"]["run_id"] == run["id"]
    assert locks.get_lock(worktree) is None
    assert [e["change"] for e in events] == ["acquired", "released"]
    assert events[0]["pipeline_id"] == record.id
    assert events[0]["previous_run_id"] is None


async def test_lock_released_after_failure(env):
    registry, writer, locks, worktree = env
    record = registry.register("/ws", "p.yaml", max_retries=0)
    run = _seed_run(writer, record.id, worktree)
    runner = _make_runner(registry, writer, locks, _raising, [])

    await runner.run(record.id, run_id=run["id"])

    assert writer.get_run_raw(run["id"])["status"] == "failed"
    assert locks.get_lock(worktree) is None


async def test_lock_released_after_cancel(env):
    registry, writer, locks, worktree = env
    record = registry.register("/ws", "p.yaml", max_retries=0)
    run = _seed_run(writer, record.id, worktree)
    started, proceed = threading.Event(), threading.Event()

    def blocking(pipeline_id, workspace_path, pipeline_config, **kwargs):
        started.set()
        proceed.wait(10)

    runner = _make_runner(registry, writer, locks, blocking, [])
    task = asyncio.create_task(runner.run(record.id, run_id=run["id"]))
    await asyncio.to_thread(started.wait, 10)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    proceed.set()

    assert locks.get_lock(worktree) is None


async def test_second_run_on_same_worktree_is_refused(env):
    registry, writer, locks, worktree = env
    record = registry.register("/ws", "p.yaml", max_retries=2)
    first = _seed_run(writer, record.id, worktree)
    second = _seed_run(writer, record.id, worktree)
    started, proceed = threading.Event(), threading.Event()

    def blocking(pipeline_id, workspace_path, pipeline_config, **kwargs):
        started.set()
        proceed.wait(10)

    events = []
    runner = _make_runner(registry, writer, locks, blocking, events)
    first_task = asyncio.create_task(runner.run(record.id, run_id=first["id"]))
    await asyncio.to_thread(started.wait, 10)

    await runner.run(record.id, run_id=second["id"])
    refused = writer.get_run_raw(second["id"])
    proceed.set()
    await first_task

    assert refused["status"] == "failed"
    assert refused["failure_kind"] == "worktree_locked"
    assert first["id"] in refused["failure_reason"]
    assert writer.get_run_raw(first["id"])["status"] == "completed"
    assert [e["change"] for e in events] == ["acquired", "released"]


async def test_run_without_invocation_context_takes_no_lock(env):
    registry, writer, locks, _ = env
    record = registry.register("/ws", "p.yaml", max_retries=0)
    run = _seed_run(writer, record.id)
    events = []
    runner = _make_runner(registry, writer, locks, _noop, events)

    await runner.run(record.id, run_id=run["id"])

    assert events == []
    assert locks.list_active_locks() == []


async def test_stale_lock_from_failed_run_is_reclaimed(env):
    registry, writer, locks, worktree = env
    record = registry.register("/ws", "p.yaml", max_retries=0)
    stale = _seed_run(writer, record.id, worktree)
    writer.transition_run(stale["id"], "running")
    locks.acquire(worktree, stale["id"])
    writer.transition_run(stale["id"], "failed", failure_reason="x")
    run = _seed_run(writer, record.id, worktree)
    events = []
    runner = _make_runner(registry, writer, locks, _noop, events)

    await runner.run(record.id, run_id=run["id"])

    assert [e["change"] for e in events] == ["reclaimed", "released"]
    assert events[0]["previous_run_id"] == stale["id"]
    assert writer.get_run_raw(run["id"])["status"] == "completed"


def _write_pipeline_file(tmp_path, name, *, worktree_lock):
    path = tmp_path / name
    path.write_text(f"pipeline:\n  id: {name}\n  worktree_lock: {str(worktree_lock).lower()}\n")
    return str(path)


async def test_pipeline_declining_the_lock_takes_none_and_does_not_refuse_the_target(env, tmp_path):
    # DEV-001: a supervision run holding the worktree lock refused the target it launches there.
    registry, writer, locks, worktree = env
    supervisor = registry.register(
        "/ws", _write_pipeline_file(tmp_path, "sup.yaml", worktree_lock=False), max_retries=0
    )
    target = registry.register("/ws", "target.yaml", max_retries=0)
    supervisor_run = _seed_run(writer, supervisor.id, worktree)
    target_run = _seed_run(writer, target.id, worktree)
    started, proceed = threading.Event(), threading.Event()

    def blocking(pipeline_id, workspace_path, pipeline_config, **kwargs):
        started.set()
        proceed.wait(10)

    events = []
    supervisor_runner = _make_runner(registry, writer, locks, blocking, events)
    supervisor_task = asyncio.create_task(
        supervisor_runner.run(supervisor.id, run_id=supervisor_run["id"])
    )
    await asyncio.to_thread(started.wait, 10)
    observed_lock = locks.get_lock(worktree)

    target_runner = _make_runner(registry, writer, locks, _noop, events)
    await target_runner.run(target.id, run_id=target_run["id"])
    proceed.set()
    await supervisor_task

    assert observed_lock is None
    assert writer.get_run_raw(target_run["id"])["status"] == "completed"
    assert writer.get_run_raw(supervisor_run["id"])["status"] == "completed"
    assert [e["run_id"] for e in events] == [target_run["id"], target_run["id"]]


async def test_pipeline_declaring_the_lock_true_still_takes_it(env, tmp_path):
    registry, writer, locks, worktree = env
    record = registry.register(
        "/ws", _write_pipeline_file(tmp_path, "keep.yaml", worktree_lock=True), max_retries=0
    )
    run = _seed_run(writer, record.id, worktree)
    events = []
    runner = _make_runner(registry, writer, locks, _noop, events)

    await runner.run(record.id, run_id=run["id"])

    assert [e["change"] for e in events] == ["acquired", "released"]


async def test_pack_pipeline_declining_the_lock_is_read_through_its_pack_address(
    env, tmp_path, monkeypatch
):
    # A pack pipeline is registered as '<pack>:<relative>', not a file path; the declaration
    # must be read from the file that address resolves to.
    from artalized_server import pack_resolution

    source = tmp_path / "platform" / "packs"
    (source / "observer" / "pipelines").mkdir(parents=True)
    (source / "observer" / "pipelines" / "watch.yaml").write_text(
        "pipeline:\n  id: watch\n  worktree_lock: false\n"
    )
    monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(source))
    registry, writer, locks, worktree = env
    record = registry.register(str(tmp_path), "observer:pipelines/watch.yaml", max_retries=0)
    run = _seed_run(writer, record.id, worktree)
    events = []
    runner = _make_runner(registry, writer, locks, _noop, events)

    await runner.run(record.id, run_id=run["id"])

    assert events == []
    assert writer.get_run_raw(run["id"])["status"] == "completed"
