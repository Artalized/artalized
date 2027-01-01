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

"""The server's enforcement of a start node's `concurrency_key` (REQ-PIPELINE-140).

Verbs are sent over a real WebSocket against synthetic fixture pipelines and a
temporary run database. The runner is replaced by a recorder, so a triggered run
stays `running` until the test ends it.
"""

import asyncio
import json
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
import websockets
import yaml

from artalized_pipeline.concurrency_key import ConcurrencyKeyRefusal
from artalized_pipeline.worktree_lock import WorktreeLockStore
from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore
from artalized_server.core import Server
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
_REFERENCE_PIPELINE = "packs/reference/pipelines/example-concurrency-key.yaml"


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
    started: list[str] = []
    real_run = runner.run

    async def _record_run(pipeline_id, run_id=None, binding_profile=None, **controls):
        started.append(run_id)

    runner.run = _record_run  # type: ignore[method-assign]
    await api.start(host="127.0.0.1", port=0)

    env = Env()
    env.api, env.registry, env.writer, env.locks = api, registry, writer, locks
    env.tmp_path, env.projects, env.db_path = tmp_path, projects, db_path
    env.runner, env.real_run, env.started = runner, real_run, started
    env.workspace = (tmp_path / "ws").resolve()
    env.workspace.mkdir()
    env.project = projects.register("keyed-project", str(env.workspace))
    yield env
    await api.stop()
    store.close()


def _pipeline(env, name: str, *, policy: str = "drop", cap: int = 1, keyed: bool = True):
    start = {
        "type": "start",
        "run_lane": "main",
        "max_concurrent_runs": cap,
        "on_cap_reached": policy,
    }
    if keyed:
        start["concurrency_key"] = "lifecycle:${pipeline.identifiers}"
    pipeline = {
        "pipeline": {
            "id": name,
            "inputs": {
                "identifiers": {"type": "text", "label": "Identifiers", "source": "external"}
            },
            "nodes": {"begin": start},
        }
    }
    (env.workspace / f"{name}.yaml").write_text(yaml.safe_dump(pipeline))
    return env.registry.register(str(env.workspace), f"{name}.yaml", max_retries=0)


def _activate(env, record, identifiers: str) -> str | None:
    return env.writer.activate_for_trigger(
        pipeline_id=record.id,
        workspace_path=record.workspace_path,
        pipeline_config=record.pipeline_config,
        trigger_source="api",
        inputs={"identifiers": identifiers},
    )


def _refused(env, record, identifiers: str) -> ConcurrencyKeyRefusal | None:
    try:
        _activate(env, record, identifiers)
    except ConcurrencyKeyRefusal as refusal:
        return refusal
    return None


def _url(env) -> str:
    return f"ws://127.0.0.1:{env.api._server.sockets[0].getsockname()[1]}"


def _status(env, run_id: str) -> str:
    return env.writer.get_run_raw(run_id)["status"]


def _run_count(env) -> int:
    with env.writer._connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]


async def _send(env, message: dict) -> dict:
    async with websockets.connect(_url(env)) as ws:
        await ws.send(json.dumps(message))
        while True:
            reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=30))
            if reply.get("type") in ("pipeline_triggered", "runs.continue_ok", "error"):
                return reply


async def _trigger(env, record, identifiers: str, **extra) -> dict:
    return await _send(
        env,
        {
            "type": "trigger_pipeline",
            "pipeline_id": record.id,
            "inputs": {"identifiers": identifiers},
            **extra,
        },
    )


async def _continue(env, run_id: str, **extra) -> dict:
    # A run ended by the test recorded no workspace state, so the difference is accepted.
    return await _send(
        env,
        {
            "type": "runs.continue",
            "run_id": run_id,
            "project_id": env.project.id,
            "accept_workspace_changes": True,
            **extra,
        },
    )


async def test_trigger_refuses_a_held_key_before_any_run_row(env):
    record = _pipeline(env, "keyed")
    holder = (await _trigger(env, record, "REQ-1"))["run_id"]

    reply = await _trigger(env, record, "REQ-1")

    assert reply == {
        "type": "error",
        "code": "concurrency_key_held",
        "message": f"concurrency key 'lifecycle:REQ-1' is held by run {holder}",
        "concurrency_key": "lifecycle:REQ-1",
        "holding_run_id": holder,
    }
    assert _run_count(env) == 1


async def test_trigger_starts_another_key_while_one_is_running(env):
    record = _pipeline(env, "keyed")

    first = await _trigger(env, record, "REQ-1")
    second = await _trigger(env, record, "REQ-2")

    assert _status(env, first["run_id"]) == "running"
    assert _status(env, second["run_id"]) == "running"


async def test_keyless_lane_keeps_the_lane_wide_cap(env):
    record = _pipeline(env, "keyless", keyed=False)
    await _trigger(env, record, "REQ-1")

    reply = await _trigger(env, record, "REQ-2")

    assert reply["message"] == "Pipeline trigger dropped: concurrency cap reached with drop policy"
    assert "code" not in reply


async def test_queue_admits_a_same_key_launch(env):
    record = _pipeline(env, "queued", policy="queue")
    first = _activate(env, record, "REQ-1")

    second = _activate(env, record, "REQ-1")

    assert _status(env, first) == "running"
    assert _status(env, second) == "running"


async def test_cancel_oldest_cancels_only_a_run_of_the_same_key(env):
    record = _pipeline(env, "cancelling", policy="cancel_oldest")
    other = _activate(env, record, "REQ-2")
    first = _activate(env, record, "REQ-1")

    second = _activate(env, record, "REQ-1")

    assert _status(env, other) == "running"
    assert _status(env, first) == "cancelled"
    assert _status(env, second) == "running"


async def test_an_empty_key_is_refused_at_launch_naming_the_input(env):
    record = _pipeline(env, "keyed")

    reply = await _trigger(env, record, "")

    assert reply["code"] == "invalid_input"
    assert reply["field"] == "identifiers"
    assert "input 'identifiers'" in reply["message"]
    assert _run_count(env) == 0


async def test_continuation_of_a_held_key_is_refused_and_a_free_one_holds_it(env):
    record = _pipeline(env, "keyed")
    failed = _activate(env, record, "REQ-1")
    env.writer.transition_run(failed, "failed", failure_reason="boom")
    holder = _activate(env, record, "REQ-1")

    refused = await _continue(env, failed)

    assert refused["code"] == "concurrency_key_held"
    assert refused["concurrency_key"] == "lifecycle:REQ-1"
    assert refused["holding_run_id"] == holder
    assert _run_count(env) == 2

    env.writer.transition_run(holder, "completed")
    continued = await _continue(env, failed)

    assert continued["type"] == "runs.continue_ok"
    assert _refused(env, record, "REQ-1").holding_run_id == continued["continuation_run_id"]


def _checkout(env) -> dict:
    """Make the workspace a git checkout and return the facts of a launch from it."""
    subprocess.run(["git", "init", "-q", str(env.workspace)], check=True, capture_output=True)
    return {"cwd": str(env.workspace), "worktree": str(env.workspace)}


def _hold_the_engine(env) -> tuple[threading.Event, list[str]]:
    """Run the real runner over an engine that stays busy until the event is set."""
    release = threading.Event()
    executing: list[str] = []

    def _engine(pipeline_id, workspace_path, pipeline_config, run_id=None, **kwargs):
        executing.append(run_id)
        release.wait(timeout=30)

    env.runner._pipeline_fn = _engine
    env.runner.run = env.real_run
    return release, executing


async def _until(condition) -> None:
    deadline = time.monotonic() + 30
    while not condition():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.01)


def _locked_runs(env) -> list[str]:
    return [lock["run_id"] for lock in env.locks.list_active_locks()]


async def test_keyed_runs_of_one_checkout_run_concurrently_and_take_no_occupancy_lock(env):
    record = _pipeline(env, "keyed")
    facts = _checkout(env)
    release, executing = _hold_the_engine(env)

    first = await _trigger(env, record, "REQ-1", invocation_context=facts)
    second = await _trigger(env, record, "REQ-2", invocation_context=facts)
    await _until(lambda: len(executing) == 2)
    same = await _trigger(env, record, "REQ-1", invocation_context=facts)

    assert _status(env, first["run_id"]) == "running"
    assert _status(env, second["run_id"]) == "running"
    assert _locked_runs(env) == []
    assert same["code"] == "concurrency_key_held"
    release.set()
    await _until(lambda: _status(env, second["run_id"]) == "completed")


async def test_a_keyless_run_keeps_the_occupancy_lock(env):
    record = _pipeline(env, "keyless", cap=2, keyed=False)
    facts = _checkout(env)
    release, executing = _hold_the_engine(env)

    holder = (await _trigger(env, record, "REQ-1", invocation_context=facts))["run_id"]
    await _until(lambda: executing == [holder])
    refused = await _trigger(env, record, "REQ-2", invocation_context=facts)

    assert _locked_runs(env) == [holder]
    assert refused["code"] == "worktree_locked"
    assert refused["holding_run_id"] == holder
    release.set()
    await _until(lambda: _locked_runs(env) == [])


@pytest.mark.parametrize("keyed", [True, False])
async def test_continue_and_rerun_take_the_occupancy_lock_of_a_keyless_run_only(env, keyed):
    record = _pipeline(env, "flow", cap=2, keyed=keyed)
    facts = _checkout(env)
    failed = (await _trigger(env, record, "REQ-1", invocation_context=facts))["run_id"]
    env.writer.transition_run(failed, "failed", failure_reason="boom")
    other = (await _trigger(env, record, "REQ-2", invocation_context=facts))["run_id"]
    env.locks.acquire(str(env.workspace), other)

    reply = await _continue(env, failed, rerun=["begin"])

    if keyed:
        assert reply["type"] == "runs.continue_ok"
    else:
        assert reply["code"] == "worktree_locked"
        assert reply["holding_run_id"] == other


@pytest.mark.parametrize("ending", ["completed", "failed", "cancelled", "incomplete"])
async def test_every_terminal_status_releases_the_key(env, ending):
    record = _pipeline(env, "keyed")
    env.writer.transition_run(_activate(env, record, "REQ-1"), ending)

    assert _refused(env, record, "REQ-1") is None


async def test_cancelling_through_the_api_releases_the_key(env):
    record = _pipeline(env, "keyed")
    run_id = _activate(env, record, "REQ-1")

    await _send_cancel(env, run_id)

    assert _status(env, run_id) == "cancelled"
    assert _refused(env, record, "REQ-1") is None


async def _send_cancel(env, run_id: str) -> None:
    async with websockets.connect(_url(env)) as ws:
        await ws.send(
            json.dumps({"type": "runs.cancel", "run_id": run_id, "project_id": env.project.id})
        )
        await asyncio.wait_for(ws.recv(), timeout=30)


async def test_startup_recovery_releases_the_key_of_an_orphaned_run(env):
    record = _pipeline(env, "keyed")
    run_id = _activate(env, record, "REQ-1")
    assert _refused(env, record, "REQ-1") is not None

    RunMonitorStore(env.db_path).recover_orphaned_runs()

    assert _status(env, run_id) == "failed"
    assert _refused(env, record, "REQ-1") is None


def _failing_runner(env, monkeypatch, on_backoff) -> None:
    def _fail(*args, **kwargs):
        raise RuntimeError("boom")

    count_retry = env.registry.increment_retry

    def _count_retry(pipeline_id, error):
        # Called after the attempt is stamped failed and before the retry row is made.
        on_backoff()
        return count_retry(pipeline_id, error)

    env.runner._pipeline_fn = _fail
    monkeypatch.setattr(env.registry, "increment_retry", _count_retry)
    monkeypatch.setattr("artalized_server.runner._BACKOFF_BASE", 0)
    env.runner.run = env.real_run


def _retry_rows(env, run_id: str) -> list:
    with env.writer._connect() as conn:
        return conn.execute("SELECT * FROM runs WHERE parent_run_id = ?", (run_id,)).fetchall()


async def test_a_retry_row_carries_the_key(env, monkeypatch):
    record = _pipeline(env, "keyed")
    run_id = _activate(env, record, "REQ-1")
    _failing_runner(env, monkeypatch, lambda: None)

    await env.runner.run(record.id, run_id=run_id, max_retries=1)

    assert [row["concurrency_key"] for row in _retry_rows(env, run_id)] == ["lifecycle:REQ-1"]


async def test_a_retry_is_abandoned_when_another_run_took_the_key(env, monkeypatch):
    record = _pipeline(env, "keyed")
    run_id = _activate(env, record, "REQ-1")
    taken: list[str] = []
    _failing_runner(env, monkeypatch, lambda: taken.append(_activate(env, record, "REQ-1")))

    await env.runner.run(record.id, run_id=run_id, max_retries=1)

    assert _retry_rows(env, run_id) == []
    assert _status(env, taken[0]) == "running"
    assert taken[0] in env.registry.get(record.id).last_error


async def test_a_scheduled_tick_on_a_held_or_unresolved_key_starts_nothing(env):
    record = _pipeline(env, "keyed")
    server = Server.__new__(Server)
    server._registry, server._run_monitor, server._runner = env.registry, env.writer, env.runner
    server._api = env.api

    await server._on_schedule_trigger(record.id)

    assert _run_count(env) == 0


def test_atomic_trigger_activation_across_threads(tmp_path):
    env, record = _bare_env(tmp_path)
    for round_number in range(5):
        key = f"REQ-{round_number}"
        barrier = threading.Barrier(8)
        admitted: list[str] = []
        refused: list[ConcurrencyKeyRefusal] = []

        def launch() -> None:
            barrier.wait()
            try:
                admitted.append(_activate(env, record, key))
            except ConcurrencyKeyRefusal as refusal:
                refused.append(refusal)

        threads = [threading.Thread(target=launch) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert len(admitted) == 1
        assert [refusal.holding_run_id for refusal in refused] == admitted * 7


_PROCESS_TRIGGER = """
import sys, time
from pathlib import Path
from artalized_pipeline.concurrency_key import ConcurrencyKeyRefusal
from artalized_server.run_monitor import RunMonitorStore

database, workspace, go, ready = (Path(argument) for argument in sys.argv[1:5])
store = RunMonitorStore(database)
ready.touch()
while not go.exists():
    time.sleep(0.005)
try:
    store.activate_for_trigger(
        pipeline_id=sys.argv[5],
        workspace_path=str(workspace),
        pipeline_config="keyed.yaml",
        trigger_source="api",
        inputs={"identifiers": "REQ-1"},
    )
    print("admitted")
except ConcurrencyKeyRefusal:
    print("refused")
"""


def test_atomic_trigger_activation_across_processes(tmp_path):
    env, record = _bare_env(tmp_path)
    go = tmp_path / "go"
    ready = [tmp_path / f"ready-{index}" for index in range(6)]
    processes = [
        # unread-pipe-ok: prints one word, which communicate() reads
        subprocess.Popen(
            [
                sys.executable,
                "-c",
                _PROCESS_TRIGGER,
                str(env.db_path),
                str(env.workspace),
                str(go),
                str(marker),
                record.id,
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        for marker in ready
    ]
    deadline = time.monotonic() + 60
    while not all(marker.exists() for marker in ready):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    go.touch()

    outputs = sorted(process.communicate(timeout=60)[0].strip() for process in processes)

    assert outputs == ["admitted"] + ["refused"] * 5


def _bare_env(tmp_path: Path):
    """A registered keyed pipeline over a temporary run database, with no API."""
    env = Env()
    env.db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=env.db_path)
    store.open()
    env.registry = PipelineRegistry(store)
    env.writer = RunMonitorStore(env.db_path)
    env.workspace = (tmp_path / "ws").resolve()
    env.workspace.mkdir()
    return env, _pipeline(env, "keyed")


def test_the_reference_pipeline_refuses_a_second_launch_of_one_item(tmp_path):
    env, _ = _bare_env(tmp_path)
    pipeline = yaml.safe_load((_REPOSITORY_ROOT / _REFERENCE_PIPELINE).read_text())["pipeline"]
    assert pipeline["binding_profile"] == "mock"
    record = env.registry.register(str(_REPOSITORY_ROOT), _REFERENCE_PIPELINE, max_retries=0)

    def launch(item: str) -> str | None:
        return env.writer.activate_for_trigger(
            pipeline_id=record.id,
            workspace_path=record.workspace_path,
            pipeline_config=record.pipeline_config,
            trigger_source="api",
            inputs={"item": item},
        )

    holder = launch("alpha")
    other = launch("beta")
    with pytest.raises(ConcurrencyKeyRefusal) as refused:
        launch("alpha")

    assert holder and other
    assert refused.value.holding_run_id == holder
