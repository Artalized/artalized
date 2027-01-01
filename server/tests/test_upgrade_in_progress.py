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

"""No run starts while the server is being upgraded (REQ-PLATFORM-081).

A real server with a real upgrade marker is asked for a run in every way that one can start. What a
person asks for is refused with the reason and accepted once the marker is gone; what the server
starts by itself waits for that moment.
"""

import asyncio
import json
import sqlite3
import time
from pathlib import Path

import pytest
import websockets
import yaml

from artalized_pipeline.upgrade_state import IN_PROGRESS_FILE, create_upgrade_marker
from artalized_server import api as api_module
from artalized_server import run_fix_helper
from artalized_server.batch_poller import BatchJobPoller
from artalized_server.core import Server
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.repair_integration import RepairIntegrationService
from artalized_server.run_start_gate import RunStartGate
from artalized_server.server_updates import ServerUpdates
from tests.batch_api_stub import batch_api_fixture, seed_batch_job  # noqa: F401
from tests.run_audit_world import REPO_PACKS, World
from tests.test_admin_lifecycle import _build_api, _connect_as, _send_recv
from tests.test_repair_integration import Harness
from tests.test_replay_api import SCRIPT_IDENTITY
from tests.test_replay_api import _World as RecordedPipeline

_TARGET = "0.2.0"
_AUTO_START = """\
pipeline:
  id: auto
  auto_start: true
  nodes:
    only:
      type: script
      script: printf ok
"""


class _Upgrade:
    """The marker of an upgrade, as the server and the supervisor leave it on the disk."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def begin(self, now: float | None = None) -> None:
        assert create_upgrade_marker(self.directory, "attempt-1", _TARGET, "0.1.0", now)

    def end(self) -> None:
        (self.directory / IN_PROGRESS_FILE).unlink()


@pytest.fixture(name="upgrade")
def upgrade_fixture(tmp_path: Path) -> _Upgrade:
    return _Upgrade(tmp_path / "upgrade")


class _Host:
    def __init__(self, root: Path, upgrade: _Upgrade) -> None:
        self.database = root / "state.db"
        self.executed: list[str] = []
        self.server = Server(
            db_path=self.database,
            port=0,
            hitl_interval=9999,
            pipeline_fn=self._execute,
            artalized_root=root,
            no_auth=True,
            server_updates=ServerUpdates(
                running_version="0.1.0",
                settings_files=[],
                upgrade_directory=upgrade.directory,
            ),
        )

    def _execute(self, pipeline_id: str, *_arguments: object, **_options: object) -> None:
        self.executed.append(pipeline_id)

    def runs(self) -> list[tuple]:
        with sqlite3.connect(self.database) as connection:
            return connection.execute("SELECT id, status FROM runs ORDER BY id").fetchall()

    async def ask(self, message: dict) -> dict:
        """The reply to `message`; what the server broadcasts to everyone is skipped."""
        port = self.server._api._server.sockets[0].getsockname()[1]
        async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
            await ws.send(json.dumps(message))
            while True:
                frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=30))
                if frame["type"] not in ("incident_created", "run_state_changed"):
                    return frame

    async def executions(self, count: int) -> list[str]:
        """What was executed once `count` runs were, or after a few seconds."""
        deadline = time.monotonic() + 5
        while len(self.executed) < count and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        return self.executed


@pytest.fixture(name="host")
async def host_fixture(tmp_path: Path, upgrade: _Upgrade):
    host = _Host(tmp_path, upgrade)
    await host.server.start()
    yield host
    await host.server.stop()


def _recorded_pipeline(host: _Host, tmp_path: Path) -> RecordedPipeline:
    server = host.server
    return RecordedPipeline(
        tmp_path, server._project_registry, server._registry, server._run_monitor
    )


def _trigger(world: RecordedPipeline) -> dict:
    return {"type": "trigger_pipeline", "pipeline_id": world.record.id}


def _enter(world: RecordedPipeline) -> dict:
    probe = {
        "schema_version": 1,
        "nodes": {"prep": {"state": "not_done"}, "report": {"state": "not_done"}},
        "contradictions": [],
    }
    path = world.workspace / world.record.pipeline_config
    definition = yaml.safe_load(path.read_text())
    definition["pipeline"]["state_probe"] = {"script": f"echo '{json.dumps(probe)}'"}
    path.write_text(yaml.dump(definition))
    return {**_trigger(world), "type": "runs.enter"}


def _continue(world: RecordedPipeline) -> dict:
    with sqlite3.connect(world.db_path) as connection:
        connection.execute("UPDATE runs SET status = 'failed'")
    return {
        "type": "runs.continue",
        "project_id": world.project.id,
        "run_id": world.source_run_id,
        "accept_workspace_changes": True,
    }


def _resume_after_a_restart(world: RecordedPipeline) -> dict:
    with sqlite3.connect(world.db_path) as connection:
        connection.execute("UPDATE runs SET status = 'paused'")
    return {
        "type": "runs.resume",
        "project_id": world.project.id,
        "run_id": world.source_run_id,
    }


def _replay(world: RecordedPipeline) -> dict:
    node_run_id = world.record_execution("recorded-node-run", "prep", SCRIPT_IDENTITY)
    return {
        "type": "node_history.replay",
        "project_id": world.project.id,
        "node_run_id": node_run_id,
    }


def _stub_run(world: RecordedPipeline) -> dict:
    return {
        "type": "stub_run_pipeline",
        "workspace": str(world.workspace),
        "pipeline_config": world.record.pipeline_config,
    }


@pytest.mark.parametrize(
    ("start", "accepted"),
    [
        (_trigger, "pipeline_triggered"),
        (_enter, "runs.enter_ok"),
        (_continue, "runs.continue_ok"),
        (_resume_after_a_restart, "runs.resume_ok"),
        (_replay, "node_history_replay"),
        (_stub_run, "stub_run_pipeline"),
    ],
)
async def test_a_requested_run_is_refused_until_the_upgrade_ends(
    host, upgrade, tmp_path, monkeypatch, start, accepted
):
    monkeypatch.setattr(api_module, "_invoke_stub_run_cli", lambda *_arguments: {"paths": []})
    message = start(_recorded_pipeline(host, tmp_path))
    runs = host.runs()
    upgrade.begin()

    refused = await host.ask(message)

    assert (refused["type"], refused.get("code")) == ("error", "upgrade_in_progress")
    assert "upgrade" in refused["message"] and _TARGET in refused["message"]
    assert host.runs() == runs
    assert host.executed == []

    upgrade.end()
    assert (await host.ask(message))["type"] == accepted


async def test_an_upgrade_that_begins_while_a_run_starts_refuses_it(host, upgrade, tmp_path):
    message = _trigger(_recorded_pipeline(host, tmp_path))
    runs = host.runs()
    store = host.server._run_monitor
    get_branch = store.get_or_create_branch

    def begin_first(*arguments: object) -> dict:
        upgrade.begin()
        return get_branch(*arguments)

    store.get_or_create_branch = begin_first
    refused = await host.ask(message)

    assert (refused["type"], refused.get("code")) == ("error", "upgrade_in_progress")
    assert host.runs() == runs


async def test_a_dead_upgrade_refuses_no_run(host, upgrade, tmp_path):
    message = _trigger(_recorded_pipeline(host, tmp_path))
    upgrade.begin(now=time.time() - 3600)
    assert (await host.ask(message))["type"] == "pipeline_triggered"


async def test_a_schedule_skips_its_run_and_stays_registered(host, upgrade, tmp_path, caplog):
    record = _recorded_pipeline(host, tmp_path).record
    host.server.register_schedule(record.id, "* * * * *")
    runs = host.runs()
    upgrade.begin()

    await host.server._on_schedule_trigger(record.id)

    assert host.runs() == runs
    assert f"pipeline {record.id} started no run" in caplog.text
    assert _TARGET in caplog.text
    assert host.server._scheduler.registered_crons() == {record.id: "* * * * *"}

    upgrade.end()
    await host.server._on_schedule_trigger(record.id)
    assert await host.executions(1) == [record.id]


def _auto_start_workspace(tmp_path: Path) -> Path:
    workspace = tmp_path / "auto"
    workspace.mkdir()
    (workspace / "auto.yaml").write_text(_AUTO_START)
    return workspace


async def test_auto_start_at_registration_waits_for_the_end_of_the_upgrade(
    host, upgrade, tmp_path, caplog
):
    workspace = _auto_start_workspace(tmp_path)
    upgrade.begin()
    registration = {
        "type": "register_pipeline",
        "workspace": str(workspace),
        "pipeline_config": "auto.yaml",
    }

    registered = await host.ask(registration)
    # The server answers a registration before it looks at `auto_start`.
    deadline = time.monotonic() + 5
    while "waits:" not in caplog.text and time.monotonic() < deadline:
        await asyncio.sleep(0.05)

    assert registered["type"] == "pipeline_registered"
    assert host.runs() == []

    upgrade.end()
    assert await host.executions(1) == [registered["pipeline_id"]]
    await asyncio.sleep(0.3)
    assert len(host.runs()) == 1


async def test_auto_start_at_server_start_waits_for_the_end_of_the_upgrade(tmp_path, upgrade):
    """The upgraded server starts while the marker still exists: the supervisor waits for it."""
    workspace = _auto_start_workspace(tmp_path)
    host = _Host(tmp_path, upgrade)
    host.server._store.open()
    kept = host.server._registry.register(str(workspace), "auto.yaml")
    (workspace / "gone.yaml").write_text(_AUTO_START)
    retired = host.server._registry.register(str(workspace), "gone.yaml")
    upgrade.begin()

    await host.server.start()
    try:
        assert host.runs() == []
        host.server._registry.set_retired(retired.id, True)
        upgrade.end()
        assert await host.executions(1) == [kept.id]
        await asyncio.sleep(0.3)
        assert host.executed == [kept.id]
    finally:
        await host.server.stop()


async def test_a_helper_for_a_failed_run_is_refused_until_the_upgrade_ends(
    host, upgrade, tmp_path, monkeypatch
):
    world = _recorded_pipeline(host, tmp_path)
    helper_config = "helper.yaml"
    monkeypatch.setattr(run_fix_helper, "HELPER_PIPELINE_CONFIG", helper_config)
    (world.workspace / helper_config).write_text(_AUTO_START.replace("  auto_start: true\n", ""))
    helper = host.server._registry.register(str(world.workspace), helper_config)
    world.record_execution("failed-node-run", "prep", SCRIPT_IDENTITY)
    with sqlite3.connect(world.db_path) as connection:
        connection.execute("UPDATE runs SET status = 'failed'")
        connection.execute("UPDATE node_runs SET status = 'failed'")
    request = {
        "type": "runs.fix",
        "project_id": world.project.id,
        "run_id": world.source_run_id,
    }
    runs = host.runs()
    upgrade.begin()

    refused = await host.ask(request)

    assert (refused["type"], refused.get("code")) == ("error", "upgrade_in_progress")
    assert host.runs() == runs

    upgrade.end()
    assert (await host.ask(request))["type"] == "runs.fix_ok"
    assert await host.executions(1) == [helper.id]


async def test_an_approved_deep_audit_is_refused_and_can_be_approved_after_the_upgrade(
    host, upgrade, tmp_path, monkeypatch
):
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(REPO_PACKS))
    world = World(tmp_path)
    for node in ("alpha", "beta"):
        world.agent_node(world.make_run(), node, f"hash-{node}")
    identities = [f"reference:pipelines/subject.yaml/{node}" for node in ("alpha", "beta")]
    project = {"project_id": world.project.id}
    planned = await host.ask(
        {
            "type": "deep_audit.plan",
            "pipeline_id": world.audited.id,
            "nodes": identities,
            **project,
        }
    )
    plan = planned["plan"]
    approval = {"type": "deep_audit.approve", "deep_audit_id": plan["id"], **project}
    runs = host.runs()
    upgrade.begin()

    refused = await host.ask({**approval, "drop": identities[1:]})

    assert (refused["type"], refused.get("code")) == ("error", "upgrade_in_progress")
    assert host.runs() == runs
    kept = world.monitor.get_deep_audit_plan(plan["id"])
    assert (kept["status"], kept["approved_cap_tokens"]) == ("proposed", None)
    assert kept["dropped_nodes"] == []

    upgrade.end()
    accepted = await host.ask(approval)
    assert (accepted["type"], accepted.get("status")) == ("deep_audit_approval", "running")
    assert await host.executions(1) == [world.auditor.id]


async def test_a_repair_integration_waits_for_the_end_of_the_upgrade(tmp_path, upgrade):
    harness = Harness(tmp_path)
    service = RepairIntegrationService(
        harness.world.monitor,
        harness.world.registry,
        runner=None,
        db_path=harness.world.db_path,
        enabled=True,
        launcher=harness.launch,
        start_gate=RunStartGate(upgrade.directory),
    )
    finding = harness.finding_file()
    run_id, _node_run_id = harness.recovered_run(finding)
    upgrade.begin()

    service.on_run_terminal(run_id)
    await asyncio.sleep(0.5)

    assert harness.launched == []
    # Not claimed, so that a server that starts now offers the finding again.
    assert harness.world.monitor.get_repair_integration(str(finding)) is None

    upgrade.end()
    await service.wait_idle()
    assert len(harness.launched) == 1


async def test_a_repair_integration_refused_after_its_claim_is_offered_again(tmp_path, upgrade):
    harness = Harness(tmp_path)
    gate = RunStartGate(upgrade.directory)
    monitor = harness.world.monitor

    async def launch(request: object) -> str | None:
        if not harness.launched:
            harness.launched.append(request)
            upgrade.begin()
        with gate.starting():
            return await harness.launch(request)

    service = RepairIntegrationService(
        monitor,
        harness.world.registry,
        runner=None,
        db_path=harness.world.db_path,
        enabled=True,
        launcher=launch,
        start_gate=gate,
    )
    finding = harness.finding_file()
    run_id, _node_run_id = harness.recovered_run(finding)

    service.on_run_terminal(run_id)
    await asyncio.sleep(0.5)
    assert monitor.get_repair_integration(str(finding)) is None

    upgrade.end()
    await service.wait_idle()
    assert monitor.get_repair_integration(str(finding))["status"] == "started"


async def test_the_server_gives_its_store_and_services_one_gate(host):
    gate = host.server._api._server_updates.run_start_gate
    assert host.server._run_monitor.start_gate is gate
    assert host.server._repair_integration._start_gate is gate


async def test_a_run_waiting_for_a_batch_job_resumes_after_the_upgrade(
    host, upgrade, tmp_path, batch_api
):
    world = _recorded_pipeline(host, tmp_path)
    with sqlite3.connect(world.db_path) as connection:
        connection.execute("UPDATE runs SET status = 'waiting'")
    seed_batch_job(world.run_monitor, world.source_run_id, "msgbatch_1")
    batch_api.status_by_batch["msgbatch_1"] = "ended"
    poller: BatchJobPoller = host.server._api._batch_poller
    upgrade.begin()

    await poller.tick()

    assert host.runs() == [(world.source_run_id, "waiting")]
    assert host.executed == []

    upgrade.end()
    await poller.tick()
    assert await host.executions(1) == [world.record.id]


@pytest.mark.parametrize("options", [{}, {"check_only": True}, {"confirm": True}])
async def test_a_restart_is_refused_until_the_upgrade_ends(tmp_path, upgrade, options):
    restarts: list[bool] = []
    updates = ServerUpdates(
        running_version="0.1.0", settings_files=[], upgrade_directory=upgrade.directory
    )
    api, _registry = await _build_api(
        tmp_path, on_restart_requested=lambda: restarts.append(True), server_updates=updates
    )
    request = {"type": "admin_restart", **options}
    upgrade.begin()
    try:
        async with await _connect_as(api, "good:owner@example.com") as ws:
            refused = await _send_recv(ws, request)
            assert (refused["type"], refused.get("code")) == ("error", "upgrade_in_progress")
            assert _TARGET in refused["message"]
            assert restarts == []

            upgrade.end()
            accepted = await _send_recv(ws, request)
            assert accepted["type"].startswith("admin_restart_")
    finally:
        await api.stop()
