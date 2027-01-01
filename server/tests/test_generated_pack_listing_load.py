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

"""REQ-SERVER-042: listing and starting the server do not hash a generated pack's inputs per registration.

A generated pack is identified by a content key. These tests drive the server's listing and
start with 30 registrations of one generated pack and bound the cost by counts and by what
the event loop still answers, never by wall-clock time.
"""

# ruff: noqa: F811

import asyncio
import json
import os
import shutil
import threading
import time
from pathlib import Path

import pytest
import requests

from artalized_pipeline import generated_packs, generation_key
from artalized_pipeline.pack_generator import generating_extensions
from artalized_server import api as api_module
from artalized_server import core as core_module
from artalized_server import pipeline_fn
from artalized_server.core import Server
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from tests.held_call import GIVE_UP_SECONDS, HeldCall
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _add_project,
    _connect,
    _port,
    _record_runner_calls,
    _send_recv,
    _server_over,
    api,
    deployer,
    project_registry,
    registry,
    run_monitor,
    runner,
    session_store,
    store,
    verifier,
)
from tests.test_generated_pack_provenance import (
    DECLARED_INPUT,
    GENERATED_NAME,
    PLATFORM_PACKS,
    seed_generating_workspace,
)

REGISTRATIONS = 30

_INPUTS_PIPELINE = (
    "pipeline:\n"
    "  id: with-inputs\n"
    "  inputs:\n"
    "    tag:\n"
    "      type: text\n"
    "      label: Requirement tag\n"
    "      source: external\n"
    "  nodes:\n"
    "    s:\n"
    "      type: script\n"
    "      script: x.sh\n"
)


@pytest.fixture(autouse=True)
def platform_packs(tmp_path, monkeypatch):
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    generation_key._KEY_MEMO.clear()
    yield
    generation_key._KEY_MEMO.clear()


@pytest.fixture
async def generated_workspace(api, tmp_path) -> Path:
    """A project whose generated pack registers 30 pipelines."""
    workspace = seed_generating_workspace(tmp_path)
    names = [f"pipeline-{index:02d}" for index in range(REGISTRATIONS)]
    (workspace / DECLARED_INPUT).write_text(json.dumps({"pipelines": names}))
    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        listed = await _send_recv(ws, {"type": "list_pipelines"})
    assert added["type"] == "project_added", added
    assert len(listed["pipelines"]) == REGISTRATIONS
    generation_key._KEY_MEMO.clear()
    return workspace


@pytest.fixture
def computations(monkeypatch) -> list[Path]:
    calls: list[Path] = []
    original = generation_key.compute_generation_key

    def counting(workspace_root, *arguments, **keywords):
        calls.append(workspace_root)
        return original(workspace_root, *arguments, **keywords)

    monkeypatch.setattr(generation_key, "compute_generation_key", counting)
    return calls


@pytest.fixture
def digested(monkeypatch) -> list[Path]:
    reads: list[Path] = []
    original = generation_key._file_digest

    def counting(path: Path) -> str:
        reads.append(path)
        return original(path)

    monkeypatch.setattr(generation_key, "_file_digest", counting)
    return reads


async def test_one_request_computes_the_key_of_the_generated_pack_once(
    api, generated_workspace, computations
):
    async with await _connect(api) as ws:
        for message in ({"type": "list_pipelines"}, {"type": "list_pipelines", "catalog": True}):
            generation_key._KEY_MEMO.clear()
            computations.clear()

            reply = await _send_recv(ws, message)

            assert reply["type"] == "pipelines_list", reply
            assert len(reply["pipelines"]) == REGISTRATIONS
            assert len(computations) == 1, message


async def test_a_second_listing_with_nothing_changed_reads_no_file(
    api, generated_workspace, digested
):
    async with await _connect(api) as ws:
        first = await _send_recv(ws, {"type": "list_pipelines"})
        reads_of_the_first = len(digested)
        second = await _send_recv(ws, {"type": "list_pipelines"})

    assert reads_of_the_first > 0
    assert len(digested) == reads_of_the_first
    assert len(first["pipelines"]) == len(second["pipelines"]) == REGISTRATIONS


async def test_a_listing_does_not_block_the_event_loop(api, generated_workspace, monkeypatch):
    original = api_module.pipeline_yaml_path
    resolution = HeldCall()

    def held(workspace_path, pipeline_config):
        if not resolution.entered.is_set():
            resolution.hold()
        return original(workspace_path, pipeline_config)

    monkeypatch.setattr(api_module, "pipeline_yaml_path", held)
    async with await _connect(api) as lister, await _connect(api) as other:
        # The client shares the event loop with the server here, so on a blocked loop the
        # probes below run only after the held resolution gave up.
        await lister.send(json.dumps({"type": "list_pipelines"}))
        assert await asyncio.to_thread(resolution.entered.wait, 2 * GIVE_UP_SECONDS)
        health = await asyncio.to_thread(
            requests.get,
            f"http://127.0.0.1:{_port(api)}/health",
            headers={"Connection": "close"},
            timeout=5,
        )
        projects = await _send_recv(other, {"type": "list_projects"})

        assert health.status_code == 200
        assert projects["type"] == "projects_list"
        assert not resolution.gave_up
        resolution.release()
        reply = json.loads(await asyncio.wait_for(lister.recv(), timeout=10))

    assert reply["type"] == "pipelines_list"
    assert len(reply["pipelines"]) == REGISTRATIONS


def _slow_priming(monkeypatch) -> threading.Event:
    """Hold the priming of every registration until the returned event is set.

    The wait runs off the event loop, as the resolution of a registration does.
    """
    gate = threading.Event()
    original = api_module.WebSocketAPI._prime_registration

    async def slow(self, record):
        await asyncio.to_thread(gate.wait, 20)
        await original(self, record)

    monkeypatch.setattr(api_module.WebSocketAPI, "_prime_registration", slow)
    return gate


async def test_start_answers_while_priming_runs_and_a_trigger_waits_for_its_registration(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
):
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    (workspace / ".artalized" / "pipelines" / "with-inputs.yaml").write_text(_INPUTS_PIPELINE)
    project_registry.register(name="demo", workspace_path=str(workspace))
    resolvable = registry.register(str(workspace), ".artalized/pipelines/with-inputs.yaml")
    unresolvable = registry.register(str(workspace), "reference:pipelines/ghost.yaml")
    gate = _slow_priming(monkeypatch)
    shared = (
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
    )
    server = _server_over(shared, tmp_path)
    started = time.monotonic()
    await server.start(host="127.0.0.1", port=0)
    try:
        assert time.monotonic() - started < 5
        assert server._priming_task is not None and not server._priming_task.done()
        health = await asyncio.to_thread(
            requests.get,
            f"http://127.0.0.1:{_port(server)}/health",
            headers={"Connection": "close"},
            timeout=5,
        )
        assert health.status_code == 200
        async with await _connect(server) as ws:
            projects = await _send_recv(ws, {"type": "list_projects"})
            assert projects["type"] == "projects_list"

            _record_runner_calls(server)
            await ws.send(json.dumps({"type": "trigger_pipeline", "pipeline_id": resolvable.id}))
            await ws.send(json.dumps({"type": "trigger_pipeline", "pipeline_id": unresolvable.id}))
            await asyncio.sleep(0.3)
            waiting = asyncio.ensure_future(ws.recv())
            await asyncio.sleep(0.3)
            assert not waiting.done(), "a trigger was answered before its registration was primed"

            gate.set()
            replies = [json.loads(await asyncio.wait_for(waiting, timeout=10))]
            replies.append(json.loads(await asyncio.wait_for(ws.recv(), timeout=10)))
    finally:
        gate.set()
        await server.stop()

    by_code = {reply.get("code"): reply for reply in replies}
    assert "Missing required input" in by_code["invalid_input"]["message"]
    assert "pipeline_unresolved" in by_code


async def test_scan_inputs_waits_for_priming_and_is_answered_from_it(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
):
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    (workspace / ".artalized" / "pipelines" / "with-inputs.yaml").write_text(_INPUTS_PIPELINE)
    project_registry.register(name="demo", workspace_path=str(workspace))
    record = registry.register(str(workspace), ".artalized/pipelines/with-inputs.yaml")
    gate = _slow_priming(monkeypatch)
    shared = (
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
    )
    server = _server_over(shared, tmp_path)
    await server.start(host="127.0.0.1", port=0)
    try:
        async with await _connect(server) as ws:
            await ws.send(json.dumps({"type": "pipeline.scan_inputs", "pipeline_id": record.id}))
            waiting = asyncio.ensure_future(ws.recv())
            await asyncio.sleep(0.3)
            assert not waiting.done()
            gate.set()
            reply = json.loads(await asyncio.wait_for(waiting, timeout=10))
    finally:
        gate.set()
        await server.stop()

    assert [descriptor["input_id"] for descriptor in reply["descriptors"]] == ["tag"]


async def test_the_start_loops_of_the_server_resolve_registrations_off_the_event_loop(
    tmp_path, monkeypatch
):
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    (workspace / ".artalized" / "pipelines" / "with-inputs.yaml").write_text(_INPUTS_PIPELINE)
    server = Server(db_path=tmp_path / "server.db", port=0, artalized_root=tmp_path)
    server._store.open()
    server._registry.register(str(workspace), ".artalized/pipelines/with-inputs.yaml")
    loop_thread = threading.current_thread()
    resolving_threads: list[threading.Thread] = []
    original = core_module.pipeline_yaml_path

    def recording(workspace_path, pipeline_config):
        resolving_threads.append(threading.current_thread())
        return original(workspace_path, pipeline_config)

    monkeypatch.setattr(core_module, "pipeline_yaml_path", recording)
    try:
        await server._register_declared_schedules()
        await server._reactivate_auto_start_pipelines()
    finally:
        server._store.close()

    assert len(resolving_threads) == 2
    assert loop_thread not in resolving_threads


async def test_a_run_start_resolves_its_pipeline_file_on_the_key_of_the_content(
    tmp_path, monkeypatch
):
    workspace = seed_generating_workspace(tmp_path)
    owner = generating_extensions(workspace)[GENERATED_NAME]
    target = workspace / DECLARED_INPUT
    settled = time.time() - 3600
    os.utime(target, (settled, settled))
    published: list[str] = []

    def publish(workspace_root, generating_owner, key=None):
        resolved = key or generated_packs.remembered_generation_key(
            workspace_root, generating_owner
        )
        directory = generated_packs.generated_pack_directory(
            workspace_root, generating_owner.declaration.pack, resolved
        )
        if not directory.is_dir():
            (directory / "pipelines").mkdir(parents=True)
            (directory / "manifest.json").write_text(json.dumps({"name": GENERATED_NAME}))
            (directory / "pipelines" / "hello.yaml").write_text("pipeline: {}\n")
            published.append(resolved)
        return directory

    monkeypatch.setattr(generated_packs, "ensure_generated_pack", publish)
    address = f"{GENERATED_NAME}:pipelines/hello.yaml"
    remembered = generated_packs.remembered_generation_key(workspace, owner)
    served_before = api_module.pipeline_yaml_path(workspace, address)
    original = target.read_text()
    target.write_text(original.replace("hello", "jello"))
    os.utime(target, (settled, settled))

    served_after = api_module.pipeline_yaml_path(workspace, address)
    command = pipeline_fn._run_command(
        "artalized-engine",
        str(workspace),
        address,
        run_id=None,
        db_path=None,
        binding_profile=None,
        exec_cwd=None,
    )

    new_key = generated_packs.compute_generation_key(workspace, owner)
    assert new_key != remembered
    assert served_before == served_after, "a listing keeps serving the remembered generation"
    assert new_key in Path(command[command.index("run") + 1]).parts
    assert remembered not in Path(command[command.index("run") + 1]).parts


async def test_a_large_extension_checkout_is_bounded_by_counts_not_by_registrations(
    api, tmp_path, monkeypatch, digested
):
    packs = tmp_path / "packs-copy"
    shutil.copytree(PLATFORM_PACKS, packs)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(packs))
    extension = packs / "reference"
    git_objects = extension / ".git" / "objects"
    git_objects.mkdir(parents=True)
    for index in range(5000):
        (git_objects / f"object-{index}").write_text(str(index))
    worktrees = []
    for index in range(12):
        worktree = extension / ".worktrees" / f"wt-{index}"
        shutil.copytree(extension / "generator", worktree / "generator")
        (worktree / ".git").write_text("gitdir: elsewhere\n")
        worktrees.append(worktree)
    workspace = seed_generating_workspace(tmp_path)
    names = [f"pipeline-{index:02d}" for index in range(REGISTRATIONS)]
    (workspace / DECLARED_INPUT).write_text(json.dumps({"pipelines": names}))
    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        assert added["type"] == "project_added", added
        generation_key._KEY_MEMO.clear()
        digested.clear()

        first = await _send_recv(ws, {"type": "list_pipelines"})
        first_reads = list(digested)
        digested.clear()
        second = await _send_recv(ws, {"type": "list_pipelines"})

    assert len(first["pipelines"]) == len(second["pipelines"]) == REGISTRATIONS
    assert first_reads
    excluded = [extension / ".git", *worktrees]
    assert not [path for path in first_reads if any(path.is_relative_to(root) for root in excluded)]
    assert len(first_reads) == len(set(first_reads))
    assert digested == []


async def test_priming_never_overwrites_state_a_registration_finalized_while_it_waited(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
):
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    (workspace / ".artalized" / "pipelines" / "with-inputs.yaml").write_text(_INPUTS_PIPELINE)
    project_registry.register(name="demo", workspace_path=str(workspace))
    resolvable = registry.register(str(workspace), ".artalized/pipelines/with-inputs.yaml")
    unresolvable = registry.register(str(workspace), "reference:pipelines/ghost.yaml")
    gate = _slow_priming(monkeypatch)
    shared = (
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
    )
    server = _server_over(shared, tmp_path)
    await server.start(host="127.0.0.1", port=0)
    try:
        server._inputs_schema_cache[resolvable.id] = []
        server._inputs_schema_cache[unresolvable.id] = []
        gate.set()
        await asyncio.wait_for(server._priming_task, timeout=10)
    finally:
        gate.set()
        await server.stop()

    assert server._inputs_schema_cache[resolvable.id] == []
