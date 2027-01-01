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

"""A key change reconciles a generated pack's registrations and never starts a run."""

# ruff: noqa: F811

import asyncio
import json
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.generated_pack_runs import GeneratedPackRunError, generated_packs_run_scope
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _add_project,
    _connect,
    _send_recv,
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
    listed_packs,
    seed_generating_workspace,
)

pytestmark = pytest.mark.usefixtures("platform_packs")


@pytest.fixture(autouse=True)
def platform_packs(tmp_path, monkeypatch):
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))


def _set_pipelines(workspace: Path, names: list[str]) -> None:
    (workspace / DECLARED_INPUT).write_text(json.dumps({"pipelines": names}))


def _config(name: str) -> str:
    return f"{GENERATED_NAME}:pipelines/{name}.yaml"


async def _registered(ws) -> dict[str, str]:
    reply = await _send_recv(ws, {"type": "list_pipelines"})
    assert reply["type"] == "pipelines_list", reply
    return {
        entry["pipeline_config"]: entry["id"]
        for entry in reply["pipelines"]
        if entry["pipeline_config"].startswith(f"{GENERATED_NAME}:")
    }


def _run_count(store) -> int:
    return store._require_open().execute("SELECT COUNT(*) FROM runs").fetchone()[0]


async def test_the_pipelines_are_registered_before_any_run(api, store, tmp_path):
    workspace = seed_generating_workspace(tmp_path)

    async with await _connect(api) as ws:
        await _add_project(ws, "P", workspace, packs=[])
        registered = await _registered(ws)
        packs = await listed_packs(ws, workspace)

    assert set(registered) == {_config("hello")}
    assert packs[GENERATED_NAME]["pipelines_registered"] == 1
    assert packs[GENERATED_NAME]["state"] == "installed"
    assert _run_count(store) == 0


async def test_a_changed_input_adds_and_retires_pipelines_without_starting_a_run(
    api, store, run_monitor, tmp_path
):
    workspace = seed_generating_workspace(tmp_path)
    unregistered: list[str] = []
    api._on_unregister_schedule = unregistered.append

    async with await _connect(api) as ws:
        await _add_project(ws, "P", workspace, packs=[])
        before = await _registered(ws)
        _set_pipelines(workspace, ["hello", "farewell"])
        await listed_packs(ws, workspace)
        after_add = await _registered(ws)
        _set_pipelines(workspace, ["farewell"])
        await listed_packs(ws, workspace)
        after_remove = await _registered(ws)

    assert set(after_add) == {_config("hello"), _config("farewell")}
    assert after_add[_config("hello")] == before[_config("hello")]
    assert run_monitor.latest_snapshot_for_pipeline(after_add[_config("farewell")]) is not None
    assert set(after_remove) == {_config("farewell")}
    assert after_remove[_config("farewell")] == after_add[_config("farewell")]
    assert unregistered[-1] == after_add[_config("hello")]
    assert _run_count(store) == 0


async def test_an_unchanged_key_reconciles_nothing_again(api, tmp_path, monkeypatch):
    workspace = seed_generating_workspace(tmp_path)
    reconciled: list[list[str]] = []
    original = api._reconcile_pack_pipelines

    async def spy(workspace_path, pack_names, **keywords):
        reconciled.append(list(pack_names))
        return await original(workspace_path, pack_names, **keywords)

    async with await _connect(api) as ws:
        await _add_project(ws, "P", workspace, packs=[])
        monkeypatch.setattr(api, "_reconcile_pack_pipelines", spy)
        await listed_packs(ws, workspace)
        await listed_packs(ws, workspace)

    assert reconciled == []


async def test_a_start_does_not_wait_for_a_changed_generated_pack(api, tmp_path, monkeypatch):
    workspace = seed_generating_workspace(tmp_path)
    async with await _connect(api) as ws:
        await _add_project(ws, "P", workspace, packs=[])
    await api.stop()
    _set_pipelines(workspace, ["hello", "farewell"])
    may_finish = asyncio.Event()
    original = api._reconcile_pack_pipelines

    async def held(workspace_path, pack_names, **keywords):
        if GENERATED_NAME in pack_names:
            await may_finish.wait()
        return await original(workspace_path, pack_names, **keywords)

    monkeypatch.setattr(api, "_reconcile_pack_pipelines", held)
    async with asyncio.timeout(30):
        await api.start(host="127.0.0.1", port=0)

    async with await _connect(api) as ws:
        during = await _registered(ws)
        may_finish.set()
        await api._generated_pack_task
        after = await _registered(ws)

    assert set(during) == {_config("hello")}
    assert set(after) == {_config("hello"), _config("farewell")}


async def test_concurrent_reconciles_of_one_workspace_register_a_changed_pack_once(
    api, tmp_path, monkeypatch
):
    workspace = seed_generating_workspace(tmp_path)
    reconciled: list[list[str]] = []
    original = api._reconcile_pack_pipelines

    async def spy(workspace_path, pack_names, **keywords):
        reconciled.append(list(pack_names))
        return await original(workspace_path, pack_names, **keywords)

    async with await _connect(api) as ws:
        await _add_project(ws, "P", workspace, packs=[])
        _set_pipelines(workspace, ["hello", "farewell"])
        monkeypatch.setattr(api, "_reconcile_pack_pipelines", spy)
        await asyncio.gather(
            api._reconcile_generated_packs(str(workspace)),
            api._reconcile_generated_packs(str(workspace)),
        )
        records = api._registry.list_by_workspace(str(workspace))

    assert reconciled == [[GENERATED_NAME]]
    assert [r.pipeline_config for r in records].count(_config("farewell")) == 1


async def test_a_later_run_of_the_failing_pack_is_refused_with_the_listed_reason(api, tmp_path):
    workspace = seed_generating_workspace(tmp_path)
    (workspace / DECLARED_INPUT).write_text("{ not json")
    parent = workspace / "parent.yaml"
    parent.write_text(
        yaml.dump(
            {
                "pipeline": {
                    "id": "parent",
                    "nodes": {"call": {"type": "pipeline", "pipeline": f"{GENERATED_NAME}:hello"}},
                }
            }
        )
    )

    async with await _connect(api) as ws:
        await _add_project(ws, "P", workspace, packs=[])
        listed_reason = (await listed_packs(ws, workspace))[GENERATED_NAME]["generation_error"]

    with pytest.raises(GeneratedPackRunError) as refusal:
        with generated_packs_run_scope(workspace, parent, None, "run-1"):
            pass
    assert listed_reason
    assert str(refusal.value) == listed_reason
