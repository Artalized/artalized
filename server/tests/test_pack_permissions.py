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
# The `env` fixture is imported by name and taken as a parameter.

"""A pack from others is usable once the owner allowed everything it asks for."""

import json

import pytest
import yaml

from artalized_server.capabilities import PackSandboxCapability
from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    _connect,
    _make_workspace,
    _register,
    _request,
    env,
)

_NODES = {
    "push": {"type": "script", "script": "true", "capabilities": {"credentials": ["GH_TOKEN"]}}
}


@pytest.fixture
def pack_run(env):  # noqa: F811
    """A project with the pack `theirs` from others, and the record of its one pipeline."""
    workspace = _make_workspace(env)
    project, _ = _register(env, workspace)
    pack = workspace / ".artalized" / "packs-fetched" / "theirs"
    (pack / "pipelines").mkdir(parents=True)
    (pack / "manifest.json").write_text(json.dumps({"name": "theirs", "version": "1.0.0"}))
    (pack / "pipelines" / "push.yaml").write_text(
        yaml.dump({"pipeline": {"id": "push", "nodes": _NODES}})
    )
    record = env.registry.register(str(workspace), "theirs:pipelines/push.yaml")
    return workspace, project, record


async def _send(env, message: dict) -> dict:  # noqa: F811
    async with await _connect(env.api) as ws:
        return await _request(ws, message)


async def test_a_start_is_refused_before_a_run_exists_until_the_owner_allows_it(env, pack_run):  # noqa: F811
    _, _, record = pack_run
    trigger = {"type": "trigger_pipeline", "pipeline_id": record.id}

    refused = await _send(env, trigger)

    assert refused["code"] == "pack_permissions_missing"
    assert refused["pack"] == "theirs"
    assert refused["capabilities"] == ["github_session"]
    assert refused["may_allow"] is True
    assert "artalized pack grant --capability github_session --pack theirs" in refused["message"]
    assert env.started == []

    env.store.grant_pack_capability("theirs", PackSandboxCapability.GITHUB_SESSION)

    assert (await _send(env, trigger))["type"] == "pipeline_triggered"


async def test_another_user_is_told_that_only_the_owner_can_allow_it(env, pack_run, monkeypatch):  # noqa: F811
    monkeypatch.setattr(env.api, "_is_owner_person", lambda *_: False)
    refused = await _send(env, {"type": "trigger_pipeline", "pipeline_id": pack_run[2].id})

    assert refused["may_allow"] is False
    assert "only the owner" in refused["message"]
    assert "pack grant" not in refused["message"]


async def test_a_schedule_is_refused_too(env, pack_run):  # noqa: F811
    refusal = await env.api.run_start_refusal(pack_run[2])

    assert refusal is not None and "theirs" in refusal


async def test_the_installed_pack_reports_what_it_still_needs(env, pack_run):  # noqa: F811
    listing = {"type": "list_installed_packs", "workspace": str(pack_run[0])}

    packs = {entry["name"]: entry for entry in (await _send(env, listing))["packs"]}

    assert packs["theirs"]["permissions"] == [{"capability": "github_session", "granted": False}]
    assert packs["theirs"]["usable"] is False
