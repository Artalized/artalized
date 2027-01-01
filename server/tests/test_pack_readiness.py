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

"""REQ-PLATFORM-075 AC 3: adding a pack reports each pipeline's startup readiness.

Installing a pack runs the engine's own startup validator over every pipeline it
ships and returns, per pipeline, whether it is ready and -- when it would be
refused -- each reason with its remedy. `packs.readiness` returns the same later,
so a client can show it after a reload.
"""

# ruff: noqa: F811

import json
import os
from pathlib import Path

from artalized_server.capabilities import (
    Capability,
    ScopeSource,
    Stability,
    required_capability,
    scope_sources,
    verb_stability,
)
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _add_project,
    _connect,
    _install_packs,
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

_FIXTURE_PATH = (
    Path(__file__).resolve().parents[2]
    / "server"
    / "artalized_server"
    / "wire_fixtures"
    / "pack_readiness_wire.json"
)

PACK = "reference"
UNKNOWN_MODEL = "no-such-tier"

_READY_PIPELINE = (
    "pipeline:\n"
    "  id: ready-one\n"
    "  pack: artalized/reference\n"
    "  description: A ready pipeline.\n"
    "  keywords: [ready]\n"
    "  nodes:\n"
    "    s:\n"
    "      type: script\n"
    "      script: echo hi\n"
)

_REFUSED_PIPELINE = (
    "pipeline:\n"
    "  id: refused-one\n"
    "  pack: artalized/reference\n"
    "  description: A refused pipeline.\n"
    "  keywords: [refused]\n"
    f"  model: {UNKNOWN_MODEL}\n"
    "  nodes:\n"
    "    s:\n"
    "      type: script\n"
    "      script: echo hi\n"
)


def _ship_one_ready_and_one_refused(deployer) -> None:
    deployer.pack_pipelines[PACK] = {
        "ready-one.yaml": _READY_PIPELINE,
        "refused-one.yaml": _REFUSED_PIPELINE,
    }


def _by_pipeline(entries: list[dict]) -> dict[str, dict]:
    return {entry["pipeline"]: entry for entry in entries}


def _assert_ready_and_refused(entries: list[dict]) -> None:
    by_pipeline = _by_pipeline(entries)
    assert set(by_pipeline) == {"ready-one", "refused-one"}
    assert by_pipeline["ready-one"] == {
        "pack": PACK,
        "pipeline": "ready-one",
        "ready": True,
        "issues": [],
    }
    refused = by_pipeline["refused-one"]
    assert refused["pack"] == PACK
    assert refused["ready"] is False
    assert refused["issues"], refused
    for issue in refused["issues"]:
        assert set(issue) == {"reason", "remedy"}
        assert issue["reason"].strip()
        assert issue["remedy"].strip()
    assert any(UNKNOWN_MODEL in issue["reason"] for issue in refused["issues"])


async def test_add_project_reports_readiness_per_pipeline(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_one_ready_and_one_refused(deployer)

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[PACK])

    assert added["type"] == "project_added", added
    _assert_ready_and_refused(added["pipeline_readiness"])


async def test_install_packs_reports_readiness_per_pipeline(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_one_ready_and_one_refused(deployer)

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        installed = await _install_packs(ws, added["id"], [PACK])

    assert installed["type"] == "packs_installed", installed
    _assert_ready_and_refused(installed["pipeline_readiness"])
    assert installed["pipeline_errors"] == []


async def test_an_unparseable_pipeline_is_reported_not_ready_without_failing_the_install(
    api, deployer, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines[PACK] = {
        "ready-one.yaml": _READY_PIPELINE,
        "garbage.yaml": "pipeline: [unclosed\n",
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[PACK])

    assert added["type"] == "project_added", added
    garbage = _by_pipeline(added["pipeline_readiness"])["garbage"]
    assert garbage["ready"] is False
    assert "cannot be read or parsed" in garbage["issues"][0]["reason"]
    assert garbage["issues"][0]["remedy"].strip()
    assert _by_pipeline(added["pipeline_readiness"])["ready-one"]["ready"] is True


async def test_a_refused_pipeline_is_still_registered_and_listed(api, deployer, tmp_path):
    """Readiness reports a refusal; it does not hide the pipeline from the project."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_one_ready_and_one_refused(deployer)

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[PACK])
        listed = await _send_recv(ws, {"type": "list_pipelines"})

    assert added["pipelines_registered"] == 2
    assert len(listed["pipelines"]) == 2


async def test_packs_readiness_returns_the_same_entries_as_install(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_one_ready_and_one_refused(deployer)

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[PACK])
        everything = await _send_recv(ws, {"type": "packs.readiness", "project_id": added["id"]})
        one_pack = await _send_recv(
            ws, {"type": "packs.readiness", "project_id": added["id"], "pack": PACK}
        )

    assert everything["type"] == "pack_readiness", everything
    assert everything["project_id"] == added["id"]
    assert one_pack["type"] == "pack_readiness", one_pack
    assert _by_pipeline(everything["pipeline_readiness"]) == _by_pipeline(
        added["pipeline_readiness"]
    )
    assert one_pack["pipeline_readiness"] == added["pipeline_readiness"]


async def test_packs_readiness_reflects_a_pack_fixed_after_install(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_one_ready_and_one_refused(deployer)

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[PACK])
        refused_file = workspace / ".artalized" / "packs" / PACK / "pipelines" / "refused-one.yaml"
        refused_file.write_text(_REFUSED_PIPELINE.replace(f"  model: {UNKNOWN_MODEL}\n", ""))
        reply = await _send_recv(ws, {"type": "packs.readiness", "project_id": added["id"]})

    assert all(entry["ready"] for entry in reply["pipeline_readiness"] if entry["pack"] == PACK)


async def test_packs_readiness_names_an_unknown_pack(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        reply = await _send_recv(
            ws, {"type": "packs.readiness", "project_id": added["id"], "pack": "no-such-pack"}
        )

    assert reply["type"] == "error"
    assert "no-such-pack" in reply["message"]
    assert reply["field"] == "pack"


async def test_packs_readiness_validates_the_project(api):
    async with await _connect(api) as ws:
        missing = await _send_recv(ws, {"type": "packs.readiness"})
        unknown = await _send_recv(ws, {"type": "packs.readiness", "project_id": "nope"})

    assert missing["type"] == "error"
    assert missing["field"] == "project_id"
    assert unknown["type"] == "error"
    assert "nope" in unknown["message"]


def test_packs_readiness_is_classified_like_list_installed_packs():
    assert required_capability("packs.readiness") is Capability.READ
    assert required_capability("packs.readiness") is required_capability("list_installed_packs")
    assert scope_sources("packs.readiness") == (ScopeSource.PROJECT_ID,)
    assert verb_stability("packs.readiness") is verb_stability("list_installed_packs")
    assert verb_stability("packs.readiness") is Stability.PUBLIC


async def test_pack_readiness_ui_fixture_matches_real_wire(api, deployer, tmp_path):
    """The Flutter Packs-screen MockServer fixture is the server's own replies.

    `packs_installed` (the `install_packs` reply) and `pack_readiness` for one
    ready and one refused pipeline. Set REGENERATE_UI_FIXTURES=1 to rewrite
    `server/artalized_server/wire_fixtures/pack_readiness_wire.json`; the default run
    fails when the checked-in fixture has drifted from the wire.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_one_ready_and_one_refused(deployer)

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        installed = await _install_packs(ws, added["id"], [PACK])
        readiness = await _send_recv(
            ws, {"type": "packs.readiness", "project_id": added["id"], "pack": PACK}
        )

    # Registration mints a random project id; the fixture pins a stable stand-in.
    text = json.dumps({"packs_installed": installed, "pack_readiness": readiness})
    captured = json.loads(text.replace(added["id"], "project-readiness-1"))
    rendered = json.dumps(captured, indent=2) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        _FIXTURE_PATH.write_text(rendered)
    assert json.loads(_FIXTURE_PATH.read_text()) == captured
