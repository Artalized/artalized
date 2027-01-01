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

"""The Flutter Packs-sections fixture is the server's own wire payload.

REQ-UI-123 AC 6: the UI integration test loads `packs_sections_wire.json`, whose frames are the real
`installed_packs_list`, `available_packs_list` and `pack_removed` replies for a workspace holding a
registered platform pack, an unregistered platform pack and a registered third-party pack. Set
REGENERATE_UI_FIXTURES=1 to rewrite the fixture; the default run fails when the checked-in fixture
has drifted from the wire.
"""

# ruff: noqa: F811

import json
import os
from pathlib import Path

from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.wire_fixtures import WIRE_FIXTURE_DIR
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _add_project,
    _connect,
    _pack_config,
    _pack_pipeline_yaml,
    _remove_pack,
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

_FIXTURE_PATH = WIRE_FIXTURE_DIR / "packs_sections_wire.json"

REGISTERED_PLATFORM_PACK = "alpha-pack"
UNREGISTERED_PLATFORM_PACK = "beta-pack"
THIRD_PARTY_PACK = "gamma-pack"


def _write_pack(packs_dir: Path, name: str, description: str, pipeline_file: str) -> None:
    pack_root = packs_dir / name
    (pack_root / "pipelines").mkdir(parents=True)
    (pack_root / "manifest.json").write_text(
        json.dumps({"name": name, "version": "0.1.0", "description": description})
    )
    (pack_root / "pipelines" / pipeline_file).write_text(
        _pack_pipeline_yaml(Path(pipeline_file).stem, f"artalized/{name}")
    )


async def _register(ws, workspace: Path, pack: str, pipeline_file: str) -> None:
    reply = await _send_recv(
        ws,
        {
            "type": "register_pipeline",
            "workspace": str(workspace),
            "pipeline_config": _pack_config(pack, pipeline_file),
        },
    )
    assert reply["type"] == "pipeline_registered", reply


async def _capture_wire(api, tmp_path: Path, monkeypatch) -> dict:
    """Replies of a workspace before and after removing a platform and a third-party pack."""
    platform_packs = tmp_path / "packs"
    _write_pack(platform_packs, REGISTERED_PLATFORM_PACK, "First platform pack.", "a.yaml")
    _write_pack(platform_packs, UNREGISTERED_PLATFORM_PACK, "Second platform pack.", "b.yaml")
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(platform_packs))

    workspace = tmp_path / "workspace"
    _write_pack(
        workspace / ".artalized" / "packs-fetched",
        THIRD_PARTY_PACK,
        "Installed from a third-party origin.",
        "g.yaml",
    )

    captured = {}
    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        await _register(ws, workspace, REGISTERED_PLATFORM_PACK, "a.yaml")
        await _register(ws, workspace, THIRD_PARTY_PACK, "g.yaml")

        async def installed() -> dict:
            return await _send_recv(
                ws, {"type": "list_installed_packs", "workspace": str(workspace)}
            )

        captured["installed_packs_list"] = await installed()
        captured["available_packs_list"] = await _send_recv(ws, {"type": "list_available_packs"})
        captured["pack_removed_platform"] = await _remove_pack(
            ws, added["id"], REGISTERED_PLATFORM_PACK
        )
        captured["installed_packs_list_after_platform_removal"] = await installed()
        captured["pack_removed_third_party"] = await _remove_pack(ws, added["id"], THIRD_PARTY_PACK)
        captured["installed_packs_list_after_removal"] = await installed()
    return _project_id_independent(captured)


def _project_id_independent(captured: dict) -> dict:
    """The project id differs on every run and says nothing about the wire shape."""
    for frame in ("pack_removed_platform", "pack_removed_third_party"):
        captured[frame] = {**captured[frame], "project_id": "<project-id>"}
    return captured


def _entry_field_sets(wire: dict) -> dict[str, set[str]]:
    return {
        f"{frame}/{entry['name']}": set(entry)
        for frame, reply in wire.items()
        if "packs" in reply
        for entry in reply["packs"]
    }


async def test_packs_sections_ui_fixture_matches_real_wire(api, tmp_path, monkeypatch):
    captured = await _capture_wire(api, tmp_path, monkeypatch)
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        _FIXTURE_PATH.write_text(json.dumps(captured, indent=2) + "\n")

    assert json.loads(_FIXTURE_PATH.read_text()) == captured


async def test_packs_sections_ui_fixture_entries_carry_the_live_field_set(
    api, tmp_path, monkeypatch
):
    live = _entry_field_sets(await _capture_wire(api, tmp_path, monkeypatch))
    fixture = _entry_field_sets(json.loads(_FIXTURE_PATH.read_text()))

    assert fixture == live
    assert {"description", "state", "pipelines_shipped", "pipelines_registered"} <= fixture[
        f"installed_packs_list/{REGISTERED_PLATFORM_PACK}"
    ]


async def test_packs_sections_fixture_covers_each_section_and_removal_outcome(
    api, tmp_path, monkeypatch
):
    wire = await _capture_wire(api, tmp_path, monkeypatch)

    states = {entry["name"]: entry["state"] for entry in wire["installed_packs_list"]["packs"]}
    assert states[REGISTERED_PLATFORM_PACK] == "installed"
    assert states[THIRD_PARTY_PACK] == "installed"
    assert states[UNREGISTERED_PLATFORM_PACK] == "unregistered"
    after = {
        entry["name"]: entry["state"]
        for entry in wire["installed_packs_list_after_removal"]["packs"]
    }
    assert after[REGISTERED_PLATFORM_PACK] == "unregistered"
    assert THIRD_PARTY_PACK not in after
    assert wire["pack_removed_platform"]["type"] == "pack_removed"
    assert wire["pack_removed_third_party"]["type"] == "pack_removed"
