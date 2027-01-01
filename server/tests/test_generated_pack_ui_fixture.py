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

"""The Flutter Packs-screen fixture for generated packs is the server's own wire payload.

REQ-PLATFORM-077 AC 8: the UI integration test loads `packs_generated_wire.json`, whose frames are
the real `installed_packs_list` replies for a workspace with a healthy generator and one whose
generator input is broken. Set REGENERATE_UI_FIXTURES=1 to rewrite the fixture; the default run
fails when the checked-in fixture has drifted from the wire.
"""

# ruff: noqa: F811

import json
import os
from pathlib import Path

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
from tests.test_generated_pack_provenance import (  # noqa: F401  (autouse fixture)
    DECLARED_INPUT,
    GENERATED_NAME,
    platform_packs,
    seed_generating_workspace,
)

_FIXTURE_PATH = (
    Path(__file__).resolve().parents[2]
    / "server"
    / "artalized_server"
    / "wire_fixtures"
    / "packs_generated_wire.json"
)


_FIXED_GENERATION_KEY = "0" * 32
_FIXED_RELEASE_FIELDS = {"version": "0.1.0", "supported_artalized_version": ">=0.1.0, <0.2.0"}


def _machine_independent(entry: dict) -> dict:
    """Replace what differs between checkouts and commits, keeping the shape a client reads.

    The generator's traceback carries paths and line numbers; its error keeps its fixed prefix
    and the failure line, which is what a user reads. The generation key hashes the generating
    extension's files, so it changes whenever a file of the reference pack does. The version and its
    range follow the platform's, so they change with every release.
    """
    for field, fixed_value in _FIXED_RELEASE_FIELDS.items():
        if entry.get(field) is not None:
            entry = {**entry, field: fixed_value}
    if entry["generation_key"] is not None:
        entry = {**entry, "generation_key": _FIXED_GENERATION_KEY}
    error = entry["generation_error"]
    if error is not None:
        prefix = error.split("':", 1)[0] + "':"
        entry = {
            **entry,
            "generation_error": f"{prefix} <traceback elided>\n{error.splitlines()[-1]}",
        }
    return entry


async def _capture_wire(api, tmp_path: Path) -> dict:
    """The `installed_packs_list` reply of a healthy and of a failing generating workspace.

    Only the generated entries are kept: the first-party entries carry platform-wide counts that
    change whenever any shipped pack does, which would make the drift check fail for unrelated work.
    """
    healthy_root = tmp_path / "healthy"
    failing_root = tmp_path / "failing"
    healthy = seed_generating_workspace(healthy_root)
    failing = seed_generating_workspace(failing_root)
    (failing / DECLARED_INPUT).write_text("{ not json")

    captured = {}
    async with await _connect(api) as ws:
        for label, workspace in (("healthy", healthy), ("failing", failing)):
            await _add_project(ws, label, workspace, packs=[])
            reply = await _send_recv(
                ws, {"type": "list_installed_packs", "workspace": str(workspace)}
            )
            reply["packs"] = [
                _machine_independent(pack)
                for pack in reply["packs"]
                if pack["provenance"] == "generated"
            ]
            captured[f"packs_{label}"] = reply
    return captured


def _entry_field_sets(wire: dict) -> dict[str, set[str]]:
    return {
        f"{frame}/{entry['name']}": set(entry)
        for frame, reply in wire.items()
        for entry in reply["packs"]
    }


async def test_generated_packs_ui_fixture_matches_real_wire(api, tmp_path):
    captured = await _capture_wire(api, tmp_path)
    rendered = json.dumps(captured, indent=2) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        _FIXTURE_PATH.write_text(rendered)

    assert json.loads(_FIXTURE_PATH.read_text()) == captured


async def test_generated_packs_ui_fixture_entries_carry_the_live_field_set(api, tmp_path):
    live = _entry_field_sets(await _capture_wire(api, tmp_path))
    fixture = _entry_field_sets(json.loads(_FIXTURE_PATH.read_text()))

    assert fixture == live
    assert {"provenance", "generated_by", "generation_key", "generation_error"} <= fixture[
        f"packs_healthy/{GENERATED_NAME}"
    ]
