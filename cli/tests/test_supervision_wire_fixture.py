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

"""The CLI against the real server's supervision wire shapes (REQ-CLI-035).

`server/artalized_server/wire_fixtures/supervision_wire.json` is rendered from the server's own
`runs.get`, `hitl.get`, `hitl.history` and `incidents.list` replies by
`server/tests/test_api.py::test_supervision_wire_fixture_matches_real_wire`. Feeding it to the
CLI proves the pass-through reads the shape the server sends, not a shape the tests invented.
"""

import json
from pathlib import Path

from artalized_cli.commands import EXIT_OK
from tests.fakes import FakeServerClient
from tests.test_subcommand_runs_supervision import _handlers, _invoke

_FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "server"
    / "artalized_server"
    / "wire_fixtures"
    / "supervision_wire.json"
)
_WIRE = json.loads(_FIXTURE.read_text(encoding="utf-8"))


def test_the_fixture_carries_every_supervision_field_the_api_documents() -> None:
    run = _WIRE["runs_get"]["run"]
    chunk = _WIRE["hitl_get_chunk"]
    turns = _WIRE["hitl_history"]["turns"]
    incident = _WIRE["incidents_list"]["incidents"][0]

    assert set(run["watchdog"]) == {"enabled", "active", "inactive_reason"}
    assert all("last_output_at" in node_run for node_run in run["node_runs"])
    assert {"created_at", "reprompt"} <= set(chunk)
    assert all({"created_at", "reprompt"} <= set(turn) for turn in turns)
    assert "budget_consumed" in incident


def test_runs_status_gate_passes_the_real_server_created_at_and_reprompt_through() -> None:
    run = _WIRE["runs_get"]["run"]
    chunk = _WIRE["hitl_get_chunk"]
    client = FakeServerClient(
        _handlers(run, **{"hitl.get": lambda _msg: chunk}),
    )

    code, out, _err = _invoke(["runs", "status", run["id"], "--json"], client)

    assert code == EXIT_OK
    gate = json.loads(out)["gates"][0]
    assert gate["created_at"] == chunk["created_at"]
    assert gate["reprompt"] is True
