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

"""``artalized runs status`` shows a recovered node run's watchdog patch integration (REQ-PIPELINE-123 AC-006).

The ``integration`` object shape is the wire shape documented in
``doc/server-websocket-api.md`` ("Node run integration").
"""

import json

from artalized_cli.commands import EXIT_OK
from artalized_cli.commands.runs import _integration_line
from tests.fakes import FakeServerClient
from tests.test_subcommand_runs import _RUN_ID, _invoke, _projects_handler

_PIPELINE = "reference:example-watchdog-integrate"
_INTEGRATION_RUN_ID = "11111111-2222-3333-4444-555555555555"
_FINDING_PATH = "/workspace/.artalized/findings/deploy.json"


def _integration(**overrides: object) -> dict:
    base = {
        "status": "started",
        "pipeline": _PIPELINE,
        "integration_run_id": _INTEGRATION_RUN_ID,
        "reason": None,
        "finding_path": _FINDING_PATH,
    }
    return {**base, **overrides}


def _client(integration: dict | None) -> FakeServerClient:
    return FakeServerClient(
        {
            **_projects_handler(),
            "runs.get": lambda _msg: {
                "type": "run",
                "run": {
                    "id": _RUN_ID,
                    "status": "completed",
                    "node_runs": [
                        {
                            "node_id": "deploy",
                            "node_name": "deploy",
                            "status": "completed",
                            "integration": integration,
                        },
                        {"node_id": "after", "node_name": "after", "status": "completed"},
                    ],
                },
            },
        }
    )


class TestIntegrationLine:
    def test_started_names_the_run_and_pipeline(self) -> None:
        assert _integration_line(_integration()) == (
            f"integration: started run {_INTEGRATION_RUN_ID} ({_PIPELINE})"
        )

    def test_starting_names_the_pipeline(self) -> None:
        line = _integration_line(_integration(status="starting", integration_run_id=None))

        assert line == f"integration: starting ({_PIPELINE})"

    def test_not_started_carries_the_reason(self) -> None:
        line = _integration_line(
            _integration(
                status="not_started",
                integration_run_id=None,
                reason="the watchdog_integration setting is off",
            )
        )

        assert line == (
            f"integration: not started ({_PIPELINE}) - the watchdog_integration setting is off"
        )

    def test_not_started_without_a_reason_has_no_dangling_separator(self) -> None:
        line = _integration_line(_integration(status="not_started", reason=None))

        assert line == f"integration: not started ({_PIPELINE})"

    def test_no_integration_prints_nothing(self) -> None:
        assert _integration_line(None) is None
        assert _integration_line("not-a-dict") is None  # type: ignore[arg-type]


class TestRunsStatusIntegrationLine:
    def test_started_line_is_indented_beneath_its_node(self) -> None:
        rc, out, _err = _invoke(["runs", "status", _RUN_ID], _client(_integration()))

        assert rc == EXIT_OK
        assert (
            f"  deploy: completed\n    integration: started run {_INTEGRATION_RUN_ID} "
            f"({_PIPELINE})\n  after: completed" in out
        )

    def test_not_started_line_gives_the_reason(self) -> None:
        integration = _integration(
            status="not_started", integration_run_id=None, reason="the finding is gone"
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], _client(integration))

        assert f"    integration: not started ({_PIPELINE}) - the finding is gone" in out

    def test_starting_line(self) -> None:
        integration = _integration(status="starting", integration_run_id=None)

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], _client(integration))

        assert f"    integration: starting ({_PIPELINE})" in out

    def test_a_null_integration_prints_no_line(self) -> None:
        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], _client(None))

        assert "integration" not in out

    def test_json_mode_includes_the_object_unchanged(self) -> None:
        integration = _integration()

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], _client(integration))

        assert json.loads(out)["node_runs"][0]["integration"] == integration
