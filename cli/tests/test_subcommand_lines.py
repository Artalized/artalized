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

"""Coverage for ``artalized lines`` (REQ-PLATFORM-059 AC-006)."""

import argparse
import io
import json
from pathlib import Path

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_RUNTIME
from artalized_cli.commands import lines as lines_command
from artalized_cli.config import Config
from tests.fakes import FakeServerClient

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"


def _line(line_id: str, state: str, last_activity: str, **extra) -> dict:
    return {
        "line_id": line_id,
        "key": line_id.split(":", 1)[1] if not line_id.startswith("run:") else None,
        "current_stage": extra.pop("current_stage", None),
        "state": state,
        "idle_since": extra.pop("idle_since", None),
        "last_activity": last_activity,
        "worktree": extra.pop("worktree", None),
        "runs": extra.pop("runs", [{"run_id": "r"}]),
        "edges": [],
    }


_LINES = {
    "type": "lines_list",
    "project_id": _PROJECT_ID,
    "lines": [
        _line("p:running", "running", "2026-10-09T10:00:00+00:00", current_stage="build"),
        _line("p:failed", "failed", "2026-10-09T11:00:00+00:00"),
        _line("p:done", "done", "2026-10-09T09:00:00+00:00"),
        _line(
            "p:idle-new",
            "idle",
            "2026-10-09T08:00:00+00:00",
            idle_since="2026-10-09T08:00:00+00:00",
        ),
        _line(
            "p:idle-old",
            "idle",
            "2026-10-08T08:00:00+00:00",
            idle_since="2026-10-08T08:00:00+00:00",
        ),
        _line("p:waiting", "waiting_on_human", "2026-10-01T00:00:00+00:00"),
        _line("run:abcdef1234567890", "running", "2026-10-09T12:00:00+00:00"),
    ],
}


def _parse(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _client(response: dict, projects: bool = True) -> FakeServerClient:
    return FakeServerClient(
        {
            "lines.list": lambda _msg: response,
            "list_projects": lambda _msg: {
                "type": "projects_list",
                "projects": (
                    [
                        {
                            "id": _PROJECT_ID,
                            "name": "project",
                            "workspace_path": str(_WORKSPACE.resolve()),
                        }
                    ]
                    if projects
                    else []
                ),
            },
        }
    )


def _invoke(argv: list[str], client: FakeServerClient) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    code = lines_command.run(
        _parse(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def test_sends_exactly_the_public_query() -> None:
    client = _client(_LINES)

    _invoke(["lines"], client)

    assert {"type": "lines.list", "project_id": _PROJECT_ID} in client.sent_requests


def test_ordering_waiting_then_idle_longest_then_recent() -> None:
    ordered = [line["line_id"] for line in lines_command.order_lines(_LINES["lines"])]

    assert ordered == [
        "p:waiting",
        "p:idle-old",
        "p:idle-new",
        "run:abcdef1234567890",
        "p:failed",
        "p:running",
        "p:done",
    ]


def test_rows_render_in_order_with_single_run_label() -> None:
    code, out, _err = _invoke(["lines"], _client(_LINES))

    rows = out.strip().splitlines()
    assert code == EXIT_OK
    assert rows[0].startswith("waiting")
    assert "idle since 2026-10-08T08:00:00+00:00" in rows[1]
    assert rows[3].startswith("run:abcdef12")
    assert "build" in rows[5]


def test_empty_state_line() -> None:
    empty = {"type": "lines_list", "project_id": _PROJECT_ID, "lines": []}

    code, out, _err = _invoke(["lines"], _client(empty))

    assert code == EXIT_OK
    assert out == "No lines of work in this project.\n"


def test_json_prints_server_message_verbatim() -> None:
    code, out, _err = _invoke(["lines", "--json"], _client(_LINES))

    assert code == EXIT_OK
    assert json.loads(out) == _LINES


def test_server_error_maps_to_runtime_exit() -> None:
    error = {"type": "error", "code": "not_authorized", "message": "nope"}

    code, _out, err = _invoke(["lines"], _client(error))

    assert code == EXIT_RUNTIME
    assert "nope" in err


def test_unregistered_workspace_is_an_input_error() -> None:
    code, _out, err = _invoke(["lines"], _client(_LINES, projects=False))

    assert code == EXIT_INPUT
    assert "no_project" in err
