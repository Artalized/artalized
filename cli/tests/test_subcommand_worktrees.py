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

"""Coverage for ``artalized worktrees`` (REQ-PLATFORM-058 AC-005)."""

import argparse
import io
import json
from pathlib import Path

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_RUNTIME
from artalized_cli.commands import worktrees as worktrees_command
from artalized_cli.config import Config
from tests.fakes import FakeServerClient

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"

_HELD = {
    "type": "worktrees_list",
    "project_id": _PROJECT_ID,
    "worktrees": [
        {
            "worktree_path": "/workspace/project/.worktrees/a",
            "run_id": "run-1",
            "pipeline_id": "pipe-1",
            "pipeline_name": "review-gate",
            "acquired_at": "2026-10-09T10:00:00+00:00",
        }
    ],
}


def _parse(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _client(worktrees_response: dict, projects: bool = True) -> FakeServerClient:
    script = {"worktrees.list": lambda _msg: worktrees_response}
    script["list_projects"] = lambda _msg: {
        "type": "projects_list",
        "projects": (
            [{"id": _PROJECT_ID, "name": "project", "workspace_path": str(_WORKSPACE.resolve())}]
            if projects
            else []
        ),
    }
    return FakeServerClient(script)


def _invoke(argv: list[str], client: FakeServerClient) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    code = worktrees_command.run(
        _parse(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def test_sends_exactly_the_public_query() -> None:
    client = _client(_HELD)

    _invoke(["worktrees"], client)

    assert {"type": "worktrees.list", "project_id": _PROJECT_ID} in client.sent_requests


def test_held_rows_are_rendered() -> None:
    code, out, _err = _invoke(["worktrees"], _client(_HELD))

    assert code == EXIT_OK
    assert out.strip() == (
        "/workspace/project/.worktrees/a  run-1  review-gate  2026-10-09T10:00:00+00:00"
    )


def test_empty_state_line() -> None:
    empty = {"type": "worktrees_list", "project_id": _PROJECT_ID, "worktrees": []}

    code, out, _err = _invoke(["worktrees"], _client(empty))

    assert code == EXIT_OK
    assert out == "No worktree is held by an Artalized run.\n"


def test_json_prints_server_message_verbatim() -> None:
    code, out, _err = _invoke(["worktrees", "--json"], _client(_HELD))

    assert code == EXIT_OK
    assert json.loads(out) == _HELD


def test_server_error_maps_to_runtime_exit() -> None:
    error = {"type": "error", "code": "not_authorized", "message": "nope"}

    code, _out, err = _invoke(["worktrees"], _client(error))

    assert code == EXIT_RUNTIME
    assert "nope" in err


def test_unregistered_workspace_is_an_input_error() -> None:
    code, _out, err = _invoke(["worktrees"], _client(_HELD, projects=False))

    assert code == EXIT_INPUT
    assert "no_project" in err
