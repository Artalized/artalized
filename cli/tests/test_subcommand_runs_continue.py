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

"""``artalized runs continue <run-id>`` (REQ-PIPELINE-134 AC-009).

The fake server answers with the wire shape the real `runs.continue` handler sends
(`runs.continue_ok` with the plan and the workspace differences, or an `error` frame
with a documented code).
"""

import argparse
import io
import json
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_RUNTIME
from artalized_cli.commands import runs as runs_command
from artalized_cli.commands.runs_continue import CONTINUE_REQUEST_TIMEOUT_SECONDS
from artalized_cli.config import Config
from tests.fakes import FakeServerClient

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_SOURCE_RUN_ID = "run-77"
_CONTINUATION_RUN_ID = "run-78"

_PLAN = [
    {"node_id": "first", "decision": "reuse", "reason": None, "source_node_run_id": "nr-1"},
    {"node_id": "second", "decision": "rerun", "reason": "failed", "source_node_run_id": None},
    {
        "node_id": "third",
        "decision": "rerun",
        "reason": "upstream_rerun",
        "source_node_run_id": None,
    },
]


def _ok(message: dict, **overrides: object) -> dict:
    frame = {
        "type": "runs.continue_ok",
        "source_run_id": message["run_id"],
        "continuation_run_id": _CONTINUATION_RUN_ID,
        "plan": _PLAN,
        "workspace_differences": [],
        "dry_run": bool(message.get("dry_run")),
        "reused_existing": False,
    }
    if frame["dry_run"]:
        frame["continuation_run_id"] = None
    frame.update(overrides)
    return frame


def _handlers(**overrides) -> dict:
    handlers = {
        "list_projects": lambda _msg: {
            "type": "projects_list",
            "projects": [
                {
                    "id": _PROJECT_ID,
                    "name": "project",
                    "workspace_path": str(_WORKSPACE.resolve()),
                }
            ],
        },
        "runs.continue": _ok,
        "runs.subscribe": lambda msg: {
            "type": "runs_subscribed",
            "scope": msg.get("scope"),
            "scope_id": msg.get("scope_id"),
        },
    }
    handlers.update(overrides)
    return handlers


def _terminal(status: str = "completed") -> dict:
    return {"type": "run_state_changed", "run_id": _CONTINUATION_RUN_ID, "status": status}


def _invoke(argv: list[str], client: FakeServerClient) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    code = runs_command.run(
        build_arg_parser().parse_args(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
        signal_installer=lambda _event: lambda: None,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _sent(client: FakeServerClient, message_type: str) -> list[dict]:
    return [request for request in client.sent_requests if request["type"] == message_type]


def _parse(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


class TestFlags:
    def test_the_defaults_attach_and_name_no_options(self) -> None:
        args = _parse(["runs", "continue", _SOURCE_RUN_ID])

        assert args.action == "continue"
        assert args.run_id == _SOURCE_RUN_ID
        assert (args.dry_run, args.accept_workspace_changes, args.detach, args.json) == (
            False,
            False,
            False,
            False,
        )
        assert args.rerun == []

    def test_every_flag_is_parsed_and_rerun_repeats(self) -> None:
        args = _parse(
            [
                "runs",
                "continue",
                _SOURCE_RUN_ID,
                "--dry-run",
                "--rerun",
                "build",
                "--rerun",
                "deploy",
                "--accept-workspace-changes",
                "--detach",
                "--json",
            ]
        )

        assert args.dry_run is True
        assert args.rerun == ["build", "deploy"]
        assert args.accept_workspace_changes is True
        assert args.detach is True
        assert args.json is True


class TestContinue:
    def test_it_sends_the_request_prints_the_plan_and_attaches_to_the_continuation(self) -> None:
        client = FakeServerClient(_handlers(), pushed_events=[_terminal("completed")])

        code, out, _err = _invoke(["runs", "continue", _SOURCE_RUN_ID, "--rerun", "second"], client)

        assert code == EXIT_OK
        sent = _sent(client, "runs.continue")
        assert sent == [
            {
                "type": "runs.continue",
                "project_id": _PROJECT_ID,
                "run_id": _SOURCE_RUN_ID,
                "rerun": ["second"],
                "dry_run": False,
                "accept_workspace_changes": False,
            }
        ]
        assert "first" in out and "reuse" in out
        assert "second" in out and "rerun" in out and "failed" in out
        assert "upstream_rerun" in out
        assert f"continuation {_CONTINUATION_RUN_ID} of {_SOURCE_RUN_ID}" in out
        assert f"run {_CONTINUATION_RUN_ID} completed" in out
        assert _sent(client, "runs.subscribe") == [
            {"type": "runs.subscribe", "scope": "run", "scope_id": _CONTINUATION_RUN_ID}
        ]

    def test_the_exit_code_of_the_continuation_is_the_attached_exit_code(self) -> None:
        client = FakeServerClient(
            _handlers(), pushed_events=[{**_terminal("failed"), "failure_reason": "boom"}]
        )

        code, out, _err = _invoke(["runs", "continue", _SOURCE_RUN_ID], client)

        assert code == EXIT_RUNTIME
        assert f"run {_CONTINUATION_RUN_ID} failed (boom)" in out

    def test_detach_prints_the_run_id_and_does_not_attach(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(["runs", "continue", _SOURCE_RUN_ID, "--detach"], client)

        assert code == EXIT_OK
        assert _CONTINUATION_RUN_ID in out
        assert _sent(client, "runs.subscribe") == []

    def test_dry_run_prints_the_plan_and_the_differences_and_creates_nothing(self) -> None:
        differences = [{"directory": "/workspace/project", "difference": "uncommitted_changes"}]
        client = FakeServerClient(
            _handlers(
                **{
                    "runs.continue": lambda msg: _ok(msg, workspace_differences=differences),
                }
            )
        )

        code, out, _err = _invoke(["runs", "continue", _SOURCE_RUN_ID, "--dry-run"], client)

        assert code == EXIT_OK
        assert _sent(client, "runs.continue")[0]["dry_run"] is True
        assert "dry run" in out
        assert "/workspace/project: uncommitted_changes" in out
        assert _sent(client, "runs.subscribe") == []
        assert _CONTINUATION_RUN_ID not in out

    def test_the_request_waits_long_enough_for_the_server_to_build_its_plan(self) -> None:
        """The server compares every touched directory before answering (about 20 s here)."""
        client = FakeServerClient(_handlers())

        _invoke(["runs", "continue", _SOURCE_RUN_ID, "--dry-run"], client)

        timeouts = [timeout for kind, timeout in client.request_timeouts if kind == "runs.continue"]
        assert timeouts == [CONTINUE_REQUEST_TIMEOUT_SECONDS]
        assert CONTINUE_REQUEST_TIMEOUT_SECONDS >= 60

    def test_accept_workspace_changes_is_sent(self) -> None:
        client = FakeServerClient(_handlers(), pushed_events=[_terminal("completed")])

        _invoke(["runs", "continue", _SOURCE_RUN_ID, "--accept-workspace-changes"], client)

        assert _sent(client, "runs.continue")[0]["accept_workspace_changes"] is True

    def test_a_repeated_request_names_the_continuation_that_already_exists(self) -> None:
        client = FakeServerClient(
            _handlers(**{"runs.continue": lambda msg: _ok(msg, reused_existing=True)}),
            pushed_events=[_terminal("completed")],
        )

        code, out, _err = _invoke(["runs", "continue", _SOURCE_RUN_ID], client)

        assert code == EXIT_OK
        assert f"already continued by {_CONTINUATION_RUN_ID}" in out

    def test_json_prints_the_server_message_verbatim_and_keeps_stdout_machine_readable(
        self,
    ) -> None:
        client = FakeServerClient(_handlers(), pushed_events=[_terminal("completed")])

        code, out, err = _invoke(["runs", "continue", _SOURCE_RUN_ID, "--json"], client)

        assert code == EXIT_OK
        printed = json.loads(out)
        assert printed["type"] == "runs.continue_ok"
        assert printed["continuation_run_id"] == _CONTINUATION_RUN_ID
        assert printed["plan"] == _PLAN
        assert f"run {_CONTINUATION_RUN_ID} completed" in err

    @pytest.mark.parametrize(
        ("flag", "last_line"),
        [
            ("--detach", f"continuation {_CONTINUATION_RUN_ID} of {_SOURCE_RUN_ID}"),
            ("--dry-run", "dry run: no run created"),
        ],
    )
    @pytest.mark.parametrize(
        ("fields", "expected_block"),
        [
            pytest.param(
                {
                    "setting_differences": [
                        {
                            "setting": "implement.require_promote_approval",
                            "carried": "true",
                            "current": "false",
                            "pipelines": ["deliver", "implement"],
                        },
                        {
                            "setting": "mode",
                            "carried": "slow",
                            "current": "fast",
                            "pipelines": ["deliver", "implement"],
                        },
                        {
                            "setting": "mode",
                            "carried": "",
                            "current": "fast",
                            "pipelines": ["review"],
                        },
                    ]
                },
                [
                    "settings that differ from the project's current ones:",
                    "  implement.require_promote_approval: this continuation uses true, "
                    "the current value is false",
                    "  mode: this continuation uses slow, the current value is fast "
                    "(pipelines: deliver, implement)",
                    '  mode: this continuation uses "", the current value is fast '
                    "(pipelines: review)",
                    "launching a new run applies the current values",
                ],
                id="differences",
            ),
            pytest.param(
                {"settings_not_compared": "config.yaml does not parse"},
                [
                    "settings could not be compared with the project's current ones: "
                    "config.yaml does not parse"
                ],
                id="not_compared",
            ),
        ],
    )
    def test_the_setting_block_is_printed_before_the_line_naming_the_outcome(
        self, fields: dict, expected_block: list[str], flag: str, last_line: str
    ) -> None:
        client = FakeServerClient(_handlers(**{"runs.continue": lambda msg: _ok(msg, **fields)}))

        code, out, _err = _invoke(["runs", "continue", _SOURCE_RUN_ID, flag], client)

        assert code == EXIT_OK
        lines_after_the_plan = out.splitlines()[1 + len(_PLAN) :]
        assert lines_after_the_plan == [*expected_block, last_line]


class TestRefusals:
    def _refusal(self, code: str, message: str, **extra: object) -> FakeServerClient:
        return FakeServerClient(
            _handlers(
                **{
                    "runs.continue": lambda _msg: {
                        "type": "error",
                        "code": code,
                        "message": message,
                        **extra,
                    }
                }
            )
        )

    def test_a_refusal_exits_non_zero_with_the_servers_code(self) -> None:
        client = self._refusal("invalid_status", "Run status is 'running'")

        code, out, err = _invoke(["runs", "continue", _SOURCE_RUN_ID], client)

        assert code == EXIT_INPUT
        assert "error[invalid_status]: Run status is 'running'" in err
        assert out == ""
        assert _sent(client, "runs.subscribe") == []

    def test_workspace_changed_names_each_directory_and_the_flag_that_accepts_it(self) -> None:
        client = self._refusal(
            "workspace_changed",
            "workspace changed since the run ended",
            differences=[
                {"directory": "/a", "difference": "commit"},
                {"directory": "/b", "difference": "missing_directory"},
            ],
        )

        code, _out, err = _invoke(["runs", "continue", _SOURCE_RUN_ID], client)

        assert code == EXIT_INPUT
        assert "error[workspace_changed]" in err
        assert "/a: commit" in err
        assert "/b: missing_directory" in err
        assert "--accept-workspace-changes" in err

    def test_superseded_names_the_latest_run_of_the_chain(self) -> None:
        client = self._refusal("superseded", "continued", latest_run_id="run-99")

        code, _out, err = _invoke(["runs", "continue", _SOURCE_RUN_ID], client)

        assert code == EXIT_INPUT
        assert "error[superseded]" in err
        assert "run-99" in err

    def test_worktree_locked_exits_non_zero_naming_the_holder(self) -> None:
        client = self._refusal(
            "worktree_locked",
            "worktree /w is held by run run-5",
            holding_run_id="run-5",
            worktree_path="/w",
        )

        code, _out, err = _invoke(["runs", "continue", _SOURCE_RUN_ID], client)

        assert code != EXIT_OK
        assert "error[worktree_locked]" in err
        assert "run-5" in err
