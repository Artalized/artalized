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
"""``artalized run`` controls for a one-shot run (REQ-CLI-028).

AC-001: named ``--input key=value`` pairs reach the server by name and are
refused, before any trigger, when the pipeline does not declare them.
AC-002: ``--no-retry`` and ``--timeout`` travel in the trigger request.
"""

import pytest

from artalized_cli.commands.run import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.project_config import ProjectConfig
from tests.fakes import FakeServerClient
from tests.test_subcommand_run import (
    _pipeline_entry,
    _run,
    _subscription_handlers,
    _terminal_event,
)

_DECLARED = ("tag", "sections_mode")


def _scan_response(*input_ids: str):
    def _respond(_msg: dict) -> dict:
        return {
            "type": "pipeline.scan_inputs",
            "pipeline_id": "pid-1",
            "descriptors": [
                {
                    "input_id": input_id,
                    "label": input_id.upper(),
                    "type": "text",
                    "source": "external",
                    "dynamic": False,
                    "required": True,
                }
                for input_id in input_ids
            ],
        }

    return _respond


def _client(scan_handler=None, trigger_reply_extra: dict | None = None) -> FakeServerClient:
    handlers = {
        "list_pipelines": lambda _msg: {
            "type": "pipelines_list",
            "pipelines": [_pipeline_entry("acme-implement", "pid-1")],
        },
        "trigger_pipeline": lambda msg: {
            "type": "pipeline_triggered",
            "pipeline_id": msg["pipeline_id"],
            "run_id": "run-1",
            **(trigger_reply_extra or {}),
        },
        **_subscription_handlers(),
    }
    if scan_handler is not None:
        handlers["pipeline.scan_inputs"] = scan_handler
    return FakeServerClient(handlers, pushed_events=[_terminal_event("run-1", "completed")])


def _triggers(client: FakeServerClient) -> list[dict]:
    return [r for r in client.sent_requests if r["type"] == "trigger_pipeline"]


def _execute(client: FakeServerClient, *flags: str) -> tuple[int, str, str]:
    return _run(["run", "acme-implement", *flags], client, ProjectConfig(aliases={}))


class TestNamedInputs:
    def test_declared_inputs_are_passed_by_name(self) -> None:
        client = _client(_scan_response(*_DECLARED))

        rc, _out, err = _execute(
            client, "--input", "tag=REQ-X-001", "--input", "sections_mode=parallel"
        )

        assert rc == EXIT_OK, err
        assert _triggers(client)[0]["inputs"] == {
            "tag": "REQ-X-001",
            "sections_mode": "parallel",
        }

    def test_value_keeps_everything_after_the_first_equals_sign(self) -> None:
        client = _client(_scan_response("expression"))

        rc, _out, err = _execute(client, "--input", "expression=a=b=c")

        assert rc == EXIT_OK, err
        assert _triggers(client)[0]["inputs"] == {"expression": "a=b=c"}

    def test_undeclared_input_is_refused_before_any_trigger(self) -> None:
        client = _client(_scan_response(*_DECLARED))

        rc, _out, err = _execute(client, "--input", "tag=X", "--input", "colour=red")

        assert rc == EXIT_INPUT
        assert _triggers(client) == []
        assert "colour" in err
        assert "tag" in err and "sections_mode" in err

    def test_every_undeclared_input_is_named(self) -> None:
        client = _client(_scan_response("tag"))

        rc, _out, err = _execute(client, "--input", "one=1", "--input", "two=2")

        assert rc == EXIT_INPUT
        assert "one" in err and "two" in err

    def test_pipeline_declaring_no_inputs_refuses_a_named_input(self) -> None:
        client = _client(_scan_response())

        rc, _out, err = _execute(client, "--input", "tag=X")

        assert rc == EXIT_INPUT
        assert _triggers(client) == []
        assert "tag" in err

    def test_unreadable_declared_inputs_stop_a_command_carrying_named_inputs(self) -> None:
        client = _client(
            lambda _msg: {"type": "error", "message": "scan failed", "code": "scan_failed"}
        )

        rc, _out, err = _execute(client, "--input", "tag=X")

        assert rc == EXIT_OTHER_SERVER
        assert _triggers(client) == []
        assert "could not verify" in err

    @pytest.mark.parametrize("argument", ["tag", "=value", ""])
    def test_argument_without_a_name_and_equals_sign_is_refused_before_server_contact(
        self, argument: str
    ) -> None:
        client = _client(_scan_response("tag"))

        rc, _out, err = _execute(client, "--input", argument)

        assert rc == EXIT_INPUT
        assert client.sent_requests == []
        assert "--input" in err

    def test_named_input_is_sent_alongside_the_free_text_mapping(self) -> None:
        client = _client(_scan_response("message_wording", "tag"))

        rc, _out, err = _run(
            ["run", "acme-implement", "free", "--input", "tag=named"],
            client,
            ProjectConfig(aliases={}),
        )

        assert rc == EXIT_OK, err
        assert _triggers(client)[0]["inputs"] == {"message_wording": "free", "tag": "named"}

    def test_named_input_overrides_the_free_text_mapping_for_the_same_input(self) -> None:
        client = _client(_scan_response("tag"))

        rc, _out, err = _run(
            ["run", "acme-implement", "from-free-text", "--input", "tag=named"],
            client,
            ProjectConfig(aliases={}),
        )

        assert rc == EXIT_OK, err
        assert _triggers(client)[0]["inputs"] == {"tag": "named"}


class TestRunLevelControls:
    def test_no_retry_and_timeout_travel_in_the_trigger(self) -> None:
        client = _client()

        rc, _out, err = _execute(client, "--no-retry", "--timeout", "5400")

        assert rc == EXIT_OK, err
        trigger = _triggers(client)[0]
        assert trigger["max_retries"] == 0
        assert trigger["timeout_seconds"] == 5400

    def test_a_run_without_the_flags_sends_neither_control(self) -> None:
        client = _client()

        rc, _out, err = _execute(client)

        assert rc == EXIT_OK, err
        trigger = _triggers(client)[0]
        assert "max_retries" not in trigger
        assert "timeout_seconds" not in trigger

    def test_binding_profile_travels_in_the_trigger(self) -> None:
        client = _client()

        rc, _out, err = _execute(client, "--binding-profile", "mock")

        assert rc == EXIT_OK, err
        assert _triggers(client)[0]["binding_profile"] == "mock"

    def test_a_run_without_a_binding_profile_flag_sends_none(self) -> None:
        client = _client()

        _execute(client)

        assert "binding_profile" not in _triggers(client)[0]

    def test_the_launch_notice_the_server_returns_is_printed_to_stderr(self) -> None:
        # REQ-BUG-030 AC-004: a run that lands on mock workflows says so where
        # the caller launched it, and names how to choose another profile.
        notice = "run resolved binding profile 'default' ... pass --binding-profile <name>"
        client = _client(trigger_reply_extra={"notice": notice})

        rc, out, err = _execute(client)

        assert rc == EXIT_OK, err
        assert notice in err
        assert notice not in out

    def test_a_trigger_reply_without_a_notice_prints_nothing_extra(self) -> None:
        client = _client()

        rc, _out, err = _execute(client)

        assert rc == EXIT_OK, err
        assert "--binding-profile" not in err

    def test_non_interactive_travels_in_the_trigger(self) -> None:
        # REQ-PIPELINE-126 AC-003: the run-level flag a gate reads to take its
        # declared non-interactive outcome instead of asking.
        client = _client()

        rc, _out, err = _execute(client, "--non-interactive")

        assert rc == EXIT_OK, err
        assert _triggers(client)[0]["non_interactive"] is True

    def test_a_run_without_the_flag_is_interactive(self) -> None:
        client = _client()

        _execute(client)

        assert "non_interactive" not in _triggers(client)[0]

    @pytest.mark.parametrize("seconds", ["0", "-5"])
    def test_non_positive_timeout_is_refused_before_server_contact(self, seconds: str) -> None:
        client = _client()

        rc, _out, err = _execute(client, "--timeout", seconds)

        assert rc == EXIT_INPUT
        assert client.sent_requests == []
        assert "--timeout" in err

    def test_non_integer_timeout_is_refused_by_the_parser(self) -> None:
        with pytest.raises(SystemExit):
            _execute(_client(), "--timeout", "soon")
