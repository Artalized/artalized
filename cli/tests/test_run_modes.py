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

"""End-to-end coverage for the attached and detached run modes.

Exercises the two modes on ``artalized run``, the mutual exclusion of their
flags, the resolution of the default across the config layers, the ``--``
terminator that keeps the trailing free-text intact, the warn-only consumption
of the derived ``interactive`` trait, and the per-mode exit-code contract.
"""

import argparse
import asyncio
import io
from collections.abc import Callable
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.client import ConnectionStatus, NotConnectedError
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER, EXIT_RUNTIME
from artalized_cli.commands import run as run_command
from artalized_cli.config import Config
from artalized_cli.project_config import ProjectConfig
from artalized_cli.run_mode import ATTACHED, DETACHED
from tests.fakes import (
    DisconnectedRunClient,
    FakeServerClient,
    LongStepRunClient,
    RequestFailingClient,
    SilentRunClient,
    UnsubscribeFailingClient,
)

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_RUN_ID = "run-77"


def _parse_argv(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _factory_for(client: FakeServerClient) -> Callable[[Config], FakeServerClient]:
    def _factory(_config: Config) -> FakeServerClient:
        return client

    return _factory


def _pipeline_entry(name: str, pipeline_id: str) -> dict:
    return {
        "id": pipeline_id,
        "name": name,
        "workspace_path": str(_WORKSPACE),
        "pipeline_config": f".artalized/pipelines/{name}.yaml",
    }


def _terminal_event(run_id: str, status: str, **extra: object) -> dict:
    return {
        "type": "run_state_changed",
        "run_id": run_id,
        "status": status,
        **extra,
    }


def _base_script(
    *,
    interactive: bool = False,
    free_text_input: bool = False,
    trigger_error: dict | None = None,
) -> dict:
    """Scripted responders for a healthy trigger-and-subscribe exchange."""
    descriptors: list[dict] = []
    if free_text_input:
        descriptors.append(
            {
                "input_id": "message_wording",
                "label": "Optional wording",
                "type": "text",
                "source": "external",
                "dynamic": False,
                "required": False,
            }
        )
    trigger_response = trigger_error or {
        "type": "pipeline_triggered",
        "pipeline_id": "pid-1",
        "run_id": _RUN_ID,
    }
    return {
        "list_pipelines": lambda _msg: {
            "type": "pipelines_list",
            "pipelines": [_pipeline_entry("team.git.commit", "pid-1")],
        },
        "pipeline.scan_inputs": lambda _msg: {
            "type": "pipeline.scan_inputs",
            "pipeline_id": "pid-1",
            "descriptors": descriptors,
            "traits": {"interactive": interactive},
        },
        "trigger_pipeline": lambda _msg: trigger_response,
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
        "runs.subscribe": lambda msg: {
            "type": "runs_subscribed",
            "scope": msg.get("scope"),
            "scope_id": msg.get("scope_id"),
        },
        "runs.unsubscribe": lambda msg: {
            "type": "runs_unsubscribed",
            "scope": msg.get("scope"),
            "scope_id": msg.get("scope_id"),
        },
    }


def _invoke(
    argv: list[str],
    client: FakeServerClient,
    *,
    project_config: ProjectConfig | None = None,
    config: Config | None = None,
) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    rc = run_command.run(
        _parse_argv(argv),
        config or Config(server_url="ws://127.0.0.1:65535"),
        client_factory=_factory_for(client),
        project_config_loader=lambda: project_config or ProjectConfig(),
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
        signal_installer=lambda _event: lambda: None,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


def _sent_types(client: FakeServerClient) -> list[str]:
    return [request["type"] for request in client.sent_requests]


class _UnreachableClient(FakeServerClient):
    """A client whose ``connect`` never reaches CONNECTED.

    Models a server that is simply not running, so the handler must report the
    connection failure before issuing any request.
    """

    def __init__(self) -> None:
        super().__init__({})
        self._status = ConnectionStatus.ERROR

    async def connect(self, timeout: float = 5.0) -> None:
        self._status = ConnectionStatus.ERROR

    @property
    def error_message(self) -> str | None:
        return "connection refused"


class TestFlagMutualExclusion:
    def test_detach_and_attach_together_are_rejected(self) -> None:
        with pytest.raises(SystemExit) as excinfo:
            _parse_argv(["run", "commit", "--detach", "--attach"])
        assert excinfo.value.code == EXIT_INPUT

    def test_short_detach_flag_is_accepted(self) -> None:
        args = _parse_argv(["run", "commit", "-d"])
        assert args.detach is True
        assert args.attach is False


class TestDetachedMode:
    def test_detach_prints_run_id_and_exits_zero_without_blocking(self) -> None:
        # No pushed events are scripted: if the command subscribed and waited,
        # the fake would run dry and the test would fail loudly.
        client = FakeServerClient(_base_script())

        rc, out, err = _invoke(["run", "team.git.commit", "--detach"], client)

        assert rc == EXIT_OK
        assert _RUN_ID in out
        assert "runs.subscribe" not in _sent_types(client)
        assert err == ""

    def test_detach_prints_the_reattach_command(self) -> None:
        client = FakeServerClient(_base_script())

        _rc, out, _err = _invoke(["run", "team.git.commit", "-d"], client)

        assert f"artalized runs attach {_RUN_ID}" in out

    def test_detached_submission_failure_exits_non_zero(self) -> None:
        # The detached exit code reports the submission, so a rejected trigger
        # is the one thing that makes it non-zero.
        client = FakeServerClient(
            _base_script(
                trigger_error={
                    "type": "error",
                    "code": "pipeline_unavailable",
                    "message": "pipeline is not runnable",
                }
            )
        )

        rc, _out, err = _invoke(["run", "team.git.commit", "-d"], client)

        assert rc == EXIT_OTHER_SERVER
        assert "pipeline_unavailable" in err

    def test_unknown_pipeline_exits_non_zero_in_detached_mode(self) -> None:
        client = FakeServerClient(
            {
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": [],
                },
            }
        )

        rc, _out, err = _invoke(["run", "nope", "-d"], client)

        assert rc == EXIT_INPUT
        assert "pipeline_not_found" in err

    def test_unreachable_server_exits_non_zero_in_detached_mode(self) -> None:
        rc, _out, err = _invoke(["run", "team.git.commit", "-d"], _UnreachableClient())

        assert rc == EXIT_RUNTIME
        assert "connection_failed" in err

    def test_detached_run_of_a_failing_pipeline_still_exits_zero(self) -> None:
        # The run's own outcome is not this invocation's outcome: submission
        # succeeded, so the exit code is 0 even though the run will fail.
        client = FakeServerClient(_base_script())

        rc, _out, _err = _invoke(["run", "team.git.commit", "-d"], client)

        assert rc == EXIT_OK


class TestAttachedMode:
    def test_default_mode_blocks_to_terminal_state(self) -> None:
        client = FakeServerClient(
            _base_script(),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, out, _err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OK
        assert "runs.subscribe" in _sent_types(client)
        assert f"run {_RUN_ID} completed" in out

    def test_failed_run_maps_to_non_zero_exit(self) -> None:
        client = FakeServerClient(
            _base_script(),
            pushed_events=[_terminal_event(_RUN_ID, "failed", failure_reason="node blew up")],
        )

        rc, out, _err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_RUNTIME
        assert "node blew up" in out

    def test_a_run_that_emits_no_event_is_reported_not_raised(self) -> None:
        # Attached mode shares the attachment with `runs attach`, so the
        # no-event ceiling must read the same way here: a reported outcome.
        client = SilentRunClient(_base_script())

        rc, _out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_RUNTIME
        assert "error[attach_timeout]" in err
        assert f"artalized runs attach {_RUN_ID}" in err

    def test_a_step_longer_than_the_ceiling_keeps_the_command_attached(self) -> None:
        # The server still has the run as running, so silence is not an end.
        client = LongStepRunClient(
            _base_script(),
            run_records=["running", "completed"],
        )

        rc, out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == 0
        assert f"run {_RUN_ID} completed" in out
        assert "attach_timeout" not in err
        assert _sent_types(client).count("runs.get") == 2

    def test_a_dropped_connection_is_reported_not_raised(self) -> None:
        client = DisconnectedRunClient(_base_script())

        rc, _out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[connection_lost]" in err

    def test_a_failing_unsubscribe_cannot_mask_the_runs_outcome(self) -> None:
        client = UnsubscribeFailingClient(
            _base_script(),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OK
        assert f"run {_RUN_ID} completed" in out
        assert err == ""

    def test_a_dropped_subscribe_is_reported_not_raised(self) -> None:
        # The subscribe that opens the attachment is a round-trip like any
        # other: it raises rather than returning an `error` response when the
        # socket dropped since `connect()`. Guarding only the consume loop that
        # follows it leaves the trigger-to-attach seam exiting by traceback,
        # which the per-mode exit-code contract (AC-007) does not allow.
        client = RequestFailingClient(
            _base_script(),
            failing_type="runs.subscribe",
            error=NotConnectedError("Client is not connected"),
        )

        rc, _out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[connection_lost]" in err

    def test_an_unanswered_subscribe_is_reported_not_raised(self) -> None:
        client = RequestFailingClient(
            _base_script(),
            failing_type="runs.subscribe",
            error=TimeoutError("Timed out waiting for runs_subscribed"),
        )

        rc, _out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[server_timeout]" in err

    def test_a_dropped_trigger_is_reported_not_raised(self) -> None:
        # The trigger itself sits before the attachment, so it is outside every
        # attach-loop handler.
        client = RequestFailingClient(
            _base_script(),
            failing_type="trigger_pipeline",
            error=NotConnectedError("Client is not connected"),
        )

        rc, _out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[connection_lost]" in err


class TestDefaultModeResolution:
    def test_no_config_defaults_to_attached(self) -> None:
        client = FakeServerClient(
            _base_script(),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, _out, _err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OK
        assert "runs.subscribe" in _sent_types(client)

    def test_project_config_can_select_detached(self) -> None:
        client = FakeServerClient(_base_script())

        rc, _out, _err = _invoke(
            ["run", "team.git.commit"],
            client,
            project_config=ProjectConfig(default_run_mode=DETACHED),
        )

        assert rc == EXIT_OK
        assert "runs.subscribe" not in _sent_types(client)

    def test_user_config_overrides_project_config(self) -> None:
        # User beats project: run mode belongs to whoever is typing.
        client = FakeServerClient(
            _base_script(),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, _out, _err = _invoke(
            ["run", "team.git.commit"],
            client,
            project_config=ProjectConfig(default_run_mode=DETACHED),
            config=Config(server_url="ws://127.0.0.1:65535", default_run_mode=ATTACHED),
        )

        assert rc == EXIT_OK
        assert "runs.subscribe" in _sent_types(client)

    def test_attach_flag_overrides_a_detached_configured_default(self) -> None:
        client = FakeServerClient(
            _base_script(),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, _out, _err = _invoke(
            ["run", "team.git.commit", "--attach"],
            client,
            project_config=ProjectConfig(default_run_mode=DETACHED),
            config=Config(server_url="ws://127.0.0.1:65535", default_run_mode=DETACHED),
        )

        assert rc == EXIT_OK
        assert "runs.subscribe" in _sent_types(client)

    def test_detach_flag_overrides_an_attached_configured_default(self) -> None:
        client = FakeServerClient(_base_script())

        rc, _out, _err = _invoke(
            ["run", "team.git.commit", "-d"],
            client,
            project_config=ProjectConfig(default_run_mode=ATTACHED),
            config=Config(server_url="ws://127.0.0.1:65535", default_run_mode=ATTACHED),
        )

        assert rc == EXIT_OK
        assert "runs.subscribe" not in _sent_types(client)


class TestFreeTextCoexistence:
    def test_double_dash_passes_dashed_text_through_verbatim(self) -> None:
        client = FakeServerClient(
            _base_script(free_text_input=True),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, _out, _err = _invoke(
            ["run", "team.git.commit", "--", "--no-verify", "and", "more"], client
        )

        assert rc == EXIT_OK
        trigger = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"][0]
        assert trigger["inputs"] == {"message_wording": "--no-verify and more"}

    def test_flags_before_text_parse_as_flags(self) -> None:
        client = FakeServerClient(_base_script(free_text_input=True))

        rc, _out, _err = _invoke(["run", "team.git.commit", "-d", "extra", "wording"], client)

        assert rc == EXIT_OK
        assert "runs.subscribe" not in _sent_types(client)
        trigger = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"][0]
        assert trigger["inputs"] == {"message_wording": "extra wording"}

    def test_double_dash_after_a_flag_keeps_both_intact(self) -> None:
        client = FakeServerClient(_base_script(free_text_input=True))

        rc, _out, _err = _invoke(
            ["run", "team.git.commit", "-d", "--", "--attach", "is", "text"], client
        )

        assert rc == EXIT_OK
        # `--attach` after the terminator is text, not a mode flag: the run
        # stayed detached.
        assert "runs.subscribe" not in _sent_types(client)
        trigger = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"][0]
        assert trigger["inputs"] == {"message_wording": "--attach is text"}

    def test_free_text_forwarding_is_unchanged_in_attached_mode(self) -> None:
        client = FakeServerClient(
            _base_script(free_text_input=True),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, _out, _err = _invoke(["run", "team.git.commit", "extra", "wording"], client)

        assert rc == EXIT_OK
        trigger = [r for r in client.sent_requests if r["type"] == "trigger_pipeline"][0]
        assert trigger["inputs"] == {"message_wording": "extra wording"}


class TestInteractiveTraitWarning:
    def test_detach_on_interactive_pipeline_warns_then_proceeds(self) -> None:
        client = FakeServerClient(_base_script(interactive=True))

        rc, out, err = _invoke(["run", "team.git.commit", "-d"], client)

        # Warn only: the run is still submitted and the exit code is unchanged.
        assert rc == EXIT_OK
        assert "warning" in err
        assert "interactive" in err
        assert "runs attach" in err
        assert _RUN_ID in out
        assert "trigger_pipeline" in _sent_types(client)

    def test_detach_on_non_interactive_pipeline_does_not_warn(self) -> None:
        client = FakeServerClient(_base_script(interactive=False))

        rc, _out, err = _invoke(["run", "team.git.commit", "-d"], client)

        assert rc == EXIT_OK
        assert err == ""

    def test_attached_run_of_interactive_pipeline_does_not_warn(self) -> None:
        client = FakeServerClient(
            _base_script(interactive=True),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, _out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OK
        assert "interactive" not in err

    def test_missing_traits_map_is_treated_as_not_interactive(self) -> None:
        # Clients ignore traits they do not recognise, and an older server that
        # sends none must not produce a spurious warning.
        script = _base_script()
        script["pipeline.scan_inputs"] = lambda _msg: {
            "type": "pipeline.scan_inputs",
            "pipeline_id": "pid-1",
            "descriptors": [],
        }
        client = FakeServerClient(script)

        rc, _out, err = _invoke(["run", "team.git.commit", "-d"], client)

        assert rc == EXIT_OK
        assert err == ""

    def test_failed_scan_error_degrades_to_a_warning_and_still_triggers(self) -> None:
        script = _base_script()
        script["pipeline.scan_inputs"] = lambda _msg: {
            "type": "error",
            "message": "scan exploded",
        }
        client = FakeServerClient(script)

        rc, out, err = _invoke(["run", "team.git.commit", "-d"], client)

        assert rc == EXIT_OK
        assert "could not scan pipeline inputs" in err
        assert _RUN_ID in out


class TestStartWhileTheServerPrepares:
    """The server answers the scan only once it has prepared the pipeline."""

    @pytest.mark.parametrize(
        "options",
        [
            [],
            ["--input", "message_wording=extra"],
            ["--detach"],
            ["--detach", "extra", "wording"],
        ],
        ids=["attached", "attached-input", "detached", "detached-text"],
    )
    def test_every_start_scans_before_the_trigger(self, options: list[str]) -> None:
        client = FakeServerClient(
            _base_script(free_text_input=True),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, _out, _err = _invoke(["run", "team.git.commit", *options], client)

        sent = _sent_types(client)
        assert "pipeline.scan_inputs" in sent
        assert sent.index("pipeline.scan_inputs") < sent.index("trigger_pipeline")
        assert sent.count("trigger_pipeline") == 1
        assert (
            "pipeline.scan_inputs",
            run_command.PIPELINE_LOOKUP_TIMEOUT_SECONDS,
        ) in client.request_timeouts
        assert rc == EXIT_OK

    def test_preparing_notice_is_printed_once_when_the_scan_is_slow(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        assert run_command.SCAN_NOTICE_DELAY_SECONDS == 5.0
        monkeypatch.setattr(run_command, "SCAN_NOTICE_DELAY_SECONDS", 0.01)
        script = _base_script()
        scan_answer = script["pipeline.scan_inputs"]({})

        async def _slow_scan(_msg: dict) -> dict:
            await asyncio.sleep(0.2)
            return scan_answer

        script["pipeline.scan_inputs"] = _slow_scan
        client = FakeServerClient(script)

        rc, _out, err = _invoke(["run", "team.git.commit", "--detach"], client)

        assert rc == EXIT_OK
        assert len(err.splitlines()) == 1
        assert "still preparing" in err
        assert "team.git.commit" in err

    def test_preparing_notice_is_absent_when_the_scan_answers_at_once(self) -> None:
        client = FakeServerClient(
            _base_script(),
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, _out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OK
        assert err == ""

    def test_scan_error_is_silent_when_nothing_uses_the_scan(self) -> None:
        # The detached counterpart, which does warn, is
        # test_failed_scan_error_degrades_to_a_warning_and_still_triggers.
        script = _base_script()
        script["pipeline.scan_inputs"] = lambda _msg: {
            "type": "error",
            "message": "scan exploded",
        }
        client = FakeServerClient(
            script,
            pushed_events=[_terminal_event(_RUN_ID, "completed")],
        )

        rc, _out, err = _invoke(["run", "team.git.commit"], client)

        assert rc == EXIT_OK
        assert _sent_types(client).count("pipeline.scan_inputs") == 1
        assert _sent_types(client).count("trigger_pipeline") == 1
        assert err == ""

    @pytest.mark.parametrize("mode_flag", ["--attach", "--detach"])
    def test_scan_timeout_sends_no_trigger_and_names_the_step(self, mode_flag: str) -> None:
        client = RequestFailingClient(
            _base_script(),
            failing_type="pipeline.scan_inputs",
            error=TimeoutError(),
        )

        rc, _out, err = _invoke(["run", "team.git.commit", mode_flag], client)

        assert "trigger_pipeline" not in _sent_types(client)
        assert "runs.enter" not in _sent_types(client)
        assert rc == EXIT_OTHER_SERVER
        assert "error[server_timeout]" in err
        assert "pipeline.scan_inputs" in err
        assert f"within {run_command.PIPELINE_LOOKUP_TIMEOUT_SECONDS:.0f}s" in err
        assert "no run was created" in err
        assert "within 5s" not in err
