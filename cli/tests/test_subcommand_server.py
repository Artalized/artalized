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

"""End-to-end coverage for the ``artalized server restart`` subcommand.

The fake server records every payload so tests can assert both the exit code
and the byte shape of the messages that crossed the client-request boundary
(REQ-CLI-011 AC-002 / AC-007 / AC-008).
"""

import argparse
import io
import json
from collections.abc import Callable
from pathlib import Path
from unittest import mock

import pytest

from artalized_cli import app, dev_server_discovery
from artalized_cli.app import build_arg_parser
from artalized_cli.client import ConnectionStatus
from artalized_cli.commands import server as server_command
from artalized_cli.commands.server import (
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import (
    SERVER_URL_SOURCE_CONFIG_FILE,
    SERVER_URL_SOURCE_DEV_JSON,
    SERVER_URL_SOURCE_ENV,
    SERVER_URL_SOURCE_REGISTERED_SERVICE,
    Config,
    NoServerEndpointResolvedError,
)
from artalized_cli.service import ServiceManagerError, ServiceStatus
from artalized_pipeline.upgrade_state import UPGRADE_DIRECTORY, create_upgrade_marker
from tests.fakes import FakeServerClient


def _parse_argv(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _factory_for(
    client: FakeServerClient,
) -> Callable[[Config], FakeServerClient]:
    def _factory(_config: Config) -> FakeServerClient:
        return client

    return _factory


def _run(
    argv: list[str],
    client: FakeServerClient,
    *,
    confirm_reader: Callable[[], str] | None = None,
    service_manager: "_FakeServiceManager | None" = None,
) -> tuple[int, str, str]:
    args = _parse_argv(argv)
    stdout = io.StringIO()
    stderr = io.StringIO()
    manager = service_manager or _FakeServiceManager(registered_pid=None)
    rc = server_command.run(
        args,
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=_factory_for(client),
        stdout=stdout,
        stderr=stderr,
        confirm_reader=confirm_reader,
        service_manager_factory=lambda: manager,
        restart_deadline_seconds=0.3,
        restart_poll_seconds=0.01,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


def _server_info(pid: int, started_at: float) -> dict:
    return {"type": "server.info", "server_pid": pid, "server_started_at": started_at}


def _restarting_server_info(before: dict, after: dict) -> Callable[[dict], dict]:
    """A ``server.info`` responder that answers ``before`` until the restart is acknowledged."""
    state = {"restarted": False}

    def respond(_msg: dict) -> dict:
        return after if state["restarted"] else before

    respond.restart = lambda: state.update(restarted=True)  # type: ignore[attr-defined]
    return respond


# TC-003 — restart warns + confirmation gate
class TestRestartConfirmation:
    @staticmethod
    def _running_payload() -> dict:
        return {
            "type": "restart_warning",
            "running_pipelines": [
                {
                    "pipeline_id": "p1",
                    "name": "development",
                    "workspace_path": "/tmp/ws1",
                }
            ],
        }

    def test_warning_then_confirm_proceeds_and_records_confirm_flag(self) -> None:
        responses = iter(
            [
                self._running_payload(),
                {"type": "admin_restart_initiated"},
            ]
        )

        info = _restarting_server_info(_server_info(10, 100.0), _server_info(10, 200.0))

        def _respond(msg: dict) -> dict:
            response = next(responses)
            if response["type"] == "admin_restart_initiated":
                info.restart()  # type: ignore[attr-defined]
            return response

        client = FakeServerClient({"admin_restart": _respond, "server.info": info})

        rc, out, err = _run(
            ["server", "restart"],
            client,
            confirm_reader=lambda: "y\n",
        )

        assert rc == EXIT_OK
        assert "server restarted in place" in out
        assert "active pipelines will be interrupted" in err
        assert "- development [/tmp/ws1]" in err
        assert [r for r in client.sent_requests if r["type"] == "admin_restart"] == [
            {"type": "admin_restart", "confirm": False},
            {"type": "admin_restart", "confirm": True},
        ]

    def test_warning_then_decline_cancels_with_runtime_exit(self) -> None:
        client = FakeServerClient(
            {
                "admin_restart": lambda _msg: self._running_payload(),
                "server.info": lambda _msg: _server_info(10, 100.0),
            }
        )

        rc, out, err = _run(
            ["server", "restart"],
            client,
            confirm_reader=lambda: "n\n",
        )

        assert rc == EXIT_RUNTIME
        assert out == ""
        # The CLI must not re-send confirm=true when the user declines.
        assert [r for r in client.sent_requests if r["type"] == "admin_restart"] == [
            {"type": "admin_restart", "confirm": False}
        ]
        assert "active pipelines will be interrupted" in err

    def test_yes_flag_pre_confirms_and_skips_warning_prompt(self) -> None:
        # With --yes the very first request must already carry confirm=true,
        # so the server never emits a warning. The fake's responder asserts
        # the flag arrived as expected.
        observed: list[bool] = []
        info = _restarting_server_info(_server_info(10, 100.0), _server_info(10, 200.0))

        def _responder(msg: dict) -> dict:
            observed.append(bool(msg.get("confirm")))
            info.restart()  # type: ignore[attr-defined]
            return {"type": "admin_restart_initiated"}

        client = FakeServerClient({"admin_restart": _responder, "server.info": info})

        rc, out, err = _run(["server", "restart", "--yes"], client)

        assert rc == EXIT_OK
        assert observed == [True]
        assert err == ""
        assert "server restarted in place" in out


# TC-004 — auth rejection surfaces with the dedicated exit code
class TestNotAuthorizedRejection:
    @pytest.mark.parametrize(
        "argv",
        [
            ["server", "restart"],
            ["server", "restart", "--yes"],
        ],
    )
    def test_not_authorized_exits_with_dedicated_code(self, argv: list[str]) -> None:
        error_envelope = {
            "type": "error",
            "code": "not_authorized",
            "message": "caller is not the workspace owner",
        }
        client = FakeServerClient(
            {
                "admin_restart": lambda _msg: error_envelope,
                "server.info": lambda _msg: _server_info(10, 100.0),
            }
        )

        rc, out, err = _run(argv, client)

        assert rc == EXIT_NOT_AUTHORIZED
        assert out == ""
        assert "error[not_authorized]:" in err


# TC-005 — generic server error formatting holds for codes beyond the
# auth/not-authorized envelopes.
class TestStructuredErrorFormatting:
    def test_arbitrary_server_error_uses_other_server_exit(self) -> None:
        client = FakeServerClient(
            {
                "admin_restart": lambda _msg: {
                    "type": "error",
                    "code": "internal_error",
                    "message": "unexpected failure during restart",
                },
                "server.info": lambda _msg: _server_info(10, 100.0),
            }
        )

        rc, out, err = _run(["server", "restart", "--yes"], client)

        assert rc == EXIT_OTHER_SERVER
        assert out == ""
        assert "error[internal_error]: unexpected failure during restart" in err


# TC-006 — argparse surfaces the subcommand and `--help` lists it
class TestHelpSurface:
    def test_server_subcommand_listed_in_top_level_help(self) -> None:
        parser = build_arg_parser()
        help_text = parser.format_help()
        # The top-level help must include the `server` verb so admins can
        # discover the lifecycle command.
        assert "server" in help_text

    def test_server_help_lists_restart_action(self, capsys) -> None:
        # ``artalized server --help`` is the discovery path called out in AC-007.
        # ``parse_args(["server", "--help"])`` raises SystemExit after writing
        # the help to stdout, which is the documented argparse behaviour.
        parser = build_arg_parser()
        with pytest.raises(SystemExit):
            parser.parse_args(["server", "--help"])
        captured = capsys.readouterr()
        assert "restart" in captured.out
        # reload was removed under the AC-007 amendment.
        assert "reload" not in captured.out


# Connection-failure path
class TestConnectionFailure:
    def test_run_against_unreachable_server_returns_runtime_code(self) -> None:
        from artalized_cli.client import ServerClient

        def _factory(_config: Config) -> ServerClient:
            return ServerClient(url="ws://127.0.0.1:65534")

        args = _parse_argv(["server", "restart"])
        stderr = io.StringIO()
        stdout = io.StringIO()

        rc = server_command.run(
            args,
            Config(server_url="ws://127.0.0.1:65534"),
            client_factory=_factory,
            stdout=stdout,
            stderr=stderr,
        )

        assert rc == EXIT_RUNTIME
        assert stdout.getvalue() == ""
        assert "error[connection_failed]:" in stderr.getvalue()


# REQ-BUG-019 -- restart reports success only once a restarted server answers
class _ServerHarness:
    """A scripted server whose pid and start time change when a restart takes effect."""

    def __init__(self, before: dict, after: dict, *, pipelines_running: bool = False) -> None:
        self.info = _restarting_server_info(before, after)
        self.pipelines_running = pipelines_running
        self.in_place_restart_requested = False

    def admin_restart(self, msg: dict) -> dict:
        if self.pipelines_running and not msg.get("confirm"):
            return TestRestartConfirmation._running_payload()
        if msg.get("check_only"):
            return {"type": "admin_restart_allowed"}
        self.in_place_restart_requested = True
        self.info.restart()  # type: ignore[attr-defined]
        return {"type": "admin_restart_initiated"}

    def client(self) -> FakeServerClient:
        return FakeServerClient({"admin_restart": self.admin_restart, "server.info": self.info})


class TestRegisteredServiceRestart:
    def test_replaces_the_process_and_reports_old_and_new_pid(self) -> None:
        harness = _ServerHarness(_server_info(111, 100.0), _server_info(222, 200.0))
        manager = _FakeServiceManager(registered_pid=111, on_restart=harness.info.restart)  # type: ignore[attr-defined]

        rc, out, err = _run(["server", "restart"], harness.client(), service_manager=manager)

        assert rc == EXIT_OK
        assert manager.restart_calls == 1
        assert "pid 111 -> 222" in out
        assert "restart initiated" not in out
        assert err == ""

    def test_does_not_ask_the_server_to_reexec_itself(self) -> None:
        harness = _ServerHarness(_server_info(111, 100.0), _server_info(222, 200.0))
        manager = _FakeServiceManager(registered_pid=111, on_restart=harness.info.restart)  # type: ignore[attr-defined]

        _run(["server", "restart"], harness.client(), service_manager=manager)

        assert harness.in_place_restart_requested is False

    def test_same_pid_after_the_restart_is_not_success(self) -> None:
        # The original symptom: the restart is acknowledged but the same process keeps answering.
        harness = _ServerHarness(_server_info(111, 100.0), _server_info(111, 100.0))
        manager = _FakeServiceManager(registered_pid=111)

        rc, out, err = _run(["server", "restart"], harness.client(), service_manager=manager)

        assert rc == EXIT_RUNTIME
        assert out == ""
        assert "error[restart_timeout]:" in err
        assert "a pid other than 111" in err

    def test_confirmation_gate_still_applies_and_declining_replaces_nothing(self) -> None:
        harness = _ServerHarness(
            _server_info(111, 100.0), _server_info(222, 200.0), pipelines_running=True
        )
        manager = _FakeServiceManager(registered_pid=111, on_restart=harness.info.restart)  # type: ignore[attr-defined]

        rc, out, err = _run(
            ["server", "restart"],
            harness.client(),
            confirm_reader=lambda: "n\n",
            service_manager=manager,
        )

        assert rc == EXIT_RUNTIME
        assert manager.restart_calls == 0
        assert out == ""
        assert "active pipelines will be interrupted" in err

    def test_yes_replaces_the_process_while_pipelines_run(self) -> None:
        harness = _ServerHarness(
            _server_info(111, 100.0), _server_info(222, 200.0), pipelines_running=True
        )
        manager = _FakeServiceManager(registered_pid=111, on_restart=harness.info.restart)  # type: ignore[attr-defined]

        rc, out, _err = _run(
            ["server", "restart", "--yes"], harness.client(), service_manager=manager
        )

        assert rc == EXIT_OK
        assert manager.restart_calls == 1
        assert "pid 111 -> 222" in out

    def test_service_manager_failure_is_reported_without_success(self) -> None:
        harness = _ServerHarness(_server_info(111, 100.0), _server_info(222, 200.0))
        manager = _FakeServiceManager(registered_pid=111)
        manager.restart_error = ServiceManagerError("systemctl restart failed: boom")

        rc, out, err = _run(["server", "restart"], harness.client(), service_manager=manager)

        assert rc == EXIT_RUNTIME
        assert out == ""
        assert "error[service_failed]: systemctl restart failed: boom" in err

    def test_no_server_answering_before_the_deadline_names_what_was_awaited(self) -> None:
        state = {"calls": 0}

        def info(_msg: dict) -> dict:
            state["calls"] += 1
            if state["calls"] == 1:
                return _server_info(111, 100.0)
            raise TimeoutError

        client = FakeServerClient(
            {"admin_restart": lambda _msg: {"type": "admin_restart_allowed"}, "server.info": info}
        )

        rc, out, err = _run(
            ["server", "restart"], client, service_manager=_FakeServiceManager(registered_pid=111)
        )

        assert rc == EXIT_RUNTIME
        assert out == ""
        assert "error[restart_timeout]: no restarted server answered server.info within" in err


class TestUnsupervisedServerRestart:
    def test_success_requires_a_later_start_time(self) -> None:
        harness = _ServerHarness(_server_info(333, 100.0), _server_info(333, 200.0))
        manager = _FakeServiceManager(registered_pid=999)

        rc, out, err = _run(["server", "restart"], harness.client(), service_manager=manager)

        assert rc == EXIT_OK
        assert harness.in_place_restart_requested is True
        assert manager.restart_calls == 0
        assert "server restarted in place (pid 333)" in out
        assert err == ""

    def test_unchanged_start_time_is_not_success(self) -> None:
        harness = _ServerHarness(_server_info(333, 100.0), _server_info(333, 100.0))

        rc, out, err = _run(["server", "restart"], harness.client())

        assert rc == EXIT_RUNTIME
        assert out == ""
        assert "error[restart_timeout]:" in err
        assert "started after the previous one" in err

    def test_server_without_identity_fields_is_not_confirmed(self) -> None:
        harness = _ServerHarness({"type": "server.info"}, {"type": "server.info"})

        rc, out, err = _run(["server", "restart"], harness.client())

        assert rc == EXIT_RUNTIME
        assert out == ""
        assert "a server reporting its pid and start time" in err


# REQ-PLATFORM-044 — service-registration actions never open a server connection
class _FakeServiceManager:
    """Records calls and returns canned results; raises when configured to."""

    def __init__(
        self, registered_pid: int | None = None, on_restart: Callable[[], None] | None = None
    ) -> None:
        self.registered_pid = registered_pid
        self.on_restart = on_restart
        self.on_reset_failure: Callable[[], None] | None = None
        self.pinned_workspace: Path | None = None
        self.restart_calls: int = 0
        self.restart_error: ServiceManagerError | None = None
        self.install_calls: list[str] = []
        self.install_workspaces: list[Path | None] = []
        self.install_environments: list[object | None] = []
        self.uninstall_calls: int = 0
        self.reset_failure_calls: int = 0
        self.logs_calls: list[int] = []
        self.install_error: ServiceManagerError | None = None
        self.uninstall_error: ServiceManagerError | None = None
        self.logs_error: ServiceManagerError | None = None
        self.status_result = ServiceStatus(
            installed=True, running=True, detail="Installed, running."
        )

    def install(
        self, exec_path: str, workspace: Path | None = None, environment: object | None = None
    ) -> str:
        self.install_environments.append(environment)
        self.install_calls.append(exec_path)
        self.install_workspaces.append(workspace)
        if self.install_error is not None:
            raise self.install_error
        return f"Installed at {exec_path}."

    def uninstall(self) -> str:
        self.uninstall_calls += 1
        if self.uninstall_error is not None:
            raise self.uninstall_error
        return "Removed."

    def status(self) -> ServiceStatus:
        return self.status_result

    def reset_failure(self) -> str:
        self.reset_failure_calls += 1
        if self.on_reset_failure is not None:
            self.on_reset_failure()
        return "Cleared the failed state and started the service."

    def restart(self) -> str:
        self.restart_calls += 1
        if self.restart_error is not None:
            raise self.restart_error
        if self.on_restart is not None:
            self.on_restart()
        return "Restarted."

    def definition_workspace(self) -> Path | None:
        return self.pinned_workspace

    def runs_process(self, pid: int) -> bool:
        return self.registered_pid is not None and pid == self.registered_pid

    def logs(self, lines: int) -> str:
        self.logs_calls.append(lines)
        if self.logs_error is not None:
            raise self.logs_error
        return f"last {lines} lines"


def _run_service(
    argv: list[str],
    manager: _FakeServiceManager,
    *,
    which: Callable[[str], str | None] | None = None,
) -> tuple[int, str, str]:
    args = _parse_argv(argv)
    stdout = io.StringIO()
    stderr = io.StringIO()
    patched_which = which or (lambda _name: "/opt/venv/bin/artalized-server")
    with mock.patch("artalized_cli.commands.server.shutil.which", patched_which):
        rc = server_command.run(
            args,
            Config(server_url="ws://127.0.0.1:65535"),
            stdout=stdout,
            stderr=stderr,
            service_manager_factory=lambda: manager,
        )
    return rc, stdout.getvalue(), stderr.getvalue()


class TestServiceInstall:
    def test_install_resolves_console_script_and_prints_result(self) -> None:
        manager = _FakeServiceManager()

        rc, out, err = _run_service(["server", "install"], manager)

        assert rc == EXIT_OK
        assert manager.install_calls == ["/opt/venv/bin/artalized-server"]
        assert "Installed at /opt/venv/bin/artalized-server." in out
        assert err == ""

    def test_install_missing_console_script_fails_without_calling_manager(self) -> None:
        manager = _FakeServiceManager()

        rc, out, err = _run_service(["server", "install"], manager, which=lambda _name: None)

        assert rc == EXIT_RUNTIME
        assert manager.install_calls == []
        assert "error[server_not_installed]:" in err

    def test_install_service_manager_error_surfaces_as_service_failed(self) -> None:
        manager = _FakeServiceManager()
        manager.install_error = ServiceManagerError("systemctl exploded")

        rc, out, err = _run_service(["server", "install"], manager)

        assert rc == EXIT_RUNTIME
        assert "error[service_failed]: systemctl exploded" in err

    def test_never_opens_a_server_connection(self) -> None:
        # A client_factory that would raise if ever called proves install/uninstall/status/logs
        # never touch the WebSocket path (unlike restart).
        def _forbidden_factory(_config: Config) -> FakeServerClient:
            raise AssertionError("service actions must never open a server connection")

        args = _parse_argv(["server", "install"])
        with mock.patch(
            "artalized_cli.commands.server.shutil.which",
            lambda _name: "/opt/venv/bin/artalized-server",
        ):
            rc = server_command.run(
                args,
                Config(server_url="ws://127.0.0.1:65535"),
                client_factory=_forbidden_factory,
                stdout=io.StringIO(),
                stderr=io.StringIO(),
                service_manager_factory=lambda: _FakeServiceManager(),
            )
        assert rc == EXIT_OK


class TestServiceUninstall:
    def test_uninstall_prints_result(self) -> None:
        manager = _FakeServiceManager()

        rc, out, err = _run_service(["server", "uninstall"], manager)

        assert rc == EXIT_OK
        assert manager.uninstall_calls == 1
        assert "Removed." in out

    def test_uninstall_service_manager_error_surfaces(self) -> None:
        manager = _FakeServiceManager()
        manager.uninstall_error = ServiceManagerError("nothing to remove")

        rc, out, err = _run_service(["server", "uninstall"], manager)

        assert rc == EXIT_RUNTIME
        assert "error[service_failed]: nothing to remove" in err


class TestServiceStatus:
    def test_status_prints_detail_and_exits_ok_even_when_not_installed(self) -> None:
        manager = _FakeServiceManager()
        manager.status_result = ServiceStatus(
            installed=False, running=False, detail="Not installed."
        )

        rc, out, err = _run_service(["server", "status"], manager)

        assert rc == EXIT_OK
        assert "Not installed." in out

    def test_status_prints_the_failure_state_and_last_error(self) -> None:
        manager = _FakeServiceManager()
        manager.status_result = ServiceStatus(
            installed=True,
            running=False,
            failed=True,
            detail=(
                "Installed, stopped (enabled). Failed: result start-limit-hit, exit status 1. "
                "Last error: ModuleNotFoundError: No module named 'artalized_pipeline'"
            ),
        )

        rc, out, err = _run_service(["server", "status"], manager)

        assert rc == EXIT_OK
        assert "Failed: result start-limit-hit" in out
        assert "Last error: ModuleNotFoundError: No module named 'artalized_pipeline'" in out


class _StartedOnDemand:
    """A registered service that is down: its server answers once the manager has started it."""

    def __init__(self, status: ServiceStatus, *, answers: bool = True) -> None:
        self.started = False
        self.manager = _FakeServiceManager(on_restart=self._start)
        self.manager.on_reset_failure = self._start
        self.manager.status_result = status
        self.dialled: list[str] = []
        self._answers = answers

    def _start(self) -> None:
        self.started = self._answers
        # A workspace-pinned service publishes where it listens only once it runs.
        record = dev_server_discovery.REGISTERED_SERVICE_CONFIG_PATH
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_text(json.dumps({"endpoint_port": 65533}))

    def client(self, config: Config) -> FakeServerClient:
        self.dialled.append(config.server_url)
        reachable = self.started and config.server_url == "ws://127.0.0.1:65533"
        return _UnreliableClient(
            {"server.info": lambda _msg: _server_info(222, 200.0)}, reachable=reachable
        )

    def restart(
        self,
        *options: str,
        source: str = SERVER_URL_SOURCE_REGISTERED_SERVICE,
        workspace: Path | None = None,
    ) -> tuple[int, str, str]:
        stdout = io.StringIO()
        stderr = io.StringIO()
        rc = server_command.run(
            _parse_argv([*options, "server", "restart"]),
            Config(
                server_url="ws://127.0.0.1:65534",
                server_url_source=source,
                workspace_path=str(workspace) if workspace is not None else None,
            ),
            client_factory=self.client,
            stdout=stdout,
            stderr=stderr,
            service_manager_factory=lambda: self.manager,
            restart_deadline_seconds=0.3,
            restart_poll_seconds=0.01,
        )
        return rc, stdout.getvalue(), stderr.getvalue()


class _UnreliableClient(FakeServerClient):
    def __init__(self, script: dict, *, reachable: bool) -> None:
        super().__init__(script)
        self._reachable = reachable

    async def connect(self, timeout: float = 5.0) -> None:
        await super().connect(timeout)
        if not self._reachable:
            self._status = ConnectionStatus.ERROR

    @property
    def error_message(self) -> str | None:
        return None if self._reachable else "connection refused"


_STOPPED = ServiceStatus(installed=True, running=False, detail="Installed, stopped.")
_FAILED = ServiceStatus(installed=True, running=False, failed=True, detail="Installed, stopped.")


class TestRestartWithoutAnAnsweringServer:
    """`server restart` starts a registered service that failed (REQ-BUG-017) or was stopped
    (REQ-PLATFORM-081), the last manual step of an upgrade by hand."""

    def test_failed_service_is_reset_and_restarted(self) -> None:
        service = _StartedOnDemand(_FAILED)

        rc, out, err = service.restart()

        assert (rc, err) == (EXIT_OK, "")
        assert service.manager.reset_failure_calls == 1
        assert "Cleared the failed state" in out
        assert "pid 222" in out

    def test_stopped_service_is_started_and_found_where_it_listens(self) -> None:
        service = _StartedOnDemand(_STOPPED)

        rc, out, err = service.restart()

        assert (rc, err) == (EXIT_OK, "")
        assert service.manager.restart_calls == 1
        assert service.manager.reset_failure_calls == 0
        assert "pid 222" in out

    @pytest.mark.parametrize("source", [SERVER_URL_SOURCE_DEV_JSON, SERVER_URL_SOURCE_ENV])
    def test_another_server_that_is_down_does_not_start_the_stopped_service(
        self, source: str, tmp_path: Path
    ) -> None:
        service = _StartedOnDemand(_STOPPED)
        service.manager.pinned_workspace = tmp_path / "pinned"

        rc, out, err = service.restart(source=source, workspace=tmp_path / "checkout")

        assert (rc, out) == (EXIT_RUNTIME, "")
        assert service.manager.restart_calls == 0
        assert "error[connection_failed]: connection refused" in err
        assert "artalized --registered server restart" in err

    def test_the_stopped_service_is_started_when_its_address_was_given(self) -> None:
        service = _StartedOnDemand(_STOPPED)
        record = dev_server_discovery.REGISTERED_SERVICE_CONFIG_PATH
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_text(json.dumps({"port": 65534}))

        assert service.restart(source=SERVER_URL_SOURCE_ENV)[0] == EXIT_OK

    def test_the_stopped_service_is_started_from_the_workspace_it_is_pinned_to(
        self, tmp_path: Path
    ) -> None:
        service = _StartedOnDemand(_STOPPED)
        service.manager.pinned_workspace = tmp_path

        rc, _out, _err = service.restart(source=SERVER_URL_SOURCE_DEV_JSON, workspace=tmp_path)

        assert rc == EXIT_OK

    def test_the_registered_option_starts_the_stopped_service(self) -> None:
        service = _StartedOnDemand(_STOPPED)

        assert service.restart("--registered", source=SERVER_URL_SOURCE_CONFIG_FILE)[0] == EXIT_OK

    @pytest.mark.parametrize("status", [_STOPPED, _FAILED])
    def test_a_started_service_that_never_answers_is_not_success(
        self, status: ServiceStatus
    ) -> None:
        rc, out, err = _StartedOnDemand(status, answers=False).restart()

        assert rc == EXIT_RUNTIME
        assert "pid" not in out
        assert "error[restart_timeout]:" in err

    def test_a_service_that_cannot_be_started_is_reported(self) -> None:
        service = _StartedOnDemand(_STOPPED)
        service.manager.restart_error = ServiceManagerError("systemctl restart failed: boom")

        rc, _out, err = service.restart()

        assert rc == EXIT_RUNTIME
        assert "error[service_failed]: systemctl restart failed: boom" in err

    @pytest.mark.parametrize(
        "status",
        [
            ServiceStatus(installed=False, running=False, detail="Not installed."),
            ServiceStatus(installed=True, running=True, detail="Installed, running."),
        ],
    )
    def test_without_a_stopped_service_the_connection_error_stays(
        self, status: ServiceStatus
    ) -> None:
        service = _StartedOnDemand(status)

        rc, out, err = service.restart()

        assert (rc, out) == (EXIT_RUNTIME, "")
        assert service.manager.restart_calls == 0
        assert service.manager.reset_failure_calls == 0
        assert "error[connection_failed]: connection refused" in err

    def test_a_server_that_listens_but_refuses_the_client_is_not_a_stopped_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(dev_server_discovery, "is_loopback_port_listening", lambda _port: True)
        service = _StartedOnDemand(_STOPPED)

        rc, _out, err = service.restart()

        assert rc == EXIT_RUNTIME
        assert service.manager.restart_calls == 0
        assert "error[connection_failed]:" in err

    @pytest.mark.parametrize("status", [_STOPPED, _FAILED])
    def test_a_service_stopped_by_a_running_upgrade_is_left_alone(
        self, status: ServiceStatus
    ) -> None:
        upgrades = dev_server_discovery.REGISTERED_SERVICE_CONFIG_PATH.parent / UPGRADE_DIRECTORY
        create_upgrade_marker(upgrades, "attempt", "2.0.0", "1.0.0")
        service = _StartedOnDemand(status)

        rc, _out, err = service.restart()

        assert rc == EXIT_RUNTIME
        assert service.started is False
        assert "error[upgrade_in_progress]:" in err
        assert "2.0.0" in err


class TestRestartWithoutAnEndpoint:
    """A stopped workspace-pinned service has withdrawn its endpoint, so none resolves."""

    @staticmethod
    def _main(monkeypatch: pytest.MonkeyPatch, service: _StartedOnDemand) -> int:
        def unresolved(**_options: object) -> Config:
            raise NoServerEndpointResolvedError("/somewhere")

        monkeypatch.setattr(app, "load_config", unresolved)
        monkeypatch.setattr(server_command, "build_service_manager", lambda: service.manager)
        monkeypatch.setattr(server_command, "_default_client_factory", service.client)
        return app.main(["server", "restart"])

    def test_the_stopped_service_is_started(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        service = _StartedOnDemand(_STOPPED)

        rc = self._main(monkeypatch, service)

        assert rc == EXIT_OK
        assert service.manager.restart_calls == 1
        assert "pid 222" in capsys.readouterr().out

    def test_without_a_registered_service_the_missing_endpoint_is_reported(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        service = _StartedOnDemand(
            ServiceStatus(installed=False, running=False, detail="Not installed.")
        )

        rc = self._main(monkeypatch, service)

        assert rc == 2
        assert "error[no_server_endpoint]:" in capsys.readouterr().err


class TestServiceLogs:
    def test_logs_defaults_to_50_lines(self) -> None:
        manager = _FakeServiceManager()

        rc, out, err = _run_service(["server", "logs"], manager)

        assert rc == EXIT_OK
        assert manager.logs_calls == [50]
        assert "last 50 lines" in out

    def test_logs_honors_explicit_lines_flag(self) -> None:
        manager = _FakeServiceManager()

        rc, out, err = _run_service(["server", "logs", "--lines", "10"], manager)

        assert rc == EXIT_OK
        assert manager.logs_calls == [10]

    def test_logs_service_manager_error_surfaces(self) -> None:
        manager = _FakeServiceManager()
        manager.logs_error = ServiceManagerError("journal unreadable")

        rc, out, err = _run_service(["server", "logs"], manager)

        assert rc == EXIT_RUNTIME
        assert "error[service_failed]: journal unreadable" in err


class TestServiceActionsHelpSurface:
    def test_server_help_lists_new_actions(self, capsys) -> None:
        parser = build_arg_parser()
        with pytest.raises(SystemExit):
            parser.parse_args(["server", "--help"])
        captured = capsys.readouterr()
        for action in ("install", "uninstall", "status", "logs"):
            assert action in captured.out


# Non-interactive context without --yes must refuse rather than block forever
class TestNonInteractiveRefusal:
    def test_warning_without_confirm_reader_and_no_tty_refuses(self, monkeypatch) -> None:
        client = FakeServerClient(
            {
                "admin_restart": lambda _msg: {
                    "type": "restart_warning",
                    "running_pipelines": [
                        {
                            "pipeline_id": "p1",
                            "name": "development",
                            "workspace_path": "/tmp/ws1",
                        }
                    ],
                },
                "server.info": lambda _msg: _server_info(10, 100.0),
            }
        )
        # Force the isatty() probe to claim no TTY without injecting a reader.
        monkeypatch.setattr("sys.stdin.isatty", lambda: False)

        rc, out, err = _run(["server", "restart"], client)

        assert rc == EXIT_RUNTIME
        assert out == ""
        assert "error[confirmation_required]: pass --yes" in err


class TestServerInfo:
    """REQ-CLI-035: a script reads the server's public API version through the CLI."""

    _INFO = {"type": "server.info", "public_api_version": "1.10.0-alpha", "server_pid": 7}

    def test_json_is_the_server_message_verbatim(self) -> None:
        import json

        client = FakeServerClient({"server.info": lambda _msg: self._INFO})

        rc, out, _err = _run(["server", "info", "--json"], client)

        assert rc == EXIT_OK
        assert json.loads(out) == self._INFO
        assert client.sent_requests == [{"type": "server.info"}]

    def test_default_output_names_the_public_api_version(self) -> None:
        client = FakeServerClient({"server.info": lambda _msg: self._INFO})

        rc, out, _err = _run(["server", "info"], client)

        assert rc == EXIT_OK and "1.10.0-alpha" in out

    def test_a_server_error_exits_non_zero(self) -> None:
        client = FakeServerClient({"server.info": lambda _msg: {"type": "error", "message": "no"}})

        rc, _out, err = _run(["server", "info"], client)

        assert rc == EXIT_OTHER_SERVER and "error[info_failed]" in err
