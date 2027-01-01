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

"""``artalized server status`` shows newer server versions and the last upgrade (REQ-PLATFORM-081)."""

import functools
import importlib.util
import io
import json
import os
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType

import pytest

from artalized_cli import server_updates
from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_OK
from artalized_cli.commands import server as server_command
from artalized_cli.config import Config
from artalized_cli.service import ServiceManagerError, ServiceStatus
from artalized_cli.service.launchd import LaunchdServiceManager
from artalized_cli.service.systemd import SystemdUserServiceManager
from artalized_cli.service.windows_task import WindowsTaskServiceManager
from artalized_pipeline.update_check import check_for_updates

_SITE_MODULE = Path(__file__).resolve().parents[2] / "pipeline" / "tests" / "_update_site.py"
# The real function, before conftest.py replaces it for the other tests.
_update_status_lines = server_updates.update_status_lines

_RUNNING = ServiceStatus(installed=True, running=True, detail="Installed, running (enabled).")
_STOPPED = ServiceStatus(installed=True, running=False, detail="Installed, stopped (enabled).")
_NOT_INSTALLED = ServiceStatus(installed=False, running=False, detail="Not installed.")
_UPGRADE_COMMAND = "uv tool install --upgrade artalized"


def _load_site_module() -> ModuleType:
    """Import the loopback site by path; the pipeline's tests are no installed package."""
    spec = importlib.util.spec_from_file_location("update_site_for_cli_tests", _SITE_MODULE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


_site_module = _load_site_module()
_PRIVATE_KEY, _PUBLIC_KEY = _site_module.key_pair()


class _Manager:
    def __init__(self, status: ServiceStatus, workspace: Path | None = None) -> None:
        self._status = status
        self._workspace = workspace

    def status(self) -> ServiceStatus:
        return self._status

    def definition_workspace(self) -> Path | None:
        return self._workspace

    def definition_environment(self) -> None:
        return None

    def runs_process(self, pid: int) -> bool:
        return pid == 4711


class _Host:
    """A server installed as a uv tool, its home directory and the site it asks."""

    def __init__(self, root: Path, site: object) -> None:
        self.site = site
        self.home = root / "home"
        self.record = self.home / ".artalized" / "registered-service.json"
        self.upgrade_directory = self.record.parent / "upgrade"
        self.upgrade_directory.mkdir(parents=True)
        #: Where the command runs: the workspace of a server started by hand.
        self.directory = root / "project"
        (self.directory / ".artalized").mkdir(parents=True)
        (self.directory / ".git").write_text("gitdir: /elsewhere\n")
        self.prefix = root / "tools" / "artalized"
        self.site_packages = self.prefix / "lib" / "python3.12" / "site-packages"
        dist_info = self.site_packages / "artalized-0.1.0.dist-info"
        dist_info.mkdir(parents=True)
        (dist_info / "METADATA").write_text(
            "Metadata-Version: 2.1\nName: artalized\nVersion: 0.1.0\n"
        )
        self.use_index(f"{site.base_url}/simple")
        self.write_record()
        (self.directory / ".artalized" / "dev.json").write_text(json.dumps(self.runtime()))

    def use_index(self, url: str) -> None:
        (self.prefix / "uv-receipt.toml").write_text(
            '[tool]\nrequirements = [{ name = "artalized" }]\n'
            f'\n[tool.options]\nindex-url = "{url}"\n'
        )

    def runtime(self) -> dict:
        return {
            "server_version": "0.1.0",
            "server_pid": os.getpid(),
            "server_install_path": str(self.site_packages),
        }

    def write_record(self, **fields: object) -> None:
        self.record.write_text(json.dumps({"port": 8765, **self.runtime(), **fields}))

    def status(
        self,
        monkeypatch: pytest.MonkeyPatch,
        status: ServiceStatus = _RUNNING,
        workspace: Path | None = None,
        start: Path | None = None,
    ) -> str:
        check = functools.partial(
            check_for_updates, manifest_url=self.site.manifest_url, public_key=_PUBLIC_KEY
        )
        monkeypatch.setattr(
            server_command,
            "update_status_lines",
            functools.partial(_update_status_lines, start=start or self.directory, check=check),
        )
        stdout = io.StringIO()
        code = server_command.run(
            build_arg_parser().parse_args(["server", "status"]),
            Config(server_url="ws://127.0.0.1:65535"),
            stdout=stdout,
            stderr=io.StringIO(),
            service_manager_factory=lambda: _Manager(status, workspace),
            registered_service_record_path=self.record,
        )
        assert code == EXIT_OK
        output = stdout.getvalue()
        assert output.startswith(status.detail), "install.sh reads the first line"
        return output


@pytest.fixture
def host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Host]:
    for name in [name for name in os.environ if name.startswith(("UV_", "PIP_"))]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "home" / "config"))
    monkeypatch.setenv("XDG_CONFIG_DIRS", str(tmp_path / "home" / "system"))
    with _site_module.update_site() as site:
        site.serve_json_index("/simple", [_site_module.wheel("0.2.0")])
        site.serve_manifest(_PRIVATE_KEY)
        yield _Host(tmp_path, site)


@pytest.fixture
def outbound(monkeypatch: pytest.MonkeyPatch) -> list:
    """Refuses and records every name lookup and connection."""
    attempts: list = []

    def refuse(*arguments: object, **_options: object) -> None:
        attempts.append(arguments)
        raise OSError("no request is allowed in this test")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket.socket, "connect_ex", refuse)
    monkeypatch.setattr(socket, "getaddrinfo", refuse)
    return attempts


def _write_result(host: _Host, **fields: object) -> None:
    result = {
        "attempt_id": "a1",
        "previous_version": "0.1.0",
        "target_version": "0.2.0",
        "outcome": "rollback_failed",
        "error": "the install command ended with exit code 2",
        "rollback_error": "the previous version did not answer in 120 seconds",
        "manual_steps": ["uv tool install artalized==0.1.0", "artalized server restart"],
        "finished_at": "2026-12-24T10:00:00Z",
        **fields,
    }
    (host.upgrade_directory / "last-result.json").write_text(json.dumps(result))


def _workspace(root: Path, server_json: str) -> Path:
    workspace = root / "my workspace"
    (workspace / ".artalized").mkdir(parents=True)
    (workspace / ".git").write_text("gitdir: /elsewhere\n")
    (workspace / ".artalized" / "server.json").write_text(server_json)
    return workspace


# --- newer versions -------------------------------------------------------------------------


@pytest.mark.parametrize("status", [_RUNNING, _STOPPED, _NOT_INSTALLED])
def test_a_newer_version_is_shown_with_its_api_major_and_the_command(host, monkeypatch, status):
    output = host.status(monkeypatch, status)
    assert "Server version 0.1.0 (uv-tool)" in output
    assert _UPGRADE_COMMAND in output
    assert "Newest server version: 0.2.0 (public API major 2)" in output


def test_a_current_server_is_told_so_without_upgrade_steps(host, monkeypatch):
    host.site.serve_json_index("/simple", [_site_module.wheel("0.1.0")])
    output = host.status(monkeypatch)
    assert "No newer server version is available." in output
    assert _UPGRADE_COMMAND not in output


def test_a_failing_index_keeps_the_exit_code_and_shows_the_manual_steps(host, monkeypatch):
    host.site.serve_status("/simple/artalized/", 503)
    output = host.status(monkeypatch)
    assert "Update check unavailable: " in output
    assert _UPGRADE_COMMAND in output


def test_a_slow_index_does_not_hold_up_the_status(host, monkeypatch):
    with socket.create_server(("127.0.0.1", 0)) as silent:
        host.use_index(f"http://127.0.0.1:{silent.getsockname()[1]}/simple")
        monkeypatch.setattr(server_updates, "CHECK_TIMEOUT_SECONDS", 0.3)
        started = time.monotonic()
        output = host.status(monkeypatch)
        assert time.monotonic() - started < 3
    assert "Update check unavailable: " in output


def test_an_unexpected_error_never_breaks_the_status(host, monkeypatch):
    def broken(_directory: Path) -> None:
        raise RuntimeError("https://user:secret@index.example/simple")

    monkeypatch.setattr(server_updates, "read_last_upgrade", broken)
    output = host.status(monkeypatch)
    assert "Update check unavailable: unexpected RuntimeError" in output
    assert "secret" not in output


def test_index_credentials_are_not_printed(host, monkeypatch):
    host.use_index(host.site.base_url.replace("://", "://user:s3cret@") + "/simple?token=t0ken")
    output = host.status(monkeypatch)
    assert "Newest server version: 0.2.0" in output
    assert "s3cret" not in output and "t0ken" not in output


# --- the setting that switches the check off ------------------------------------------------


@pytest.mark.parametrize("server_json", ['{"update_check": false}', "not json"])
@pytest.mark.parametrize("found_by", ["definition", "record", "directory"])
def test_no_request_leaves_when_the_workspace_switches_it_off(
    host, monkeypatch, outbound, tmp_path, server_json, found_by
):
    # A stopped pinned service withdraws its record, so only its definition names the workspace.
    workspace = _workspace(tmp_path, server_json)
    (workspace / ".artalized" / "dev.json").write_text(json.dumps(host.runtime()))
    _write_result(host)
    if found_by == "record":
        host.write_record(pinned_workspace=str(workspace))
    output = host.status(
        monkeypatch,
        _NOT_INSTALLED if found_by == "directory" else _STOPPED,
        workspace=workspace if found_by == "definition" else None,
        start=workspace if found_by == "directory" else None,
    )
    assert outbound == []
    assert "Server version 0.1.0 (uv-tool)" in output
    assert "The update check is switched off on this server." in output
    assert _UPGRADE_COMMAND in output
    assert "Last upgrade" in output


def test_no_request_leaves_when_the_registered_service_switches_it_off(host, monkeypatch, outbound):
    host.write_record(update_check=False)
    assert "The update check is switched off on this server." in host.status(monkeypatch)
    assert outbound == []


# --- upgrades -------------------------------------------------------------------------------


@pytest.mark.parametrize("status", [_STOPPED, _NOT_INSTALLED])
def test_a_failed_rollback_shows_both_errors_and_the_command(host, monkeypatch, status):
    _write_result(host)
    output = host.status(monkeypatch, status)
    assert "the install command ended with exit code 2" in output
    assert "the previous version did not answer in 120 seconds" in output
    assert "uv tool install artalized==0.1.0" in output


@pytest.mark.parametrize(
    ("outcome", "expected"),
    [
        ("succeeded", "Last upgrade: 0.1.0 to 0.2.0 succeeded"),
        ("rolled_back", "Last upgrade: 0.1.0 to 0.2.0 failed, 0.1.0 was put back"),
        ("not_started", "Last upgrade: 0.1.0 to 0.2.0 did not start"),
    ],
)
def test_the_other_outcomes_are_told_apart(host, monkeypatch, outcome, expected):
    _write_result(host, outcome=outcome, rollback_error=None)
    assert expected in host.status(monkeypatch)


@pytest.mark.parametrize("content", ["not json", "[]", "{}", '{"outcome": "other"}'])
def test_a_malformed_result_is_left_out(host, monkeypatch, content):
    (host.upgrade_directory / "last-result.json").write_text(content)
    output = host.status(monkeypatch)
    assert "Last upgrade" not in output
    assert "Newest server version: 0.2.0" in output


@pytest.mark.parametrize(("seconds_left", "shown"), [(60, True), (-1, False)])
def test_only_a_live_marker_counts_as_an_upgrade_in_progress(
    host, monkeypatch, seconds_left, shown
):
    marker = {
        "attempt_id": "a1",
        "target_version": "0.2.0",
        "previous_version": "0.1.0",
        "phase": "install",
        "deadline": time.time() + seconds_left,
        "claimed": True,
    }
    (host.upgrade_directory / "in-progress.json").write_text(json.dumps(marker))
    output = host.status(monkeypatch)
    assert ("An upgrade from 0.1.0 to 0.2.0 is in progress (install)." in output) is shown


# --- whether a process is the registered service --------------------------------------------


def _registered_service(factory, pid: int) -> dict:
    stdout = io.StringIO()
    code = server_command.run(
        build_arg_parser().parse_args(["server", "registered-service", "--pid", str(pid)]),
        Config(server_url="ws://127.0.0.1:65535"),
        stdout=stdout,
        service_manager_factory=factory,
    )
    assert code == EXIT_OK
    return json.loads(stdout.getvalue())


def test_the_hidden_action_tells_whether_a_pid_is_the_registered_service() -> None:
    def unsupported() -> None:
        raise ServiceManagerError("no backend")

    assert _registered_service(lambda: _Manager(_RUNNING), 4711) == {"registered_service": True}
    assert _registered_service(lambda: _Manager(_RUNNING), 4712) == {"registered_service": False}
    assert _registered_service(lambda: _Manager(_STOPPED), 4711) == {"registered_service": False}
    assert _registered_service(unsupported, 4711) == {"registered_service": False}


def test_the_hidden_action_is_not_in_the_help(capsys) -> None:
    with pytest.raises(SystemExit):
        build_arg_parser().parse_args(["server", "--help"])
    shown = capsys.readouterr().out
    assert "uninstall" in shown
    assert "registered-service" not in shown


@pytest.mark.parametrize("backend", ["systemd", "launchd", "windows"])
def test_the_installed_definition_names_its_workspace(tmp_path: Path, backend: str) -> None:
    def run(command: list[str], **_options: object) -> subprocess.CompletedProcess:
        return subprocess.CompletedProcess(command, 0, stdout="ActiveState=active\n", stderr="")

    manager = {
        "systemd": lambda: SystemdUserServiceManager(runner=run, unit_dir=tmp_path / "units"),
        "launchd": lambda: LaunchdServiceManager(
            runner=run, agents_dir=tmp_path / "agents", log_dir=tmp_path / "logs"
        ),
        "windows": lambda: WindowsTaskServiceManager(runner=run, service_dir=tmp_path / "task"),
    }[backend]()
    workspace = tmp_path / "100% my work"
    assert manager.definition_workspace() is None
    manager.install("/opt/bin/artalized-server", workspace)
    assert manager.definition_workspace() == workspace
    manager.install("/opt/bin/artalized-server", None)
    assert manager.definition_workspace() is None


def test_a_development_server_is_read_from_the_shared_environment_of_its_checkout(tmp_path):
    """scripts/dev-setup.sh installs the server into the checkout's root environment."""
    server = tmp_path / "checkout" / "server"
    server.mkdir(parents=True)
    (server / "pyproject.toml").write_text("[project]\n")
    shared = tmp_path / "checkout" / ".venv"
    shared.mkdir()

    assert server_updates._environment_of(str(server)) == shared

    (server / ".venv").mkdir()
    assert server_updates._environment_of(str(server)) == server / ".venv"
