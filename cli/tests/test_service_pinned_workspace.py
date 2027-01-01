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
"""REQ-PLATFORM-072: `server install --workspace` pins the service on all three backends."""

import io
import json
import plistlib
import subprocess
from pathlib import Path
from unittest import mock

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_OK, EXIT_RUNTIME
from artalized_cli.commands import server as server_command
from artalized_cli.config import Config
from artalized_cli.service.launchd import LaunchdServiceManager
from artalized_cli.service.systemd import UNIT_NAME, SystemdUserServiceManager
from artalized_cli.service.windows_task import WindowsTaskServiceManager

_EXEC = "/opt/venv/bin/artalized-server"


class _Runner:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def __call__(self, argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
        self.calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")


_READ_ONLY_COMMANDS = (("systemctl", "--user", "show"), ("schtasks", "/query"))


def _mutating_calls(runner: _Runner) -> list[list[str]]:
    """The calls that change service state; failure-state queries are read-only."""
    return [
        call
        for call in runner.calls
        if not any(tuple(call[: len(prefix)]) == prefix for prefix in _READ_ONLY_COMMANDS)
    ]


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "my workspace"
    root.mkdir()
    (root / ".git").mkdir()
    (root / ".git" / "HEAD").touch()
    return root


def test_systemd_unit_starts_the_server_with_config_dir(tmp_path: Path, workspace: Path) -> None:
    manager = SystemdUserServiceManager(runner=_Runner(), unit_dir=tmp_path / "units")

    manager.install(_EXEC, workspace)

    unit = (tmp_path / "units" / UNIT_NAME).read_text()
    assert f'ExecStart={_EXEC} --restart-on-upgrade --config-dir "{workspace}"' in unit
    assert "WorkingDirectory=%h" in unit


def test_systemd_unpinned_install_is_unchanged(tmp_path: Path) -> None:
    manager = SystemdUserServiceManager(runner=_Runner(), unit_dir=tmp_path / "units")

    manager.install(_EXEC)

    assert (
        f"ExecStart={_EXEC} --restart-on-upgrade\n" in (tmp_path / "units" / UNIT_NAME).read_text()
    )


def test_systemd_reinstall_same_workspace_changes_nothing(tmp_path: Path, workspace: Path) -> None:
    runner = _Runner()
    manager = SystemdUserServiceManager(runner=runner, unit_dir=tmp_path / "units")
    manager.install(_EXEC, workspace)
    runner.calls.clear()

    manager.install(_EXEC, workspace)

    assert _mutating_calls(runner) == []


def test_systemd_reinstall_different_workspace_replaces_value_and_restarts(
    tmp_path: Path, workspace: Path
) -> None:
    runner = _Runner()
    manager = SystemdUserServiceManager(runner=runner, unit_dir=tmp_path / "units")
    manager.install(_EXEC, workspace)
    other = tmp_path / "other"
    other.mkdir()
    (other / ".git").mkdir()
    (other / ".git" / "HEAD").touch()
    runner.calls.clear()

    manager.install(_EXEC, other)

    unit = (tmp_path / "units" / UNIT_NAME).read_text()
    assert str(other) in unit
    assert str(workspace) not in unit
    assert ["systemctl", "--user", "restart", UNIT_NAME] in runner.calls


def test_launchd_plist_passes_config_dir(tmp_path: Path, workspace: Path) -> None:
    agents = tmp_path / "agents"
    manager = LaunchdServiceManager(runner=_Runner(), agents_dir=agents, log_dir=tmp_path / "logs")

    manager.install(_EXEC, workspace)

    plist = plistlib.loads((next(agents.glob("*.plist"))).read_bytes())
    wrapper = (tmp_path / "logs" / "launch-server.sh").read_text()
    assert plist["ProgramArguments"] == ["/bin/sh", str(tmp_path / "logs" / "launch-server.sh")]
    assert f"{_EXEC} --restart-on-upgrade --config-dir '{workspace}'" in wrapper


def test_launchd_reinstall_same_workspace_changes_nothing(tmp_path: Path, workspace: Path) -> None:
    runner = _Runner()
    manager = LaunchdServiceManager(
        runner=runner, agents_dir=tmp_path / "agents", log_dir=tmp_path / "logs"
    )
    manager.install(_EXEC, workspace)
    runner.calls.clear()

    manager.install(_EXEC, workspace)

    assert _mutating_calls(runner) == []


def test_windows_wrapper_passes_config_dir(tmp_path: Path, workspace: Path) -> None:
    service_dir = tmp_path / "svc"
    manager = WindowsTaskServiceManager(runner=_Runner(), service_dir=service_dir)

    manager.install(_EXEC, workspace)

    wrapper = (service_dir / "artalized-server.cmd").read_text()
    assert f'"{_EXEC}" --config-dir "{workspace}"' in wrapper


def test_windows_reinstall_same_workspace_changes_nothing(tmp_path: Path, workspace: Path) -> None:
    runner = _Runner()
    manager = WindowsTaskServiceManager(runner=runner, service_dir=tmp_path / "svc")
    manager.install(_EXEC, workspace)
    runner.calls.clear()

    manager.install(_EXEC, workspace)

    assert _mutating_calls(runner) == []


class _RecordingManager:
    def __init__(self) -> None:
        self.installed_with: list[Path | None] = []

    def install(
        self, exec_path: str, workspace: Path | None = None, environment: object | None = None
    ) -> str:
        self.installed_with.append(workspace)
        return "installed"


def _install(argv: list[str], manager: _RecordingManager) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    with mock.patch("artalized_cli.commands.server.shutil.which", lambda _n: _EXEC):
        code = server_command.run(
            build_arg_parser().parse_args(argv),
            Config(server_url="ws://127.0.0.1:65535"),
            stdout=stdout,
            stderr=stderr,
            service_manager_factory=lambda: manager,
        )
    return code, stdout.getvalue(), stderr.getvalue()


def test_install_workspace_is_resolved_and_passed_to_the_manager(workspace: Path) -> None:
    manager = _RecordingManager()

    code, _out, _err = _install(["server", "install", "--workspace", str(workspace)], manager)

    assert code == EXIT_OK
    assert manager.installed_with == [workspace.resolve()]


def test_install_missing_workspace_fails_before_registering_and_names_the_path(
    tmp_path: Path,
) -> None:
    manager = _RecordingManager()
    missing = tmp_path / "nope"

    code, _out, err = _install(["server", "install", "--workspace", str(missing)], manager)

    assert code == EXIT_RUNTIME
    assert str(missing) in err
    assert manager.installed_with == []


def test_install_non_git_directory_fails_before_registering_and_names_the_path(
    tmp_path: Path,
) -> None:
    manager = _RecordingManager()
    plain = tmp_path / "plain"
    plain.mkdir()

    code, _out, err = _install(["server", "install", "--workspace", str(plain)], manager)

    assert code == EXIT_RUNTIME
    assert str(plain) in err
    assert manager.installed_with == []


def test_install_accepts_a_worktree_style_git_file(tmp_path: Path) -> None:
    manager = _RecordingManager()
    worktree = tmp_path / "wt"
    worktree.mkdir()
    (worktree / ".git").write_text("gitdir: /elsewhere\n")

    code, _out, _err = _install(["server", "install", "--workspace", str(worktree)], manager)

    assert code == EXIT_OK


def test_status_reports_the_pinned_workspace_from_the_published_record(tmp_path: Path) -> None:
    from artalized_cli.service.base import ServiceStatus

    record = tmp_path / "registered-service.json"
    record.write_text(json.dumps({"pinned_workspace": "/work/space", "endpoint_port": 5555}))

    class _Manager:
        def status(self) -> ServiceStatus:
            return ServiceStatus(installed=True, running=True, detail="Installed, running.")

    stdout = io.StringIO()
    code = server_command.run(
        build_arg_parser().parse_args(["server", "status"]),
        Config(server_url="ws://127.0.0.1:65535"),
        stdout=stdout,
        stderr=io.StringIO(),
        service_manager_factory=lambda: _Manager(),
        registered_service_record_path=record,
    )

    assert code == EXIT_OK
    assert "Pinned workspace: /work/space" in stdout.getvalue()
