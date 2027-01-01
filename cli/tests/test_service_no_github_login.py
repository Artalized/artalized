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

"""A registered service needs no credential for the owner's GitHub login (REQ-SECURITY-015 AC-005).

The engine runs under the owner's account, so ``gh`` reaches the OS keyring on its own: the
generated service definitions on every OS carry no ``GH_TOKEN``, no login value and no ``gh``
invocation, and the workspace pinned at install stays in effect.
"""

import subprocess
from pathlib import Path

import pytest

from artalized_cli.service.environment import ServiceEnvironment
from artalized_cli.service.launchd import LaunchdServiceManager
from artalized_cli.service.systemd import SystemdUserServiceManager
from artalized_cli.service.windows_task import WindowsTaskServiceManager

_EXEC = "/opt/venv/bin/artalized-server"
_SHELL_PATH = "/home/user/.local/bin:/usr/local/bin:/usr/bin"
_SENTINEL_LOGIN = "sentinel-owner-login"
_FORBIDDEN = ("GH_TOKEN", "GITHUB_TOKEN", _SENTINEL_LOGIN, "gh auth", "gh api")


def _runner(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")


def _read_all(directory: Path) -> str:
    return "".join(path.read_text() for path in sorted(directory.rglob("*")) if path.is_file())


def _render_systemd(root: Path, workspace: Path) -> str:
    SystemdUserServiceManager(runner=_runner, unit_dir=root / "units").install(
        _EXEC, workspace=workspace, environment=ServiceEnvironment(path=_SHELL_PATH)
    )
    return _read_all(root / "units")


def _render_launchd(root: Path, workspace: Path) -> str:
    LaunchdServiceManager(
        runner=_runner, agents_dir=root / "agents", log_dir=root / "logs"
    ).install(_EXEC, workspace=workspace, environment=ServiceEnvironment(path=_SHELL_PATH))
    return _read_all(root / "agents") + _read_all(root / "logs")


def _render_windows(root: Path, workspace: Path) -> str:
    WindowsTaskServiceManager(runner=_runner, service_dir=root / "svc").install(
        _EXEC, workspace=workspace, environment=ServiceEnvironment(path=_SHELL_PATH)
    )
    return _read_all(root / "svc")


@pytest.mark.parametrize("render", [_render_systemd, _render_launchd, _render_windows])
def test_definition_installed_without_a_credential_carries_no_github_login_and_keeps_workspace(
    render, tmp_path: Path
) -> None:
    workspace = tmp_path / "pinned-workspace"
    workspace.mkdir()

    rendered = render(tmp_path / "root", workspace)

    assert str(workspace) in rendered
    assert [needle for needle in _FORBIDDEN if needle in rendered] == []
