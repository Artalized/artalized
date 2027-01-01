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

"""REQ-PLATFORM-078 AC-006: a registered server runs pipelines as the foreground server does.

A real server runs under a real, throwaway ``systemd --user`` unit that ``artalized server
install`` generated. The service manager's own environment lacks this shell's PATH entry and the
named credential, exactly as on a headless machine, an SSH-only machine or a linger-started
service after a reboot. The server must still resolve the executable that lives only in the
install shell's PATH and receive the credential. With the recorded PATH and the
environment-file reference removed from the generated unit, the server shows the original symptom:
it resolves neither.

The test never touches the operator's own ``artalized-server`` unit or ``~/.artalized``. It is
skipped when no systemd user manager is reachable.
"""

import io
import os
import shutil
import stat
import subprocess
import tempfile
import uuid
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import server as server_command
from artalized_cli.commands.server import EXIT_OK
from artalized_cli.config import Config
from artalized_cli.service.systemd import SystemdUserServiceManager

from .systemd_harness import (
    USER_UNIT_DIR,
    free_port,
    main_pid,
    process_environment,
    server_python,
    systemd_user_manager_available,
    wait_until_serving,
    write_launcher,
)

_CREDENTIAL_NAME = "REQ_PLATFORM_078_TOKEN"
_CREDENTIAL_VALUE = "value-only-the-install-shell-knows"

pytestmark = pytest.mark.skipif(
    not systemd_user_manager_available(), reason="no reachable systemd user manager"
)


class _RegisteredService:
    """One throwaway registered service: its unit, install shell and the executable it needs."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        server_python()
        self.unit_name = f"artalized-server-req-platform-078-{uuid.uuid4().hex[:8]}.service"
        self.tmp_path = tmp_path
        self.port = free_port()
        self.tool_name = f"artalized-probe-tool-{uuid.uuid4().hex[:8]}"
        self.tool_dir = tmp_path / "install-shell-bin"
        self.env_file = tmp_path / "state" / "service.env"
        home = tmp_path / "home"
        home.mkdir()
        launcher = tmp_path / "launch-server.sh"
        write_launcher(launcher, home=home, port=self.port)
        self.launcher = launcher
        self.manager = SystemdUserServiceManager(unit_name=self.unit_name)

        self._write_tool()
        # `install` enables lingering for $USER; a throwaway unit must not change that setting.
        monkeypatch.delenv("USER", raising=False)
        monkeypatch.delenv("LOGNAME", raising=False)
        monkeypatch.delenv("ARTALIZED_SANDBOX", raising=False)
        # The install shell: its PATH holds the tool's directory and it exports the credential.
        monkeypatch.setenv("PATH", f"{self.tool_dir}{os.pathsep}{os.environ['PATH']}")
        monkeypatch.setenv(_CREDENTIAL_NAME, _CREDENTIAL_VALUE)
        # The launcher lives under the system temporary directory, which install refuses.
        monkeypatch.setattr(tempfile, "gettempdir", lambda: str(tmp_path / "unused-system-tmp"))
        real_which = shutil.which

        def which(name: str, *args: object, **kwargs: object) -> str | None:
            # `shutil.which` is one shared function: only the server lookup is redirected.
            if name == "artalized-server":
                return str(launcher)
            return real_which(name, *args, **kwargs)

        monkeypatch.setattr(shutil, "which", which)

    def _write_tool(self) -> None:
        self.tool_dir.mkdir()
        tool = self.tool_dir / self.tool_name
        tool.write_text("#!/bin/sh\n")
        tool.chmod(tool.stat().st_mode | stat.S_IXUSR)

    def manager_environment(self) -> str:
        return subprocess.run(
            ["systemctl", "--user", "show-environment"], capture_output=True, text=True, check=True
        ).stdout

    def install(self) -> str:
        stdout, stderr = io.StringIO(), io.StringIO()
        exit_code = server_command.run(
            build_arg_parser().parse_args(["server", "install", "--credential", _CREDENTIAL_NAME]),
            Config(server_url=f"ws://127.0.0.1:{self.port}"),
            stdout=stdout,
            stderr=stderr,
            service_manager_factory=lambda: self.manager,
            service_env_path=self.env_file,
        )
        assert (exit_code, stderr.getvalue()) == (EXIT_OK, "")
        wait_until_serving(self.port)
        return stdout.getvalue()

    def unit_path(self) -> Path:
        return USER_UNIT_DIR / self.unit_name

    def strip_environment_from_unit(self) -> None:
        """Remove the recorded PATH and the environment-file reference, then restart the unit."""
        kept = [
            line
            for line in self.unit_path().read_text().splitlines(keepends=True)
            if not line.startswith(("Environment=", "EnvironmentFile="))
        ]
        self.unit_path().write_text("".join(kept))
        self.manager.restart()
        wait_until_serving(self.port)

    def server_environment(self) -> dict[str, str]:
        return process_environment(main_pid(self.unit_name))

    def resolves_tool(self, environment: dict[str, str]) -> bool:
        return shutil.which(self.tool_name, path=environment.get("PATH", "")) is not None

    def remove(self) -> None:
        if self.unit_path().exists():
            self.manager.uninstall()
        subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True)
        subprocess.run(["systemctl", "--user", "reset-failed", self.unit_name], capture_output=True)


@pytest.fixture
def service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    registered = _RegisteredService(tmp_path, monkeypatch)
    yield registered
    registered.remove()


def test_the_service_managers_environment_lacks_the_install_shell_setup(
    service: _RegisteredService,
) -> None:
    environment = service.manager_environment()

    assert str(service.tool_dir) not in environment
    assert _CREDENTIAL_NAME not in environment


def test_the_registered_server_resolves_the_executable_and_receives_the_credential(
    service: _RegisteredService,
) -> None:
    output = service.install()

    environment = service.server_environment()
    unit_text = service.unit_path().read_text()
    assert service.resolves_tool(environment)
    assert environment[_CREDENTIAL_NAME] == _CREDENTIAL_VALUE
    assert _CREDENTIAL_VALUE not in unit_text
    assert stat.S_IMODE(service.env_file.stat().st_mode) == 0o600
    assert str(service.env_file) in output


def test_without_the_recorded_path_and_environment_file_the_original_symptom_returns(
    service: _RegisteredService,
) -> None:
    service.install()

    service.strip_environment_from_unit()

    environment = service.server_environment()
    assert not service.resolves_tool(environment)
    assert _CREDENTIAL_NAME not in environment
