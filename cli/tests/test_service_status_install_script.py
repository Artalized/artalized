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

"""scripts/install.sh reads the first line of `artalized server status` to learn whether the
service runs, was stopped or failed. This runs its own code on the line each backend writes."""

import os
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path

import pytest

from artalized_cli.service.base import ServiceManager
from artalized_cli.service.launchd import LaunchdServiceManager
from artalized_cli.service.systemd import SystemdUserServiceManager

_INSTALLER = Path(__file__).resolve().parents[2] / "scripts" / "install.sh"
_CALL_OF_MAIN = 'main "$@"\n'
_FAKE_ARTALIZED = """#!/bin/sh
case "$2" in
    status) printf '%s\\n' "$SERVICE_STATUS" ;;
    restart) echo restarted-by-installer ;;
esac
"""


def _systemd(state: str, directory: Path) -> ServiceManager:
    active_state = {"running": "active", "stopped": "inactive", "failed": "failed"}[state]
    answers = {
        "is-active": f"{active_state}\n",
        "is-enabled": "enabled\n",
        "show": f"ActiveState={active_state}\nResult=start-limit-hit\nExecMainStatus=1\n",
    }

    def run(argv: list[str], **_options: object) -> subprocess.CompletedProcess:
        return subprocess.CompletedProcess(argv, 0, stdout=answers.get(argv[2], ""), stderr="")

    return SystemdUserServiceManager(runner=run, unit_dir=directory)


def _launchd(state: str, directory: Path) -> ServiceManager:
    def run(argv: list[str], **_options: object) -> subprocess.CompletedProcess:
        output = "state = running\n" if state == "running" else "state = not running\n"
        return subprocess.CompletedProcess(argv, 0, stdout=output, stderr="")

    return LaunchdServiceManager(runner=run, agents_dir=directory, log_dir=directory)


@pytest.mark.parametrize("backend", [_systemd, _launchd])
@pytest.mark.parametrize(
    ("state", "restarted"), [("running", True), ("stopped", False), ("failed", True)]
)
def test_the_installer_understands_the_status_line_of_each_backend(
    backend: Callable[[str, Path], ServiceManager], state: str, restarted: bool, tmp_path: Path
) -> None:
    manager = backend(state, tmp_path / "service")
    manager.install("/opt/venv/bin/artalized-server")
    if backend is _launchd and state == "failed":
        (tmp_path / "service" / "server.failures").write_text("5 1\n")
    status = manager.status()
    assert (status.running, status.failed) == (state == "running", state == "failed")
    artalized = tmp_path / "artalized"
    artalized.write_text(_FAKE_ARTALIZED)
    artalized.chmod(0o755)
    script = _INSTALLER.read_text()
    assert script.endswith(_CALL_OF_MAIN)
    functions = script.removesuffix(_CALL_OF_MAIN)

    result = subprocess.run(
        [shutil.which("sh") or "/bin/sh", "-s"],
        input=f'{functions}\nuv() {{ printf "%s\\n" "$TOOL_BIN"; }}\nrestart_registered_service\n',
        env={**os.environ, "TOOL_BIN": str(tmp_path), "SERVICE_STATUS": status.detail},
        capture_output=True,
        text=True,
        check=True,
    )

    assert ("restarted-by-installer" in result.stdout) is restarted
    assert ("stays stopped" in result.stdout) is not restarted
