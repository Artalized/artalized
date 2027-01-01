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

"""Shared harness for integration tests that run a real server under a throwaway systemd unit.

The unit has a unique name, is removed afterwards, and a throwaway ``HOME`` that is also the working
directory keeps the server's state out of the real one. Callers skip when no systemd user manager is reachable.
"""

import importlib.util
import shutil
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
STARTUP_TIMEOUT_SECONDS = 30
USER_UNIT_DIR = Path.home() / ".config" / "systemd" / "user"


def systemd_user_manager_available() -> bool:
    if shutil.which("systemctl") is None:
        return False
    result = subprocess.run(
        ["systemctl", "--user", "show-environment"], capture_output=True, text=True
    )
    return result.returncode == 0


def server_python() -> str:
    candidate = REPO_ROOT / "server" / ".venv" / "bin" / "python"
    if candidate.exists():
        return str(candidate)
    if importlib.util.find_spec("artalized_server") is not None:
        return sys.executable
    pytest.skip("no server interpreter: run `cd server && uv sync` to create server/.venv")


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def write_launcher(path: Path, *, home: Path, port: int, server_arguments: str = "") -> None:
    """The unit's ExecStart: ``exec`` keeps the server as the unit's main process.

    ``server_arguments`` is appended to the command as shell text, so ``"$@"`` passes on the
    arguments the unit itself gives, such as the pinned workspace. The unit starts in the operator's
    real home directory, and a server takes its state from the workspace it starts in, so the
    launcher changes to the throwaway home first.
    """
    path.write_text(
        "#!/bin/sh\n"
        f'export HOME="{home}"\n'
        f'cd "{home}" || exit 1\n'
        f'exec "{server_python()}" -u -m artalized_server --host 127.0.0.1 --port {port} '
        f'--artalized-root "{REPO_ROOT}" {server_arguments}\n'
    )
    path.chmod(0o755)


def main_pid(unit_name: str) -> int:
    result = subprocess.run(
        ["systemctl", "--user", "show", unit_name, "--property=MainPID", "--value"],
        capture_output=True,
        text=True,
        check=True,
    )
    return int(result.stdout.strip())


def process_environment(pid: int) -> dict[str, str]:
    raw = Path(f"/proc/{pid}/environ").read_bytes().decode()
    return dict(entry.partition("=")[::2] for entry in raw.split("\0") if entry)


def wait_until_serving(port: int) -> None:
    deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api", timeout=2) as response:
                if response.status == 200:
                    return
        except (urllib.error.URLError, OSError):
            time.sleep(0.2)
    raise AssertionError(f"the throwaway service never answered on port {port}")
