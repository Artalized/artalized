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

"""REQ-BUG-019: ``artalized server restart`` replaces a registered service's process.

A real server runs under a real, throwaway ``systemd --user`` unit. A drop-in changes one of the
unit's environment variables after the unit started; ``artalized server restart`` must then give
the service a new process that carries the new value. Before the fix the restart re-executed the
server in place (same pid, environment inherited from the old process) and the CLI still printed
success, so the changed drop-in was never picked up.

The test never touches the operator's own ``artalized-server`` unit: the unit has a unique name,
is removed afterwards, and a throwaway ``HOME`` keeps the server's state out of the real one. It
is skipped when no systemd user manager is reachable.
"""

import argparse
import io
import shutil
import subprocess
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

_PROBE_VARIABLE = "REQ_BUG_019_PROBE"


def _write_dropin(dropin_dir: Path, value: str) -> None:
    dropin_dir.mkdir(parents=True, exist_ok=True)
    (dropin_dir / "environment.conf").write_text(
        f"[Service]\nEnvironment={_PROBE_VARIABLE}={value}\n"
    )


def _restart_args() -> argparse.Namespace:
    return build_arg_parser().parse_args(["server", "restart"])


@pytest.mark.skipif(
    not systemd_user_manager_available(), reason="no reachable systemd user manager"
)
def test_restart_gives_the_service_a_new_process_with_the_changed_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server_python()
    # `install` enables lingering for $USER; a throwaway unit must not change that account setting.
    monkeypatch.delenv("USER", raising=False)
    monkeypatch.delenv("LOGNAME", raising=False)
    monkeypatch.delenv("ARTALIZED_SANDBOX", raising=False)
    unit_name = f"artalized-server-req-bug-019-{uuid.uuid4().hex[:8]}.service"
    dropin_dir = USER_UNIT_DIR / f"{unit_name}.d"
    home = tmp_path / "home"
    home.mkdir()
    port = free_port()
    launcher = tmp_path / "launch-server.sh"
    write_launcher(launcher, home=home, port=port)
    manager = SystemdUserServiceManager(unit_name=unit_name)

    try:
        _write_dropin(dropin_dir, "old")
        manager.install(str(launcher))
        wait_until_serving(port)
        original_pid = main_pid(unit_name)
        assert process_environment(original_pid)[_PROBE_VARIABLE] == "old"

        # Changed after the unit started and deliberately not reloaded: only the restart may
        # make systemd read it.
        _write_dropin(dropin_dir, "new")

        stdout = io.StringIO()
        stderr = io.StringIO()
        exit_code = server_command.run(
            _restart_args(),
            Config(server_url=f"ws://127.0.0.1:{port}"),
            stdout=stdout,
            stderr=stderr,
            service_manager_factory=lambda: manager,
        )

        new_pid = main_pid(unit_name)
        assert (exit_code, stderr.getvalue()) == (EXIT_OK, "")
        assert new_pid != original_pid
        assert f"pid {original_pid} -> {new_pid}" in stdout.getvalue()
        assert process_environment(new_pid)[_PROBE_VARIABLE] == "new"
    finally:
        if (USER_UNIT_DIR / unit_name).exists():
            manager.uninstall()
        shutil.rmtree(dropin_dir, ignore_errors=True)
        subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True)
        subprocess.run(["systemctl", "--user", "reset-failed", unit_name], capture_output=True)
