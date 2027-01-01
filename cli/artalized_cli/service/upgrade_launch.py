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

"""Writes the plan of a server upgrade and starts the supervisor that carries it out.

The supervisor stops or restarts the service, so it must not be a part of it. systemd ends every
process in the control group of a unit, whatever its session, so on Linux it gets a transient unit
of its own. launchd ends the process group of an agent, so on macOS a new session is enough. On
Windows it runs as a scheduled task.

It runs a copy of `upgrade_supervisor.py` with the base Python interpreter, because the upgrade
replaces the environment this module is installed in. The plan file, which only its owner can read,
is the one place that holds the credentials of a package index; no command line does.
"""

import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from xml.sax.saxutils import escape

from artalized_cli import dev_server_discovery
from artalized_pipeline.server_discovery import DEV_RECORD
from artalized_pipeline.update_advice import manual_upgrade_steps
from artalized_pipeline.update_index import IndexConfigurationError
from artalized_pipeline.update_install import (
    Installation,
    InstallCommand,
    build_install_commands,
    detect_installation,
)
from artalized_pipeline.upgrade_state import (
    UPGRADE_DIRECTORY,
    read_upgrade_in_progress,
    upgrade_plan_path,
    write_private_json,
)

from .base import ServiceManager
from .detect import current_platform

__all__ = ["UpgradeLaunchError", "start_upgrade"]

_SUPERVISOR = Path(__file__).with_name("upgrade_supervisor.py")
_WINDOWS_TASK_NAME = "ArtalizedServerUpgrade"
_START_TIMEOUT_SECONDS = 15

#: The variables of the service that uv, pipx and pip read, compared in upper case. The supervisor
#: does not inherit the environment of the service.
_CARRIED_VARIABLES = frozenset(
    {
        "PATH",
        "HOME",
        "NETRC",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
    }
)
_CARRIED_PREFIXES = ("UV_", "PIP_", "PIPX_", "XDG_CONFIG_", "XDG_DATA_", "XDG_CACHE_", "XDG_BIN_")

# Without a trigger only `schtasks /run` starts it. The next upgrade replaces the definition.
_TASK_XML_TEMPLATE = """<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <Triggers />
  <Principals>
    <Principal id="Author">
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <Hidden>true</Hidden>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>{command}</Command>
      <Arguments>{arguments}</Arguments>
      <WorkingDirectory>{directory}</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
"""

Runner = Callable[..., subprocess.CompletedProcess]


class UpgradeLaunchError(RuntimeError):
    """The supervisor was not started. The message is safe to show."""


def start_upgrade(
    manager: ServiceManager,
    attempt_id: str,
    target_version: str,
    *,
    registered_record: Path | None = None,
    prefix: Path | None = None,
    environ: Mapping[str, str] | None = None,
    limits: Mapping[str, float] | None = None,
    platform: str | None = None,
    runner: Runner = subprocess.run,
) -> None:
    """Start the supervisor of the upgrade that the server has marked as `attempt_id`.

    `prefix` (default: this process's own) is the environment to upgrade and `environ` the one of
    the service. `limits` replaces single limits of the supervisor. Returns once the supervisor is
    started, not once it has taken over the marker.
    """
    variables = os.environ if environ is None else environ
    record = registered_record or dev_server_discovery.REGISTERED_SERVICE_CONFIG_PATH
    directory = record.parent / UPGRADE_DIRECTORY
    marker = read_upgrade_in_progress(directory)
    if marker is None or (marker.attempt_id, marker.target_version) != (attempt_id, target_version):
        raise UpgradeLaunchError(f"the upgrade {attempt_id} to {target_version} is not marked")
    plan: dict[str, object] = {
        "attempt_id": attempt_id,
        "target_version": target_version,
        "previous_version": marker.previous_version,
        "runtime_record": str(_runtime_record(manager, record)),
        "environment": _carried_environment(variables),
        "stop": manager.stop_commands_before_install(),
        "restart": manager.restart_commands(),
        "rollback_restart": manager.restart_commands(force=True),
        **_install_plan(
            detect_installation(prefix), marker.previous_version, target_version, variables
        ),
    }
    if limits is not None:
        plan["limits"] = dict(limits)
    plan_path = upgrade_plan_path(directory, attempt_id)
    script = directory / _SUPERVISOR.name
    try:
        shutil.copyfile(_SUPERVISOR, script)
        write_private_json(plan_path, plan)
        _start_supervisor(platform or current_platform(), attempt_id, script, plan_path, runner)
    except (OSError, subprocess.SubprocessError, UpgradeLaunchError) as error:
        # Without its plan, a supervisor that starts after all does nothing.
        plan_path.unlink(missing_ok=True)
        if isinstance(error, UpgradeLaunchError):
            raise
        raise UpgradeLaunchError(
            f"the upgrade supervisor could not be started ({type(error).__name__})"
        ) from error


# --- the plan -------------------------------------------------------------------------------


def _runtime_record(manager: ServiceManager, registered_record: Path) -> Path:
    """The file in which the registered server records its port, version and pid."""
    workspace = manager.definition_workspace()
    return registered_record if workspace is None else workspace / DEV_RECORD


def _carried_environment(environ: Mapping[str, str]) -> dict[str, str]:
    return {
        name: value
        for name, value in environ.items()
        if name.upper() in _CARRIED_VARIABLES or name.upper().startswith(_CARRIED_PREFIXES)
    }


def _install_plan(
    installation: Installation, previous: str, target: str, environ: Mapping[str, str]
) -> dict[str, object]:
    """The fields of the plan that depend on how the server was installed."""
    try:
        commands = build_install_commands(installation, previous, target, environ=environ)
    except (IndexConfigurationError, ValueError) as error:
        raise UpgradeLaunchError(str(error)) from None
    if not commands.upgrade.installer_found:
        installer = commands.upgrade.arguments[0]
        raise UpgradeLaunchError(f"{installer} is not on the PATH of this server")
    steps = manual_upgrade_steps(
        installation, previous, target, registered_service=True, environ=environ
    )
    return {
        "prefix": str(installation.prefix),
        "manual_steps": list(steps),
        "upgrade": _install_command(commands.upgrade),
        "rollback": _install_command(commands.rollback),
    }


def _install_command(command: InstallCommand) -> dict[str, object]:
    return {"arguments": list(command.arguments), "environment": dict(command.environment)}


# --- the start ------------------------------------------------------------------------------


def _start_supervisor(
    platform: str, attempt_id: str, script: Path, plan_path: Path, runner: Runner
) -> None:
    interpreter = getattr(sys, "_base_executable", None) or sys.executable
    arguments = ["-I", str(script), str(plan_path)]
    if platform == "linux":
        _start_unit(attempt_id, interpreter, arguments, script.parent, runner)
    elif platform == "darwin":
        subprocess.Popen(
            [interpreter, *arguments],
            cwd=script.parent,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    elif platform == "windows":
        _start_task(interpreter, arguments, script.parent, runner)
    else:
        raise UpgradeLaunchError(f"a server cannot be upgraded this way on {platform}")


def _start_unit(
    attempt_id: str, interpreter: str, arguments: list[str], directory: Path, runner: Runner
) -> None:
    command = [
        "systemd-run",
        "--user",
        "--quiet",
        "--collect",
        f"--unit=artalized-upgrade-{attempt_id}.service",
        "--description=Artalized server upgrade",
        f"--working-directory={directory}",
        interpreter,
        # systemd expands variables in the arguments of a command.
        *(argument.replace("$", "$$") for argument in arguments),
    ]
    _run(command, runner)


def _start_task(interpreter: str, arguments: list[str], directory: Path, runner: Runner) -> None:
    without_window = Path(interpreter).with_name("pythonw.exe")
    definition = directory / "upgrade-task.xml"
    definition.write_text(
        _TASK_XML_TEMPLATE.format(
            command=escape(str(without_window if without_window.is_file() else interpreter)),
            arguments=escape(subprocess.list2cmdline(arguments)),
            directory=escape(str(directory)),
        ),
        encoding="utf-16",
    )
    _run(["schtasks", "/create", "/tn", _WINDOWS_TASK_NAME, "/xml", str(definition), "/f"], runner)
    _run(["schtasks", "/run", "/tn", _WINDOWS_TASK_NAME], runner)


def _run(command: list[str], runner: Runner) -> None:
    result = runner(
        command,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=_START_TIMEOUT_SECONDS,
    )
    if result.returncode != 0:
        raise UpgradeLaunchError(f"{command[0]} failed: {result.stderr.strip()}")
