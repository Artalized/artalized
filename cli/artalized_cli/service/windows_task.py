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

"""Windows backend: a Task Scheduler task.

Registers `artalized-server` as a Task Scheduler task that starts at logon (`LogonTrigger`) and
is restarted by the Task Scheduler after a crash (`RestartOnFailure`) (AC-002). Task Scheduler
has no built-in per-task log viewer, so the task runs a small generated `.cmd` wrapper that
redirects `artalized-server`'s stdout/stderr to a private log file, and `logs()` tails that file
(AC-003) the same way the launchd backend does.

Exercised only at the unit-test level (mocked `subprocess.run`) in this environment -- no Windows
host is available to run it against the real `schtasks.exe`.
"""

import re
import subprocess
from collections.abc import Callable
from pathlib import Path
from xml.sax.saxutils import escape

from artalized_pipeline.server_discovery import CONFIG_DIR_FLAG

from .base import (
    SERVICE_MAX_CONSECUTIVE_FAILED_STARTS,
    ServiceManagerError,
    ServiceStatus,
    describe_failure,
    last_error_line,
    run_restart_commands,
)
from .environment import ServiceEnvironment

TASK_NAME = "ArtalizedServer"

_TASK_XML_TEMPLATE = """<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>{restart_count}</Count>
    </RestartOnFailure>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>cmd.exe</Command>
      <Arguments>/c "{wrapper_path}"</Arguments>
    </Exec>
  </Actions>
</Task>
"""

# `Last Result` values that are not a failed run: success, "the task has not yet run", and "the
# last run was terminated by the user", which `schtasks /end` leaves.
_NON_FAILURE_LAST_RESULTS = frozenset({0, 267011, 267014})
_LAST_RESULT_PATTERN = re.compile(r"^\s*Last Result:\s*(-?\d+)\s*$", re.MULTILINE)

_WRAPPER_TEMPLATE = '@echo off\r\n{command} >> "{log_path}" 2>&1\r\n'

_WRAPPER_WORKSPACE_PATTERN = re.compile(rf' {CONFIG_DIR_FLAG} "([^"]+)"')

_LOG_LINES_SCANNED = 200

Runner = Callable[..., subprocess.CompletedProcess]


class WindowsTaskServiceManager:
    """Drives `schtasks.exe` against a generated task XML definition and log wrapper.

    ``runner`` and ``service_dir`` are constructor-injected (defaulting to the real
    `subprocess.run` and `~/AppData/Local/Artalized/service/`) so tests exercise the full flow
    against a fake process runner and a throwaway directory.
    """

    def __init__(
        self,
        *,
        runner: Runner = subprocess.run,
        service_dir: Path | None = None,
    ) -> None:
        self._run = runner
        self._service_dir = (
            service_dir
            if service_dir is not None
            else Path.home() / "AppData" / "Local" / "Artalized" / "service"
        )
        self._xml_path = self._service_dir / "artalized-server-task.xml"
        self._wrapper_path = self._service_dir / "artalized-server.cmd"
        self._log_path = self._service_dir / "server.log"

    def install(
        self,
        exec_path: str,
        workspace: Path | None = None,
        environment: ServiceEnvironment | None = None,
    ) -> str:
        # `environment` is not recorded: a logon task runs with the user's own environment, so
        # PATH and credentials already match the foreground server (REQ-PLATFORM-078).
        command = f'"{exec_path}"'
        if workspace is not None:
            command += f' {CONFIG_DIR_FLAG} "{workspace}"'
        wrapper_text = _WRAPPER_TEMPLATE.format(command=command, log_path=self._log_path)
        xml_text = _TASK_XML_TEMPLATE.format(
            wrapper_path=escape(str(self._wrapper_path)),
            restart_count=SERVICE_MAX_CONSECUTIVE_FAILED_STARTS,
        )
        if (
            self._wrapper_path.exists()
            and self._xml_path.exists()
            and self._wrapper_path.read_bytes() == wrapper_text.encode()
            and self._xml_path.read_text() == xml_text
        ):
            unchanged = (
                f"Task Scheduler task '{TASK_NAME}' is already installed with this "
                "definition; nothing changed."
            )
            if self.status().failed:
                return f"{unchanged} {self.reset_failure()}"
            return unchanged
        self._service_dir.mkdir(parents=True, exist_ok=True)
        replacing = self._wrapper_path.exists()
        self._wrapper_path.write_bytes(wrapper_text.encode())
        self._xml_path.write_text(xml_text)
        self._schtasks("/create", "/tn", TASK_NAME, "/xml", str(self._xml_path), "/f")
        if replacing:
            # A running task keeps its old command line; best-effort restart onto the new one.
            self._run(["schtasks", "/end", "/tn", TASK_NAME], capture_output=True, text=True)
            self._run(["schtasks", "/run", "/tn", TASK_NAME], capture_output=True, text=True)
        return (
            f"Installed Task Scheduler task '{TASK_NAME}' ({self._xml_path}) and started it "
            "(restarts on crash, starts at logon)."
        )

    def uninstall(self) -> str:
        if not self._xml_path.exists():
            raise ServiceManagerError(
                f"No Task Scheduler task registration found at {self._xml_path}; nothing to remove."
            )
        self._schtasks("/delete", "/tn", TASK_NAME, "/f")
        self._xml_path.unlink()
        if self._wrapper_path.exists():
            self._wrapper_path.unlink()
        return f"Removed Task Scheduler task '{TASK_NAME}' and stopped the service."

    def status(self) -> ServiceStatus:
        if not self._xml_path.exists():
            return ServiceStatus(installed=False, running=False, detail="Not installed.")
        result = self._run(
            ["schtasks", "/query", "/tn", TASK_NAME, "/fo", "list", "/v"],
            capture_output=True,
            text=True,
        )
        running = result.returncode == 0 and "Running" in result.stdout
        state = "running" if running else "stopped"
        detail = f"Installed, {state}."
        last_result = self._last_result(result.stdout) if result.returncode == 0 else None
        failed = (
            not running and last_result is not None and last_result not in _NON_FAILURE_LAST_RESULTS
        )
        if failed:
            reason = (
                f"exit code {last_result} (gave up after {SERVICE_MAX_CONSECUTIVE_FAILED_STARTS} "
                "consecutive failed starts)"
            )
            detail += describe_failure(reason, last_error_line(self.logs(_LOG_LINES_SCANNED)))
        return ServiceStatus(installed=True, running=running, detail=detail, failed=failed)

    def reset_failure(self) -> str:
        """Start the task again; the failed run's restart attempts are used up, so a fresh run
        gets a full set."""
        self._end_and_run()
        return "Started the task again after its failed run."

    def restart(self) -> str:
        """End the running task, then run it again from the current definition."""
        self._end_and_run()
        return "Ended the task and ran it again."

    def stop_commands_before_install(self) -> list[list[str]]:
        return [["schtasks", "/end", "/tn", TASK_NAME]]

    def restart_commands(self, *, force: bool = False) -> list[list[str]]:
        # `force` changes nothing: the stop before the install has ended the server already.
        return [["schtasks", "/run", "/tn", TASK_NAME]]

    def definition_environment(self) -> ServiceEnvironment | None:
        """None: the task inherits the user's own environment and records none of its own."""
        return None

    def definition_workspace(self) -> Path | None:
        """The workspace the task's wrapper script passes to the server."""
        if not self._xml_path.exists() or not self._wrapper_path.exists():
            return None
        match = _WRAPPER_WORKSPACE_PATTERN.search(self._wrapper_path.read_bytes().decode())
        return Path(match.group(1)) if match else None

    def runs_process(self, pid: int) -> bool:
        """Whether ``pid`` is the server the task's wrapper script started: the task runs
        ``cmd.exe /c <wrapper>``, so the server's parent process carries the wrapper path."""
        parent_pid = self._powershell_value(
            f"(Get-CimInstance Win32_Process -Filter 'ProcessId={pid}').ParentProcessId"
        )
        if parent_pid is None or not parent_pid.isdigit():
            return False
        parent_command_line = self._powershell_value(
            f"(Get-CimInstance Win32_Process -Filter 'ProcessId={parent_pid}').CommandLine"
        )
        return parent_command_line is not None and str(self._wrapper_path) in parent_command_line

    def _powershell_value(self, expression: str) -> str | None:
        result = self._run(
            ["powershell", "-NoProfile", "-NonInteractive", "-Command", expression],
            capture_output=True,
            text=True,
        )
        return result.stdout.strip() if result.returncode == 0 else None

    @staticmethod
    def _last_result(query_output: str) -> int | None:
        match = _LAST_RESULT_PATTERN.search(query_output)
        return int(match.group(1)) if match else None

    def logs(self, lines: int) -> str:
        if not self._log_path.exists():
            return ""
        return "\n".join(self._log_path.read_text().splitlines()[-lines:])

    def _end_and_run(self) -> None:
        for command in self.stop_commands_before_install():
            # Best-effort: a task that does not run cannot be ended.
            self._run(command, capture_output=True, text=True)
        run_restart_commands(self._run, self.restart_commands(), TASK_NAME)

    def _schtasks(self, *args: str) -> None:
        result = self._run(["schtasks", *args], capture_output=True, text=True)
        if result.returncode != 0:
            raise ServiceManagerError(f"schtasks {' '.join(args)} failed: {result.stderr.strip()}")
