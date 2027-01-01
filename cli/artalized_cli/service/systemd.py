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

"""Linux backend: a systemd user unit.

Registers `artalized-server` as a `systemd --user` unit so it starts at login and is restarted
by systemd itself after a crash (AC-002), with status and logs read back through `systemctl`/
`journalctl` (AC-003). Installation writes the unit file and enables it in one step -- no manual
unit-file editing is ever required (AC-001).
"""

import os
import subprocess
from collections.abc import Callable
from pathlib import Path

from artalized_pipeline.server_discovery import (
    CONFIG_DIR_FLAG,
    SYSTEMD_UNIT_DIRECTORY,
    SYSTEMD_UNIT_NAME,
    quote_unit_value,
    unquote_unit_value,
    workspace_in_unit,
)

from .base import (
    RESTART_ON_UPGRADE_FLAG,
    SERVICE_MAX_CONSECUTIVE_FAILED_STARTS,
    SERVICE_RESTART_DELAY_SECONDS,
    ServiceManagerError,
    ServiceStatus,
    describe_failure,
    last_error_line,
    run_restart_commands,
)
from .environment import ServiceEnvironment

UNIT_NAME = SYSTEMD_UNIT_NAME

# systemd counts restarts inside StartLimitIntervalSec. The window must reach past
# StartLimitBurst x RestartSec, otherwise the burst can never accumulate and the limit never
# trips (a 5 s restart delay against systemd's default 10 s window never reaches a burst of 5).
START_LIMIT_INTERVAL_SECONDS = 300

# Delegate: the server gives every step a control group of its own.
# OOMPolicy: a step ended for its memory must not stop the service, whatever the host's default is.
_UNIT_TEMPLATE = """[Unit]
Description=Artalized server
After=network.target
StartLimitIntervalSec={start_limit_interval}
StartLimitBurst={start_limit_burst}

[Service]
Type=simple
ExecStart={exec_start}
{environment_lines}Restart=on-failure
RestartSec={restart_delay}
Delegate=yes
OOMPolicy=continue
WorkingDirectory=%h

[Install]
WantedBy=default.target
"""

# journal lines systemd writes about the unit itself, not output the server produced
_SYSTEMD_BOOKKEEPING_WORDS = ("Failed to start", "Started", "Stopped", "Starting")
_JOURNAL_LINES_SCANNED = 200

Runner = Callable[..., subprocess.CompletedProcess]


def _exec_start(exec_path: str, workspace: Path | None) -> str:
    command = f"{exec_path} {RESTART_ON_UPGRADE_FLAG}"
    if workspace is None:
        return command
    return f"{command} {CONFIG_DIR_FLAG} {quote_unit_value(str(workspace))}"


def _environment_lines(environment: ServiceEnvironment | None) -> str:
    """The unit's PATH and environment-file lines, each ending in a newline.

    ``EnvironmentFile=-`` makes the file optional, so a unit installed before any credential was
    named (or after the file was removed) still starts. The file's values never appear here.
    """
    if environment is None:
        return ""
    lines = ""
    if environment.path is not None:
        lines += f"Environment={quote_unit_value(f'PATH={environment.path}')}\n"
    if environment.env_file is not None:
        lines += f"EnvironmentFile=-{str(environment.env_file).replace('%', '%%')}\n"
    return lines


class SystemdUserServiceManager:
    """Drives `systemctl --user` and `journalctl --user` against a generated unit file.

    ``runner``, ``unit_dir`` and ``unit_name`` are constructor-injected (defaulting to the real
    `subprocess.run`, `~/.config/systemd/user/` and ``artalized-server.service``) so tests
    exercise the full install/uninstall/status/logs flow against a fake process runner and a
    throwaway directory, and an integration test can drive a real systemd user manager through a
    uniquely named throwaway unit instead of the caller's real ``artalized-server`` unit.
    """

    def __init__(
        self,
        *,
        runner: Runner = subprocess.run,
        unit_dir: Path | None = None,
        unit_name: str = UNIT_NAME,
    ) -> None:
        self._run = runner
        self._unit_name = unit_name
        self._bookkeeping_prefixes = (unit_name, *_SYSTEMD_BOOKKEEPING_WORDS)
        self._unit_dir = unit_dir if unit_dir is not None else Path.home() / SYSTEMD_UNIT_DIRECTORY
        self._unit_path = self._unit_dir / unit_name

    def install(
        self,
        exec_path: str,
        workspace: Path | None = None,
        environment: ServiceEnvironment | None = None,
    ) -> str:
        unit_text = _UNIT_TEMPLATE.format(
            exec_start=_exec_start(exec_path, workspace),
            environment_lines=_environment_lines(environment),
            start_limit_interval=START_LIMIT_INTERVAL_SECONDS,
            start_limit_burst=SERVICE_MAX_CONSECUTIVE_FAILED_STARTS,
            restart_delay=SERVICE_RESTART_DELAY_SECONDS,
        )
        if self._unit_path.exists() and self._unit_path.read_text() == unit_text:
            unchanged = (
                f"systemd user unit {self._unit_path} is already installed with this "
                "definition; nothing changed."
            )
            if self._properties()["ActiveState"] == "failed":
                return f"{unchanged} {self.reset_failure()}"
            if environment is not None and environment.credentials_changed:
                return f"{unchanged} The credentials changed. {self.restart()}"
            return unchanged
        self._unit_dir.mkdir(parents=True, exist_ok=True)
        replacing = self._unit_path.exists()
        self._unit_path.write_text(unit_text)
        self._systemctl("daemon-reload")
        # A unit that hit its start limit refuses `enable --now` until the failure is cleared;
        # best-effort because a unit that never failed has nothing to clear.
        self._run(
            ["systemctl", "--user", "reset-failed", self._unit_name], capture_output=True, text=True
        )
        self._systemctl("enable", "--now", self._unit_name)
        if replacing:
            # `enable --now` leaves an already-running unit on its old ExecStart.
            self._systemctl("restart", self._unit_name)
        linger_note = self._try_enable_linger()
        return (
            f"Installed systemd user unit at {self._unit_path} and started it "
            f"(restarts on crash, starts at login).{linger_note}"
        )

    def uninstall(self) -> str:
        if not self._unit_path.exists():
            raise ServiceManagerError(
                f"No systemd user unit installed at {self._unit_path}; nothing to remove."
            )
        self._systemctl("disable", "--now", self._unit_name)
        self._unit_path.unlink()
        self._systemctl("daemon-reload")
        return f"Removed systemd user unit {self._unit_path} and stopped the service."

    def status(self) -> ServiceStatus:
        if not self._unit_path.exists():
            return ServiceStatus(installed=False, running=False, detail="Not installed.")
        active = self._run(
            ["systemctl", "--user", "is-active", self._unit_name],
            capture_output=True,
            text=True,
        )
        enabled = self._run(
            ["systemctl", "--user", "is-enabled", self._unit_name],
            capture_output=True,
            text=True,
        )
        running = active.stdout.strip() == "active"
        state = "running" if running else "stopped"
        detail = f"Installed, {state} ({enabled.stdout.strip()})."
        failed = False
        if not running:
            properties = self._properties()
            failed = (
                properties["ActiveState"] == "failed" or properties["SubState"] == "auto-restart"
            )
            if failed:
                detail += describe_failure(self._failure_reason(properties), self._last_error())
        return ServiceStatus(installed=True, running=running, detail=detail, failed=failed)

    def reset_failure(self) -> str:
        """Clear the failed state (and the start-limit counter) and start the service again."""
        self._systemctl("reset-failed", self._unit_name)
        self._systemctl("start", self._unit_name)
        return "Cleared the failed state and started the service."

    def restart(self) -> str:
        """Reload the unit definition, then restart: systemd starts a fresh process from the
        current unit, so a changed environment drop-in takes effect."""
        run_restart_commands(self._run, self.restart_commands(), self._unit_name)
        return "Reloaded the unit and restarted the service."

    def stop_commands_before_install(self) -> list[list[str]]:
        return []

    def restart_commands(self, *, force: bool = False) -> list[list[str]]:
        # systemd gives a server 90 seconds to stop, longer than the supervisor waits for a restart.
        kill = [["systemctl", "--user", "kill", "--signal=SIGKILL", self._unit_name]]
        # A unit that hit its start limit refuses a restart until its failure is cleared. That
        # fails for a stopped unit that systemd has unloaded, which has no failure to clear.
        clear_failure = 'systemctl --user reset-failed "$1" 2> /dev/null || true'
        return [
            ["systemctl", "--user", "daemon-reload"],
            ["/bin/sh", "-c", clear_failure, "sh", self._unit_name],
            *(kill if force else []),
            ["systemctl", "--user", "restart", self._unit_name],
        ]

    def definition_environment(self) -> ServiceEnvironment | None:
        """The PATH and environment file the installed unit records."""
        if not self._unit_path.exists():
            return None
        path: str | None = None
        env_file: Path | None = None
        for line in self._unit_path.read_text().splitlines():
            name, separator, value = line.partition("=")
            if not separator:
                continue
            if name == "Environment":
                assignment = unquote_unit_value(value)
                if assignment.startswith("PATH="):
                    path = assignment[len("PATH=") :]
            elif name == "EnvironmentFile":
                env_file = Path(value.strip().lstrip("-").replace("%%", "%"))
        return ServiceEnvironment(path=path, env_file=env_file)

    def definition_workspace(self) -> Path | None:
        """The workspace the installed unit's ExecStart passes."""
        if not self._unit_path.exists():
            return None
        return workspace_in_unit(self._unit_path.read_text())

    def runs_process(self, pid: int) -> bool:
        """Whether ``pid`` is the unit's main process (the server is its direct ExecStart)."""
        result = self._run(
            ["systemctl", "--user", "show", self._unit_name, "--property=MainPID", "--value"],
            capture_output=True,
            text=True,
        )
        return result.returncode == 0 and result.stdout.strip() == str(pid)

    def logs(self, lines: int) -> str:
        result = self._run(
            ["journalctl", "--user", "-u", self._unit_name, "-n", str(lines), "--no-pager"],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            raise ServiceManagerError(f"journalctl failed: {result.stderr.strip()}")
        return result.stdout

    def _properties(self) -> dict[str, str]:
        """The unit's ActiveState, SubState, Result and ExecMainStatus; empty when unreadable."""
        wanted = ("ActiveState", "SubState", "Result", "ExecMainStatus")
        result = self._run(
            [
                "systemctl",
                "--user",
                "show",
                self._unit_name,
                *(f"--property={name}" for name in wanted),
            ],
            capture_output=True,
            text=True,
        )
        properties = dict.fromkeys(wanted, "")
        for line in result.stdout.splitlines():
            name, separator, value = line.partition("=")
            if separator and name in properties:
                properties[name] = value.strip()
        return properties

    @staticmethod
    def _failure_reason(properties: dict[str, str]) -> str:
        reason = f"result {properties['Result'] or 'unknown'}"
        if properties["ExecMainStatus"]:
            reason += f", exit status {properties['ExecMainStatus']}"
        if properties["Result"] == "start-limit-hit":
            reason += (
                f" (gave up after {SERVICE_MAX_CONSECUTIVE_FAILED_STARTS} consecutive failed "
                "starts)"
            )
        return reason

    def _last_error(self) -> str | None:
        result = self._run(
            [
                "journalctl",
                "--user",
                "-u",
                self._unit_name,
                "-n",
                str(_JOURNAL_LINES_SCANNED),
                "--no-pager",
                "-o",
                "cat",
            ],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            return None
        return last_error_line(result.stdout, self._bookkeeping_prefixes)

    def _try_enable_linger(self) -> str:
        """Best-effort: extend the unit's autostart from "at login" to "at boot, no login
        needed". Not required for AC-002 (login-start already works without it) and not every
        account is permitted to linger itself, so failure here is reported, not raised.
        """
        user = os.environ.get("USER") or os.environ.get("LOGNAME")
        if not user:
            return ""
        result = self._run(["loginctl", "enable-linger", user], capture_output=True, text=True)
        if result.returncode == 0:
            return " Linger enabled: the service also starts at boot without a login session."
        return (
            " Linger could not be enabled, so the service starts at login rather than at boot "
            "without one; run `loginctl enable-linger $USER` manually to change that."
        )

    def _systemctl(self, *args: str) -> None:
        result = self._run(["systemctl", "--user", *args], capture_output=True, text=True)
        if result.returncode != 0:
            raise ServiceManagerError(f"systemctl {' '.join(args)} failed: {result.stderr.strip()}")
