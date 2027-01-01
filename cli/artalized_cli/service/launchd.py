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

"""macOS backend: a launchd LaunchAgent.

Registers `artalized-server` as a per-user LaunchAgent so it starts at login (`RunAtLoad`) and
is restarted by launchd after a crash (`KeepAlive` with `SuccessfulExit: false`) (AC-002).
launchd has no per-agent log query equivalent to `journalctl`, so the agent's stdout/stderr are
redirected to a private log file under `~/Library/Logs/Artalized/`, and `logs()` tails that file
(AC-003).

Exercised only at the unit-test level (mocked `subprocess.run`) in this environment -- no macOS
host is available to run it against the real `launchctl`/`launchd`.
"""

import os
import plistlib
import re
import shlex
import subprocess
from collections.abc import Callable
from pathlib import Path

from artalized_pipeline.server_discovery import CONFIG_DIR_FLAG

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

LABEL = "com.artalized.server"

# launchd has no native restart cap: `KeepAlive` relaunches a failing job forever, only
# throttled. The agent therefore runs the server through a generated wrapper that counts
# consecutive failed starts in a state file next to the log. Once the bound is reached the
# wrapper exits successfully, which `KeepAlive {SuccessfulExit: false}` does not relaunch.
# A run that stayed up at least this long counts as a healthy start and resets the counter.
HEALTHY_RUN_SECONDS = 60

# Lines the wrapper writes to the log itself, kept out of the "last error" shown by status().
LAUNCHER_LOG_PREFIX = "artalized-launcher:"

_AGENT_PID_PATTERN = re.compile(r"^\s*pid = (\d+)\s*$", re.MULTILINE)
_WRAPPER_ENV_FILE_PATTERN = re.compile(r"^env_file=(.+)$", re.MULTILINE)

# Sourced by the wrapper before the server starts: a launchd agent has no login shell, so the
# per-user environment file (REQ-PLATFORM-078) is how a named credential reaches the server.
# `set -a` exports every assignment the file makes; the file is optional.
_ENV_FILE_TEMPLATE = """env_file={env_file}
if [ -f "$env_file" ]; then
    set -a
    . "$env_file"
    set +a
fi
"""

_WRAPPER_TEMPLATE = """#!/bin/sh
state_file={state_file}
failures=0
last_status=0
if [ -f "$state_file" ]; then
    read -r failures last_status < "$state_file"
fi
if [ "$failures" -ge {limit} ]; then
    echo "{prefix} not starting the server: {limit} consecutive failed starts (last exit status $last_status); run 'artalized server install' or 'artalized server restart' to try again" >&2
    exit 0
fi
{environment_setup}started_at=$(date +%s)
{command}
exit_status=$?
if [ "$exit_status" -eq 0 ]; then
    rm -f "$state_file"
else
    if [ $(( $(date +%s) - started_at )) -ge {healthy_seconds} ]; then
        failures=0
    fi
    echo "$(( failures + 1 )) $exit_status" > "$state_file"
fi
exit "$exit_status"
"""

# Only a loaded agent can be kickstarted, and `launchctl bootout` stops one by unloading it.
# Loading it starts it (`RunAtLoad`). Arguments: domain, label, plist.
_START_AGENT_SCRIPT = """if launchctl print "$1/$2" > /dev/null 2>&1; then
    exec launchctl kickstart -k "$1/$2"
fi
exec launchctl bootstrap "$1" "$3"
"""

Runner = Callable[..., subprocess.CompletedProcess]


class LaunchdServiceManager:
    """Drives `launchctl` against a generated LaunchAgent plist.

    ``runner``, ``agents_dir``, and ``log_dir`` are constructor-injected (defaulting to the real
    `subprocess.run`, `~/Library/LaunchAgents/`, and `~/Library/Logs/Artalized/`) so tests
    exercise the full flow against a fake process runner and throwaway directories.
    """

    def __init__(
        self,
        *,
        runner: Runner = subprocess.run,
        agents_dir: Path | None = None,
        log_dir: Path | None = None,
    ) -> None:
        self._run = runner
        self._agents_dir = (
            agents_dir if agents_dir is not None else Path.home() / "Library" / "LaunchAgents"
        )
        self._plist_path = self._agents_dir / f"{LABEL}.plist"
        self._log_dir = (
            log_dir if log_dir is not None else Path.home() / "Library" / "Logs" / "Artalized"
        )
        self._log_path = self._log_dir / "server.log"
        self._wrapper_path = self._log_dir / "launch-server.sh"
        self._state_path = self._log_dir / "server.failures"

    def install(
        self,
        exec_path: str,
        workspace: Path | None = None,
        environment: ServiceEnvironment | None = None,
    ) -> str:
        server_command = [exec_path, RESTART_ON_UPGRADE_FLAG]
        if workspace is not None:
            server_command += [CONFIG_DIR_FLAG, str(workspace)]
        env_file = environment.env_file if environment is not None else None
        wrapper_text = _WRAPPER_TEMPLATE.format(
            environment_setup=(
                _ENV_FILE_TEMPLATE.format(env_file=shlex.quote(str(env_file)))
                if env_file is not None
                else ""
            ),
            state_file=shlex.quote(str(self._state_path)),
            limit=SERVICE_MAX_CONSECUTIVE_FAILED_STARTS,
            prefix=LAUNCHER_LOG_PREFIX,
            command=shlex.join(server_command),
            healthy_seconds=HEALTHY_RUN_SECONDS,
        )
        plist = {
            "Label": LABEL,
            "ProgramArguments": ["/bin/sh", str(self._wrapper_path)],
            "ThrottleInterval": SERVICE_RESTART_DELAY_SECONDS,
            "RunAtLoad": True,
            "KeepAlive": {"SuccessfulExit": False},
            "StandardOutPath": str(self._log_path),
            "StandardErrorPath": str(self._log_path),
        }
        if environment is not None and environment.path is not None:
            plist["EnvironmentVariables"] = {"PATH": environment.path}
        if (
            self._plist_path.exists()
            and plistlib.loads(self._plist_path.read_bytes()) == plist
            and self._wrapper_path.exists()
            and self._wrapper_path.read_text() == wrapper_text
        ):
            unchanged = (
                f"launchd agent {self._plist_path} is already installed with this "
                "definition; nothing changed."
            )
            if self._failure_count() >= SERVICE_MAX_CONSECUTIVE_FAILED_STARTS:
                return f"{unchanged} {self.reset_failure()}"
            if environment is not None and environment.credentials_changed:
                return f"{unchanged} The credentials changed. {self.restart()}"
            return unchanged
        self._agents_dir.mkdir(parents=True, exist_ok=True)
        self._log_dir.mkdir(parents=True, exist_ok=True)
        self._wrapper_path.write_text(wrapper_text)
        self._wrapper_path.chmod(0o755)
        self._state_path.unlink(missing_ok=True)
        if self._plist_path.exists():
            # Re-installing over an already-bootstrapped label: `bootstrap` errors out
            # ("service already loaded") unless the prior registration is booted out first.
            # Best-effort -- if the label was already unloaded (e.g. plist survived a crash
            # without the agent being reloaded), there is nothing to boot out and that is fine.
            self._try_bootout()
        with self._plist_path.open("wb") as handle:
            plistlib.dump(plist, handle)
        self._launchctl("bootstrap", f"gui/{os.getuid()}", str(self._plist_path))
        return (
            f"Installed launchd agent at {self._plist_path} and started it "
            "(restarts on crash, starts at login)."
        )

    def uninstall(self) -> str:
        if not self._plist_path.exists():
            raise ServiceManagerError(
                f"No launchd agent installed at {self._plist_path}; nothing to remove."
            )
        self._launchctl("bootout", f"gui/{os.getuid()}/{LABEL}")
        self._plist_path.unlink()
        self._wrapper_path.unlink(missing_ok=True)
        self._state_path.unlink(missing_ok=True)
        return f"Removed launchd agent {self._plist_path} and stopped the service."

    def status(self) -> ServiceStatus:
        if not self._plist_path.exists():
            return ServiceStatus(installed=False, running=False, detail="Not installed.")
        result = self._run(
            ["launchctl", "print", f"gui/{os.getuid()}/{LABEL}"],
            capture_output=True,
            text=True,
        )
        running = result.returncode == 0 and "state = running" in result.stdout
        state = "running" if running else "stopped"
        detail = f"Installed, {state}."
        failed = not running and self._failure_count() >= SERVICE_MAX_CONSECUTIVE_FAILED_STARTS
        if failed:
            reason = (
                f"exit status {self._last_exit_status()} (gave up after "
                f"{SERVICE_MAX_CONSECUTIVE_FAILED_STARTS} consecutive failed starts)"
            )
            last_error = last_error_line(self._read_log_tail(None), (LAUNCHER_LOG_PREFIX,))
            detail += describe_failure(reason, last_error)
        return ServiceStatus(installed=True, running=running, detail=detail, failed=failed)

    def reset_failure(self) -> str:
        """Clear the failure counter and start the agent again."""
        self._restart_agent()
        return "Cleared the failure counter and started the agent."

    def restart(self) -> str:
        """Kill the agent's process, when it runs, and start it from the current definition."""
        self._restart_agent()
        return "Restarted the agent."

    def stop_commands_before_install(self) -> list[list[str]]:
        return []

    def restart_commands(self, *, force: bool = False) -> list[list[str]]:
        # `force` changes nothing: launchd itself soon kills an agent that does not stop.
        # The wrapper does not start the server while the state file counts too many failures.
        return [
            ["rm", "-f", str(self._state_path)],
            ["/bin/sh", "-c", _START_AGENT_SCRIPT, "sh"]
            + [f"gui/{os.getuid()}", LABEL, str(self._plist_path)],
        ]

    def definition_environment(self) -> ServiceEnvironment | None:
        """The PATH the installed plist records and the environment file its wrapper sources."""
        if not self._plist_path.exists():
            return None
        plist = plistlib.loads(self._plist_path.read_bytes())
        path = plist.get("EnvironmentVariables", {}).get("PATH")
        env_file: Path | None = None
        if self._wrapper_path.exists():
            match = _WRAPPER_ENV_FILE_PATTERN.search(self._wrapper_path.read_text())
            if match:
                env_file = Path(shlex.split(match.group(1))[0])
        return ServiceEnvironment(path=path, env_file=env_file)

    def definition_workspace(self) -> Path | None:
        """The workspace the installed agent's wrapper script passes to the server."""
        if not self._plist_path.exists() or not self._wrapper_path.exists():
            return None
        workspace: Path | None = None
        for line in self._wrapper_path.read_text().splitlines():
            _command, flag, argument = line.partition(f" {CONFIG_DIR_FLAG} ")
            if flag:
                workspace = Path(shlex.split(argument)[0])
        return workspace

    def runs_process(self, pid: int) -> bool:
        """Whether ``pid`` is the agent's process or the server its wrapper script started."""
        printed = self._run(
            ["launchctl", "print", f"gui/{os.getuid()}/{LABEL}"], capture_output=True, text=True
        )
        match = _AGENT_PID_PATTERN.search(printed.stdout) if printed.returncode == 0 else None
        if match is None:
            return False
        agent_pid = int(match.group(1))
        return pid == agent_pid or self._parent_pid(pid) == agent_pid

    def _parent_pid(self, pid: int) -> int | None:
        result = self._run(["ps", "-o", "ppid=", "-p", str(pid)], capture_output=True, text=True)
        output = result.stdout.strip()
        return int(output) if result.returncode == 0 and output.isdigit() else None

    def logs(self, lines: int) -> str:
        return self._read_log_tail(lines)

    def _read_log_tail(self, lines: int | None) -> str:
        if not self._log_path.exists():
            return ""
        log_lines = self._log_path.read_text().splitlines()
        return "\n".join(log_lines if lines is None else log_lines[-lines:])

    def _failure_state(self) -> tuple[int, int]:
        """(consecutive failed starts, last exit status) recorded by the wrapper."""
        if not self._state_path.exists():
            return 0, 0
        fields = self._state_path.read_text().split()
        if len(fields) != 2 or not all(field.lstrip("-").isdigit() for field in fields):
            return 0, 0
        return int(fields[0]), int(fields[1])

    def _failure_count(self) -> int:
        return self._failure_state()[0]

    def _last_exit_status(self) -> int:
        return self._failure_state()[1]

    def _restart_agent(self) -> None:
        run_restart_commands(self._run, self.restart_commands(), LABEL)

    def _launchctl(self, *args: str) -> None:
        result = self._run(["launchctl", *args], capture_output=True, text=True)
        if result.returncode != 0:
            raise ServiceManagerError(f"launchctl {' '.join(args)} failed: {result.stderr.strip()}")

    def _try_bootout(self) -> None:
        """Best-effort bootout of an existing registration, ignoring failures.

        Used only as install()'s pre-step to make re-registration idempotent -- unlike
        uninstall()'s bootout, a failure here (e.g. the label was not actually loaded) must not
        block the fresh bootstrap that follows.
        """
        self._run(
            ["launchctl", "bootout", f"gui/{os.getuid()}/{LABEL}"], capture_output=True, text=True
        )
