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

"""Which memory limit the steps of the server get, for `artalized doctor` and `check-sandbox`.

That depends on the settings and the control group of the server that runs the steps, not on the
shell the question is asked in.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import NamedTuple

from artalized_pipeline import memory_control_group, server_discovery
from artalized_pipeline.engine_config import SANDBOX_MEMORY_MB_ENV_VAR

_SERVICE_UNIT = server_discovery.SYSTEMD_UNIT_DIRECTORY / server_discovery.SYSTEMD_UNIT_NAME
_SERVER_COMMAND = re.compile(rb"artalized[-_]server")

_INSTALL_REMEDY = "Run `artalized server install` again to renew the service definition."
_RESTART_REMEDY = "Run `artalized server restart`."
_TERMINAL_REMEDY = (
    "Run the server as a service (`artalized server install`), or start it with "
    "`systemd-run --user --scope -p Delegate=yes artalized-server`."
)
_NESTED_REMEDY = (
    "The server was started inside a pipeline step and stays within the control group and the "
    "memory limit of that step; start it outside a step to change this."
)
_HOST_REMEDY = "The host needs Linux with cgroup v2 and a systemd user manager."


class MemoryLimit(NamedTuple):
    """Which memory limit the steps of `subject` get, with the remedy for a missing control group.

    `control_group` tells whether a step gets a control group of its own, `configured` whether the
    operator set a memory limit.
    """

    control_group: bool
    subject: str
    remedy: str
    configured: bool

    def describe(self) -> str:
        """Return the verdict as one or two lines for the user."""
        return self._describe_limit() if self.configured else self._describe_no_limit()

    def _describe_limit(self) -> str:
        if self.control_group:
            return f"Memory limit of a step: the real memory it uses ({self.subject})."
        return (
            f"Memory limit of a step: the address space of each process ({self.subject}). "
            f"Browsers such as Chromium do not start under it.\n{self.remedy}"
        )

    def _describe_no_limit(self) -> str:
        verdict = (
            f"Memory limit of a step: none, {SANDBOX_MEMORY_MB_ENV_VAR} sets no limit "
            f"({self.subject})."
        )
        if self.control_group:
            return verdict
        return (
            f"{verdict} A step gets no control group of its own, so when it is ended because the "
            f"machine ran out of memory, its failure does not say so.\n{self.remedy}"
        )


def _is_limit(setting: str | None) -> bool:
    """Whether *setting* asks for a limit. The engine itself refuses a value that is no number."""
    return setting is not None and setting.strip() != "0"


def _environment_of_process(pid: int) -> dict[str, str]:
    try:
        entries = (memory_control_group.PROC_ROOT / str(pid) / "environ").read_bytes()
    except OSError:
        return {}
    return _assignments(entries.decode(errors="replace").split("\0"))


def _environment_of_unit(unit: Path) -> dict[str, str]:
    """Return the variables the installed service gives its server; a file wins, as in systemd."""
    environment: dict[str, str] = {}
    from_files: dict[str, str] = {}
    for line in _lines(unit):
        name, _, value = line.partition("=")
        if name == "Environment":
            environment |= _assignments([server_discovery.unquote_unit_value(value)])
        elif name == "EnvironmentFile":
            path = Path(value.removeprefix("-").replace("%%", "%"))
            from_files |= _assignments(_lines(path))
    return environment | from_files


def _lines(path: Path) -> list[str]:
    try:
        return path.read_text().splitlines()
    except OSError:
        return []


def _assignments(lines: list[str]) -> dict[str, str]:
    pairs = (line.partition("=") for line in lines if "=" in line)
    return {name.strip(): value.strip().strip("\"'") for name, _, value in pairs}


def _recorded_server_pid(record: Path) -> int | None:
    """Return the pid a server recorded in *record*, or None when that server no longer runs."""
    try:
        pid = json.loads(record.read_text()).get("server_pid")
        command = (memory_control_group.PROC_ROOT / str(pid) / "cmdline").read_bytes()
    except (OSError, ValueError, AttributeError):
        return None
    # A pid can belong to another program by now.
    return pid if _SERVER_COMMAND.search(command) else None


def _pinned_workspace_record(unit: Path) -> list[Path]:
    """Return the server record of the workspace the installed service is pinned to, if any.

    Such a service records its server there instead of in the registered record.
    """
    try:
        workspace = server_discovery.workspace_in_unit(unit.read_text())
    except OSError:
        workspace = None
    return [] if workspace is None else [workspace / server_discovery.DEV_RECORD]


def _running_server_pid(start: Path, home: Path) -> int | None:
    """Return the server of the checkout around *start*, else the registered one, else None."""
    checkout = server_discovery.find_workspace_root(start)
    records = [
        *(server_discovery.find_dev_config_paths(start, checkout) if checkout else []),
        *_pinned_workspace_record(home / _SERVICE_UNIT),
        home / server_discovery.REGISTERED_SERVICE_RECORD,
    ]
    pids = (_recorded_server_pid(record) for record in records)
    return next((pid for pid in pids if pid is not None), None)


def _service_is_delegated(unit: Path) -> bool:
    return "Delegate=yes" in _lines(unit)


def _running_server_remedy(pid: int, unit: Path) -> str:
    group = memory_control_group.group_of_process(pid)
    if group is None:
        remedy = _HOST_REMEDY
    elif any(part.startswith(memory_control_group.STEP_GROUP_PREFIX) for part in group.parts):
        remedy = _NESTED_REMEDY
    elif server_discovery.SYSTEMD_UNIT_NAME not in group.parts:
        remedy = _TERMINAL_REMEDY
    else:
        remedy = _RESTART_REMEDY if _service_is_delegated(unit) else _INSTALL_REMEDY
    return remedy


def check_memory_limit(start: Path | None = None, home: Path | None = None) -> MemoryLimit:
    """Return which memory limit steps get from the server that runs them.

    The running server decides, else the installed service definition, else this process.
    """
    home_directory = Path.home() if home is None else home
    unit = home_directory / _SERVICE_UNIT
    pid = _running_server_pid((Path.cwd() if start is None else start).resolve(), home_directory)
    has_control_groups = memory_control_group.group_of_process() is not None
    environment: Mapping[str, str]
    if pid is not None:
        environment = _environment_of_process(pid)
        control_group = memory_control_group.step_group_parent(pid) is not None
        subject = f"running server, pid {pid}"
        remedy = _running_server_remedy(pid, unit)
    elif unit.is_file():
        environment = _environment_of_unit(unit)
        control_group = has_control_groups and _service_is_delegated(unit)
        subject = "installed service, not running"
        remedy = _INSTALL_REMEDY if has_control_groups else _HOST_REMEDY
    else:
        environment = os.environ
        control_group = memory_control_group.step_group_parent() is not None
        subject = "this process; no running server or installed service was found"
        remedy = _TERMINAL_REMEDY if has_control_groups else _HOST_REMEDY
    configured = _is_limit(environment.get(SANDBOX_MEMORY_MB_ENV_VAR))
    return MemoryLimit(control_group, subject, remedy, configured)
