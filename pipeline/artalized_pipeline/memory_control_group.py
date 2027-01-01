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

"""One cgroup v2 group for everything a node execution starts.

The group ends all of it together, tells when the kernel ended it for memory, and carries the
memory limit when the operator configured one.

The layout below the systemd unit or scope that runs the server:

- ``<unit>/artalized-server`` holds the server and its engine workers. cgroup v2 allows no
  processes in a group that hands controllers to its children, so the server moves itself out of
  the unit's own group at startup (:func:`enter_server_group`).
- ``<unit>/step-<engine pid>-<id>`` holds one execution, with a configured limit as its
  ``memory.max``.

A process may create step groups only while it runs in the server group. A server started inside a
step is in a ``step-`` group, so it creates none and stays inside the group of that step.
"""

from __future__ import annotations

import contextlib
import logging
import os
import signal
import subprocess
import time
import uuid
from pathlib import Path

CGROUP_ROOT = Path("/sys/fs/cgroup")
PROC_ROOT = Path("/proc")
SERVER_GROUP_NAME = "artalized-server"
STEP_GROUP_PREFIX = "step-"

_SYSTEMCTL_TIMEOUT_SECONDS = 10
_USER_MANAGER_UNIT_PREFIX = "user@"
# Well below the 5 s the server gives a signalled engine to end its steps.
_REMOVE_TIMEOUT_SECONDS = 2.0
_REMOVE_POLL_SECONDS = 0.01

_LOGGER = logging.getLogger(__name__)


def group_of_process(pid: int | str = "self") -> Path | None:
    """Return the cgroup v2 directory of a process, or None when it cannot be read."""
    try:
        lines = (PROC_ROOT / str(pid) / "cgroup").read_text().splitlines()
    except OSError:
        return None
    paths = [line[len("0::") :] for line in lines if line.startswith("0::")]
    if not paths or not (CGROUP_ROOT / "cgroup.controllers").is_file():
        return None
    return CGROUP_ROOT / paths[0].lstrip("/")


def _hands_out_memory(group: Path) -> bool:
    try:
        return "memory" in (group / "cgroup.subtree_control").read_text().split()
    except OSError:
        return False


def step_group_parent(pid: int | str = "self") -> Path | None:
    """Return the group in which the process creates step groups, or None when it cannot."""
    group = group_of_process(pid)
    if group is None or group.name != SERVER_GROUP_NAME or not _hands_out_memory(group.parent):
        return None
    return group.parent


def _is_delegated(group: Path) -> bool:
    """Whether systemd leaves the inside of the group's unit or scope to the unit itself.

    Asked of systemd because the file permissions do not tell: every group below a user manager
    is writable for its user, delegated or not.
    """
    if not group.name.endswith((".service", ".scope")):
        return False
    below_user_manager = any(
        part.startswith(_USER_MANAGER_UNIT_PREFIX) for part in group.parent.parts
    )
    command = ["systemctl", *(["--user"] if below_user_manager else [])]
    command += ["show", group.name, "--property=Delegate", "--value"]
    try:
        answer = subprocess.run(
            command, capture_output=True, text=True, timeout=_SYSTEMCTL_TIMEOUT_SECONDS
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return answer.returncode == 0 and answer.stdout.strip() == "yes"


def enter_server_group() -> str | None:
    """Move this process into the server group so that its steps can get their own groups.

    Called once at server start, before any other process is started. Repeating it is harmless:
    a server that re-executes itself is already in its group.

    Returns:
        None when step groups can be created, else the reason why not.
    """
    if step_group_parent() is not None:
        _remove_leftover_step_groups()
        return None
    unit_group = group_of_process()
    if unit_group is None:
        return "this host has no cgroup v2"
    if not _is_delegated(unit_group):
        return "the server does not run in a systemd unit or scope with Delegate=yes"
    server_group = unit_group / SERVER_GROUP_NAME
    try:
        server_group.mkdir(exist_ok=True)
        (server_group / "cgroup.procs").write_text("0")
        (unit_group / "cgroup.subtree_control").write_text("+memory")
    except OSError as error:
        with contextlib.suppress(OSError):
            (unit_group / "cgroup.procs").write_text("0")
        with contextlib.suppress(OSError):
            server_group.rmdir()
        return f"the control group of the server could not be set up ({error})"
    return None


def _remove_leftover_step_groups() -> None:
    """End and remove the step groups of engine processes that no longer run."""
    parent = step_group_parent()
    if parent is None:
        return
    for path in parent.glob(f"{STEP_GROUP_PREFIX}*"):
        engine_pid = path.name[len(STEP_GROUP_PREFIX) :].split("-")[0]
        if not (PROC_ROOT / engine_pid).exists():
            StepGroup(path).remove()


class StepGroup:
    """The control group of one execution."""

    def __init__(self, path: Path) -> None:
        self.path = path

    @classmethod
    def create(cls, limit_bytes: int | None) -> "StepGroup | None":
        """Create a group, or return None when impossible.

        ``limit_bytes`` limits the real memory of the group; None sets no limit.
        """
        parent = step_group_parent()
        if parent is None:
            return None
        group = cls(parent / f"{STEP_GROUP_PREFIX}{os.getpid()}-{uuid.uuid4().hex[:12]}")
        try:
            group.path.mkdir()
            # When memory runs out, the kernel ends the whole execution, never a part of it.
            (group.path / "memory.oom.group").write_text("1")
            if limit_bytes is not None:
                group._limit_memory(limit_bytes)
        except OSError as error:
            _LOGGER.warning(
                "No control group could be created for an execution (%s); a configured memory "
                "limit caps the address space of each of its processes instead.",
                error,
            )
            group.remove()
            return None
        return group

    def _limit_memory(self, limit_bytes: int) -> None:
        (self.path / "memory.max").write_text(str(limit_bytes))
        # Absent on a kernel without swap accounting.
        swap_limit = self.path / "memory.swap.max"
        if swap_limit.exists():
            swap_limit.write_text("0")

    def open_for_joining(self) -> int:
        """Return a descriptor; a process that writes ``0`` to it joins the group."""
        return os.open(self.path / "cgroup.procs", os.O_WRONLY | os.O_CLOEXEC)

    def _memory_events(self) -> tuple[int, int]:
        """Return how often the group reached its limit and how many processes were ended for memory.

        The kernel counts the second (``oom_kill``) for whatever memory ran out, and the first
        (``oom``) only for a limit of this group or of a group below it.
        """
        try:
            lines = (self.path / "memory.events").read_text().splitlines()
        except OSError:
            return 0, 0
        counts = dict(line.split() for line in lines)
        return int(counts.get("oom", 0)), int(counts.get("oom_kill", 0))

    def exceeded_memory_limit(self) -> bool:
        """Whether the kernel ended the execution for its own limit."""
        limit_reached, processes_ended = self._memory_events()
        return limit_reached > 0 and processes_ended > 0

    def ended_for_memory_outside_the_group(self) -> bool:
        """Whether the kernel ended the execution because the host, or a group above it, ran out."""
        limit_reached, processes_ended = self._memory_events()
        return limit_reached == 0 and processes_ended > 0

    def remove(self) -> None:
        """End every process left in the group and remove it; harmless when it is gone."""
        deadline = time.monotonic() + _REMOVE_TIMEOUT_SECONDS
        while self.path.is_dir():
            self._end_processes()
            try:
                self.path.rmdir()
            except OSError:
                if time.monotonic() > deadline:
                    return
                time.sleep(_REMOVE_POLL_SECONDS)

    def _end_processes(self) -> None:
        """Kill what is in the group now; repeated by the caller, as a process may fork meanwhile."""
        try:
            (self.path / "cgroup.kill").write_text("1")
        except OSError:
            # A kernel before 5.14 has no such file.
            self._kill_each_process()

    def _kill_each_process(self) -> None:
        try:
            pids = [int(line) for line in (self.path / "cgroup.procs").read_text().split()]
        except OSError:
            return
        for pid in pids:
            # A process outside this pid namespace reads as 0, which would signal the engine's own
            # process group.
            if pid > 0:
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.kill(pid, signal.SIGKILL)
