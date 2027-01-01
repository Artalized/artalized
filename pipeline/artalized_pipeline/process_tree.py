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
"""List and kill the processes below a child, read from ``/proc``."""

from __future__ import annotations

import os
import signal
from collections.abc import Mapping

_PROCESS_TABLE = "/proc"


def _stat_fields(pid: int) -> list[str] | None:
    """The fields of ``/proc/<pid>/stat`` from field 3 (state) on, or None when unreadable."""
    try:
        with open(f"{_PROCESS_TABLE}/{pid}/stat", encoding="utf-8") as stat_file:
            raw = stat_file.read()
    except OSError:
        return None
    # Field 2 (comm) is parenthesized and may contain spaces, so split after it.
    return raw.rsplit(")", 1)[-1].split()


def descendant_processes(root_pid: int) -> dict[int, int]:
    """The processes below ``root_pid``, as pid to start time (empty off Linux).

    The start time tells a remembered process from a later one that reuses its pid.
    """
    children_of: dict[int, list[tuple[int, int]]] = {}
    try:
        entries = os.listdir(_PROCESS_TABLE)
    except OSError:
        return {}
    for entry in entries:
        if not entry.isdigit():
            continue
        fields = _stat_fields(int(entry))
        if fields is None:
            continue
        # Fields 4 (parent pid) and 22 (start time).
        children_of.setdefault(int(fields[1]), []).append((int(entry), int(fields[19])))
    descendants: dict[int, int] = {}
    pending = [root_pid]
    while pending:
        for child_pid, start_time in children_of.get(pending.pop(), []):
            descendants[child_pid] = start_time
            pending.append(child_pid)
    return descendants


def kill_quietly(processes: Mapping[int, int]) -> None:
    """SIGKILL every pid that still has its recorded start time and is ours to signal."""
    for pid, start_time in processes.items():
        fields = _stat_fields(pid)
        if fields is None or int(fields[19]) != start_time:
            continue
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass
