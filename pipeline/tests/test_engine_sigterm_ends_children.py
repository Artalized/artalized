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

"""REQ-PIPELINE-121 AC-003: a SIGTERM to the engine ends its agent and script process groups.

Each agent or script process runs in its own session, and an agent's commands run in sessions
of their own again, so ending the engine alone leaves them running. The engine installs a
SIGTERM handler that ends all of them first.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

from tests._helpers import is_running

_GRACE_SECONDS = 5.0

_ENGINE_STAND_IN = """
import asyncio
from pathlib import Path

from artalized_pipeline.sandbox import (
    SandboxPolicy,
    end_extension_processes_on_sigterm,
    spawn_extension,
)


async def main():
    end_extension_processes_on_sigterm()
    policy = SandboxPolicy.for_execution(Path("/tmp"), home_dir=Path("/tmp"), env={"PATH": "/usr/bin:/bin"})
    process = await spawn_extension(
        ["/bin/sh", "-c", "setsid sh -c 'echo $$; exec sleep 300' & wait"],
        policy,
        enforced=False,
        stdout=asyncio.subprocess.PIPE,
    )
    grandchild_pid = (await process.stdout.readline()).decode().strip()
    print(process.pid, grandchild_pid, flush=True)
    await process.wait()


asyncio.run(main())
"""


def _wait_until_gone(pids: list[int]) -> list[int]:
    deadline = time.monotonic() + _GRACE_SECONDS
    alive = [pid for pid in pids if is_running(pid)]
    while alive and time.monotonic() < deadline:
        time.sleep(0.05)
        alive = [pid for pid in alive if is_running(pid)]
    return alive


def test_sigterm_to_the_engine_ends_the_process_groups_of_its_extensions():
    # unread-pipe-ok: the stand-in prints one PID line, read before SIGTERM
    engine = subprocess.Popen(
        [sys.executable, "-c", _ENGINE_STAND_IN],
        stdout=subprocess.PIPE,
        text=True,
    )
    child_pids: list[int] = []
    try:
        child_pids = [int(pid) for pid in engine.stdout.readline().split()]
        assert len(child_pids) == 2 and all(is_running(pid) for pid in child_pids)

        engine.send_signal(signal.SIGTERM)
        engine.wait(timeout=_GRACE_SECONDS)
        survivors = _wait_until_gone(child_pids)
    finally:
        for pid in child_pids:
            if is_running(pid):
                os.kill(pid, signal.SIGKILL)
        if engine.poll() is None:
            engine.kill()

    assert engine.returncode == -signal.SIGTERM
    assert survivors == []
