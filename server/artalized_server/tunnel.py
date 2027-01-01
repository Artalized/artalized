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

"""Supervisor for a server-managed ``cloudflared`` child process (REQ-PLATFORM-050).

Spawns cloudflared pointing at the loopback origin, parses its stderr for the public
address and readiness, restarts it with bounded exponential backoff after a crash and
tears it down on shutdown. It never resolves, downloads or updates the binary.
"""

import asyncio
import contextlib
import ctypes
import logging
import re
import signal
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_QUICK_URL_PATTERN = re.compile(r"https://([a-z0-9-]+\.trycloudflare\.com)")
_READY_MARKER = "Registered tunnel connection"
_PR_SET_PDEATHSIG = 1


class TunnelStatus(str, Enum):
    DISABLED = "disabled"
    STARTING = "starting"
    UP = "up"
    DOWN = "down"
    STOPPED = "stopped"


@dataclass(frozen=True)
class TunnelState:
    status: TunnelStatus
    url: str | None


def build_cloudflared_argv(
    binary: Path,
    origin_port: int,
    *,
    name: str | None,
    quick: bool,
    credentials_file: Path | None = None,
) -> list[str]:
    """Build the cloudflared command line; the origin is always loopback.

    ``--no-autoupdate`` keeps cloudflared from replacing its own binary.
    """
    origin = f"http://127.0.0.1:{origin_port}"
    if quick:
        return [str(binary), "tunnel", "--no-autoupdate", "--url", origin]
    argv = [str(binary), "tunnel", "--no-autoupdate", "run", "--url", origin]
    if credentials_file is not None:
        argv += ["--credentials-file", str(credentials_file)]
    argv.append(name or "")
    return argv


def _die_with_parent() -> None:
    # Linux only: have the kernel SIGTERM the child if this server is SIGKILLed.
    ctypes.CDLL(None).prctl(_PR_SET_PDEATHSIG, signal.SIGTERM)


class CloudflaredTunnel:
    def __init__(
        self,
        binary: Path,
        origin_port: int,
        *,
        name: str | None,
        hostname: str | None,
        quick: bool,
        credentials_file: Path | None = None,
        backoff_initial: float = 1.0,
        backoff_max: float = 30.0,
        ready_timeout: float = 30.0,
        on_ready: Callable[[TunnelState], None] | None = None,
    ) -> None:
        self._argv = build_cloudflared_argv(
            binary, origin_port, name=name, quick=quick, credentials_file=credentials_file
        )
        self._hostname = hostname
        self._quick = quick
        self._backoff_initial = backoff_initial
        self._backoff_max = backoff_max
        self._ready_timeout = ready_timeout
        self._on_ready = on_ready
        self._state = TunnelState(TunnelStatus.STARTING, None)
        self._process: asyncio.subprocess.Process | None = None
        self._supervisor_task: asyncio.Task | None = None
        self._stop_requested = False
        self._ready_event = asyncio.Event()

    def state(self) -> TunnelState:
        return self._state

    async def start(self) -> None:
        if self._supervisor_task is None:
            self._supervisor_task = asyncio.create_task(self._supervise())

    async def wait_ready(self, timeout: float | None = None) -> TunnelState:
        limit = self._ready_timeout if timeout is None else timeout
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._ready_event.wait(), timeout=limit)
        return self._state

    async def stop(self, grace: float = 5.0) -> None:
        self._stop_requested = True
        process = self._process
        if process is not None and process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                process.terminate()
            try:
                await asyncio.wait_for(process.wait(), timeout=grace)
            except asyncio.TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
                await process.wait()
        task = self._supervisor_task
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._set_state(TunnelStatus.STOPPED, self._state.url)

    def _set_state(self, status: TunnelStatus, url: str | None) -> None:
        self._state = TunnelState(status, url)

    async def _spawn(self) -> asyncio.subprocess.Process:
        kwargs: dict[str, Any] = {}
        if sys.platform.startswith("linux"):
            kwargs["preexec_fn"] = _die_with_parent
        return await asyncio.create_subprocess_exec(
            *self._argv,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
            **kwargs,
        )

    async def _supervise(self) -> None:
        failures = 0
        while not self._stop_requested:
            self._set_state(TunnelStatus.STARTING, self._state.url if not self._quick else None)
            self._process = await self._spawn()
            started = time.monotonic()
            await self._read_stderr(self._process)
            exit_code = await self._process.wait()
            if self._stop_requested:
                break
            logger.warning("cloudflared exited unexpectedly with code %s", exit_code)
            self._ready_event.clear()
            self._set_state(TunnelStatus.DOWN, None if self._quick else self._state.url)
            if time.monotonic() - started >= self._backoff_max:
                failures = 0
            delay = min(self._backoff_initial * 2**failures, self._backoff_max)
            failures += 1
            await asyncio.sleep(delay)

    async def _read_stderr(self, process: asyncio.subprocess.Process) -> None:
        quick_host: str | None = None
        assert process.stderr is not None
        async for raw in process.stderr:
            line = raw.decode("utf-8", errors="replace").rstrip()
            logger.debug("cloudflared: %s", line)
            match = _QUICK_URL_PATTERN.search(line)
            if self._quick and match:
                quick_host = match.group(1)
            if _READY_MARKER in line:
                host = quick_host if self._quick else self._hostname
                if host is not None:
                    was_up = self._state.status is TunnelStatus.UP
                    self._set_state(TunnelStatus.UP, f"wss://{host}")
                    self._ready_event.set()
                    if not was_up and self._on_ready is not None:
                        self._on_ready(self._state)
