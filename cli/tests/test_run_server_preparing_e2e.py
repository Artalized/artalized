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

"""End-to-end proof that a run can be started while the server still prepares.

After a start the server answers ``pipeline.scan_inputs`` only once it has
prepared the pipeline. These tests drive ``artalized run`` through the real
``ServerClient`` against a real local WebSocket server that is slow to answer,
or never answers, that one request.
"""

import asyncio
import io
import json
import signal
import threading
from collections.abc import Awaitable, Callable
from pathlib import Path

import websockets

from artalized_cli.app import build_arg_parser
from artalized_cli.client import ServerClient
from artalized_cli.commands import EXIT_OK
from artalized_cli.commands import run as run_command
from artalized_cli.config import Config
from artalized_cli.project_config import ProjectConfig

_WORKSPACE = Path("/workspace/project")
_PIPELINE_ID = "pid-1"
_PIPELINE_NAME = "deploy"
_RUN_ID = "run-prepared-1"

# Longer than the 5 seconds the scan request was once allowed to take.
_SLOW_SCAN_SECONDS = 5.5
# How long an unanswered scan is held before the server gives up on the
# interrupt, so a signal that does not work fails the test instead of hanging it.
_INTERRUPT_SAFETY_NET_SECONDS = 5.0

_SCAN_ANSWER = {
    "type": "pipeline.scan_inputs",
    "pipeline_id": _PIPELINE_ID,
    "descriptors": [],
    "traits": {"interactive": False},
}

# Waits as the test needs, then returns the answer to the scan.
ScanResponder = Callable[[websockets.ServerConnection], Awaitable[dict]]


class _PreparingServer:
    """A real server whose answer to the scan is decided by the test."""

    def __init__(self, scan_responder: ScanResponder) -> None:
        self._scan_responder = scan_responder
        self.received: list[str] = []
        self.url = ""
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stopping: asyncio.Event | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        ready = threading.Event()

        async def _serve() -> None:
            self._loop = asyncio.get_running_loop()
            self._stopping = asyncio.Event()
            async with websockets.serve(self._handler, "127.0.0.1", 0) as server:
                port = server.sockets[0].getsockname()[1]
                self.url = f"ws://127.0.0.1:{port}"
                ready.set()
                await self._stopping.wait()

        self._thread = threading.Thread(target=lambda: asyncio.run(_serve()), daemon=True)
        self._thread.start()
        assert ready.wait(timeout=10), "preparing server did not start"

    def stop(self) -> None:
        assert self._loop is not None and self._stopping is not None and self._thread is not None
        self._loop.call_soon_threadsafe(self._stopping.set)
        self._thread.join(timeout=10)

    async def _handler(self, ws: websockets.ServerConnection) -> None:
        try:
            async for raw in ws:
                message = json.loads(raw)
                self.received.append(message["type"])
                await ws.send(json.dumps(await self._answer(ws, message)))
        except websockets.exceptions.ConnectionClosed:
            pass

    async def _answer(self, ws: websockets.ServerConnection, message: dict) -> dict:
        message_type = message["type"]
        if message_type == "pipeline.scan_inputs":
            answer = await self._scan_responder(ws)
        elif message_type == "auth":
            # Refused, the client goes on without a session.
            answer = {"type": "auth_error", "error": "no bypass"}
        elif message_type == "list_projects":
            answer = {
                "type": "projects_list",
                "projects": [
                    {"id": "proj-1", "name": "project", "workspace_path": str(_WORKSPACE)}
                ],
            }
        elif message_type == "list_pipelines":
            answer = {
                "type": "pipelines_list",
                "pipelines": [
                    {
                        "id": _PIPELINE_ID,
                        "name": _PIPELINE_NAME,
                        "workspace_path": str(_WORKSPACE),
                    }
                ],
            }
        elif message_type == "trigger_pipeline":
            answer = {
                "type": "pipeline_triggered",
                "pipeline_id": _PIPELINE_ID,
                "run_id": _RUN_ID,
            }
        else:
            answer = {"type": "error", "message": f"unsupported: {message_type}"}
        return answer


def _start(server: _PreparingServer, *options: str) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    exit_code = run_command.run(
        build_arg_parser().parse_args(["run", _PIPELINE_NAME, *options]),
        Config(server_url=server.url),
        client_factory=lambda config: ServerClient(url=config.server_url),
        project_config_loader=lambda: ProjectConfig(),
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
        signal_installer=lambda _event: lambda: None,
    )
    return exit_code, stdout.getvalue(), stderr.getvalue()


def test_detached_start_survives_a_slow_scan_and_creates_one_run() -> None:
    async def _answer_late(_ws: websockets.ServerConnection) -> dict:
        await asyncio.sleep(_SLOW_SCAN_SECONDS)
        return _SCAN_ANSWER

    server = _PreparingServer(_answer_late)
    server.start()
    try:
        exit_code, stdout, stderr = _start(server, "--detach")
    finally:
        server.stop()

    assert exit_code == EXIT_OK, stderr
    assert _RUN_ID in stdout
    assert server.received.count("trigger_pipeline") == 1
    assert len(stderr.splitlines()) == 1
    assert "still preparing" in stderr


def test_interrupt_during_the_scan_sends_no_trigger() -> None:
    async def _interrupt_the_command(ws: websockets.ServerConnection) -> dict:
        # The command awaits this answer inside asyncio.run in the main thread,
        # so this is the SIGINT that Ctrl-C sends it.
        main_thread_id = threading.main_thread().ident
        assert main_thread_id is not None
        signal.pthread_kill(main_thread_id, signal.SIGINT)
        # Python handles a signal that lands just before the event loop goes to sleep only at the
        # loop's next event. The ping is that event, so the outcome does not depend on timing.
        await ws.ping()
        await asyncio.wait_for(ws.wait_closed(), timeout=_INTERRUPT_SAFETY_NET_SECONDS)
        return _SCAN_ANSWER

    server = _PreparingServer(_interrupt_the_command)
    server.start()
    interrupted = False
    try:
        _start(server)
    except KeyboardInterrupt:
        interrupted = True
    finally:
        server.stop()

    assert "trigger_pipeline" not in server.received
    assert "runs.enter" not in server.received
    assert "pipeline.scan_inputs" in server.received
    assert interrupted
