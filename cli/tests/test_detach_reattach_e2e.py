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

"""End-to-end proof that detaching an interactive run never strands it.

The claim under test spans two separate CLI invocations over two separate
connections, so a synchronous in-process fake cannot demonstrate it: the first
process must genuinely go away while the run stays paused server-side, and the
second must arrive later and find the same open turn. This drives both
invocations against a real local WebSocket server through the real
``ServerClient``.

The server models the parts of the contract that matter here: the run keeps its
open human-input turn across the disconnect, and a fresh run-scope subscription
replays that still-open turn to whoever attaches next — which is exactly what
makes ``artalized runs attach`` a recovery surface rather than a convenience.
"""

import asyncio
import io
import json
import threading
from collections.abc import Callable
from pathlib import Path

import websockets

from artalized_cli.app import build_arg_parser
from artalized_cli.client import ServerClient
from artalized_cli.commands import EXIT_OK
from artalized_cli.commands import run as run_command
from artalized_cli.commands import runs as runs_command
from artalized_cli.config import Config
from artalized_cli.project_config import ProjectConfig

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_PIPELINE_ID = "pid-1"
_PIPELINE_NAME = "hitl-dialogue"
_RUN_ID = "run-detached-1"
_NODE_RUN_ID = "nr-gate"
_PROMPT = "Approve the deployment?"


class _DetachableRunServer:
    """A real server holding one interactive run across client disconnects.

    State lives on the server, not on a connection: ``gate_open`` stays true
    from the moment the run is triggered until a client finalises the turn, and
    every fresh run-scope subscription replays the open turn. That is the whole
    point of the test — the run outlives the process that started it.
    """

    def __init__(self) -> None:
        self.gate_open = False
        self.run_status = "pending"
        self.answers: list[str] = []
        self.connections = 0
        self._loop: asyncio.AbstractEventLoop | None = None
        self._server = None
        self._thread: threading.Thread | None = None
        self.url = ""

    def start(self) -> None:
        ready = threading.Event()

        def _serve() -> None:
            self._loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self._loop)

            async def _boot() -> None:
                self._server = await websockets.serve(self._handler, "127.0.0.1", 0)
                port = self._server.sockets[0].getsockname()[1]
                self.url = f"ws://127.0.0.1:{port}"
                ready.set()

            self._loop.run_until_complete(_boot())
            self._loop.run_forever()

        self._thread = threading.Thread(target=_serve, daemon=True)
        self._thread.start()
        assert ready.wait(timeout=10), "detachable run server did not start"

    def stop(self) -> None:
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=5)

    async def _handler(self, ws) -> None:
        self.connections += 1
        try:
            async for raw in ws:
                await self._dispatch(ws, json.loads(raw))
        except websockets.exceptions.ConnectionClosed:
            pass

    async def _dispatch(self, ws, msg: dict) -> None:
        msg_type = msg.get("type")
        if msg_type == "list_pipelines":
            await ws.send(
                json.dumps(
                    {
                        "type": "pipelines_list",
                        "pipelines": [
                            {
                                "id": _PIPELINE_ID,
                                "name": _PIPELINE_NAME,
                                "workspace_path": str(_WORKSPACE),
                            }
                        ],
                    }
                )
            )
        elif msg_type == "list_projects":
            await ws.send(
                json.dumps(
                    {
                        "type": "projects_list",
                        "projects": [
                            {
                                "id": _PROJECT_ID,
                                "name": "project",
                                "workspace_path": str(_WORKSPACE),
                            }
                        ],
                    }
                )
            )
        elif msg_type == "pipeline.scan_inputs":
            await ws.send(
                json.dumps(
                    {
                        "type": "pipeline.scan_inputs",
                        "pipeline_id": _PIPELINE_ID,
                        "descriptors": [],
                        "traits": {"interactive": True},
                    }
                )
            )
        elif msg_type == "trigger_pipeline":
            # The run starts and immediately reaches its gate. No client is
            # required to be listening for this to happen.
            self.run_status = "running"
            self.gate_open = True
            await ws.send(
                json.dumps(
                    {
                        "type": "pipeline_triggered",
                        "pipeline_id": _PIPELINE_ID,
                        "run_id": _RUN_ID,
                    }
                )
            )
        elif msg_type == "runs.get":
            await ws.send(
                json.dumps(
                    {
                        "type": "run",
                        "run": {
                            "id": _RUN_ID,
                            "status": self.run_status,
                            "node_runs": [
                                {
                                    "node_name": "approve",
                                    "status": "hitl_needed" if self.gate_open else "completed",
                                }
                            ],
                        },
                    }
                )
            )
        elif msg_type == "runs.subscribe":
            await ws.send(
                json.dumps(
                    {
                        "type": "runs_subscribed",
                        "scope": msg.get("scope"),
                        "scope_id": msg.get("scope_id"),
                    }
                )
            )
            await self._replay(ws)
        elif msg_type == "hitl.get":
            await ws.send(
                json.dumps(
                    {
                        "type": "hitl.get_chunk",
                        "run_id": _RUN_ID,
                        "node_run_id": _NODE_RUN_ID,
                        "index": 0,
                        "turn_index": 0,
                        "content": _PROMPT,
                        "final": True,
                    }
                )
            )
        elif msg_type == "hitl.respond.message":
            self.answers.append(msg.get("response", ""))
            await ws.send(
                json.dumps(
                    {
                        "type": "hitl.respond.message_ok",
                        "run_id": _RUN_ID,
                        "node_run_id": _NODE_RUN_ID,
                    }
                )
            )
        elif msg_type == "hitl.respond.accept":
            self.gate_open = False
            self.run_status = "completed"
            await ws.send(
                json.dumps(
                    {
                        "type": "hitl.respond.accept_ok",
                        "run_id": _RUN_ID,
                        "node_run_id": _NODE_RUN_ID,
                    }
                )
            )
            await ws.send(
                json.dumps(
                    {
                        "type": "run_state_changed",
                        "run_id": _RUN_ID,
                        "status": "completed",
                    }
                )
            )
        elif msg_type == "runs.unsubscribe":
            await ws.send(
                json.dumps(
                    {
                        "type": "runs_unsubscribed",
                        "scope": msg.get("scope"),
                        "scope_id": msg.get("scope_id"),
                    }
                )
            )

    async def _replay(self, ws) -> None:
        """Replay the run's current state to a freshly-subscribed client."""
        if self.gate_open:
            await ws.send(
                json.dumps(
                    {
                        "type": "hitl.pending",
                        "run_id": _RUN_ID,
                        "node_run_id": _NODE_RUN_ID,
                        "turn_index": 0,
                        "node_label": "approve",
                    }
                )
            )
            return
        await ws.send(
            json.dumps(
                {
                    "type": "run_state_changed",
                    "run_id": _RUN_ID,
                    "status": self.run_status,
                }
            )
        )


def _client_factory(url: str) -> Callable[[Config], ServerClient]:
    def _factory(_config: Config) -> ServerClient:
        return ServerClient(url=url)

    return _factory


def _noop_signal_installer(_event):
    return lambda: None


def _run_on_thread(target: Callable[[dict], None], timeout: float = 20.0) -> dict:
    """Drive a blocking CLI invocation off-thread so a hang fails the test."""
    result: dict = {}
    thread = threading.Thread(target=target, args=(result,), daemon=True)
    thread.start()
    thread.join(timeout=timeout)
    assert not thread.is_alive(), "the CLI invocation hung"
    return result


class TestDetachThenReattach:
    def test_detached_interactive_run_stays_answerable_after_reattach(self) -> None:
        server = _DetachableRunServer()
        server.start()
        try:
            # 1. Detach. The submission returns immediately, the process ends,
            #    and its connection closes — while the run sits at its gate.
            stdout = io.StringIO()
            stderr = io.StringIO()
            detach_rc = run_command.run(
                build_arg_parser().parse_args(["run", _PIPELINE_NAME, "--detach"]),
                Config(server_url=server.url),
                client_factory=_client_factory(server.url),
                project_config_loader=lambda: ProjectConfig(),
                workspace_root=_WORKSPACE,
                stdout=stdout,
                stderr=stderr,
                signal_installer=_noop_signal_installer,
            )

            assert detach_rc == EXIT_OK
            assert _RUN_ID in stdout.getvalue()
            # The interactive trait was read off the pre-trigger scan and the
            # caller was told where the gate must be answered.
            assert "interactive" in stderr.getvalue()
            assert "runs attach" in stderr.getvalue()
            # The gate is open server-side with nobody attached: the run is
            # paused, not failed and not abandoned.
            assert server.gate_open is True
            assert server.run_status == "running"

            # 2. A separate invocation asks where the run is, without blocking.
            status_out = io.StringIO()
            status_rc = runs_command.run(
                build_arg_parser().parse_args(["runs", "status", _RUN_ID]),
                Config(server_url=server.url),
                client_factory=_client_factory(server.url),
                workspace_root=_WORKSPACE,
                stdout=status_out,
                stderr=io.StringIO(),
                signal_installer=_noop_signal_installer,
            )

            assert status_rc == EXIT_OK
            assert "running" in status_out.getvalue()
            assert "approve: hitl_needed" in status_out.getvalue()

            # 3. A third invocation re-attaches, finds the still-open turn,
            #    answers it, and blocks through to completion.
            def _attach(result: dict) -> None:
                out = io.StringIO()
                result["rc"] = runs_command.run(
                    build_arg_parser().parse_args(["runs", "attach", _RUN_ID]),
                    Config(server_url=server.url),
                    client_factory=_client_factory(server.url),
                    workspace_root=_WORKSPACE,
                    stdout=out,
                    stderr=io.StringIO(),
                    stdin_reader=lambda: "yes",
                    signal_installer=_noop_signal_installer,
                )
                result["out"] = out.getvalue()

            attach_result = _run_on_thread(_attach)

            assert attach_result["rc"] == EXIT_OK
            assert _PROMPT in attach_result["out"]
            assert f"run {_RUN_ID} completed" in attach_result["out"]
            assert server.answers == ["yes"]
            assert server.gate_open is False
            # Three distinct connections: detaching genuinely let go of the run.
            assert server.connections >= 3
        finally:
            server.stop()
