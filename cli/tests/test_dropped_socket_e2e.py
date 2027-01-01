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

"""A server that drops the socket mid-flow is reported, never raised.

An in-process fake cannot demonstrate this claim: the failure lives in the real
``ServerClient``'s frame write, which only happens against a real socket that a
real peer has closed. A restarted server -- or a proxy that times a connection
out -- closes the connection while the CLI sits between two round-trips, and the
next send is what discovers it. These invocations run through the real client
against a real local WebSocket server that hangs up on cue.

Two contracts are under test. A blocking or one-shot command whose round-trip
dies owes the caller a structured ``error[...]`` line and a documented exit code
(REQ-CLI-017 AC-003/AC-007), never a Python stack trace. And a run that already
reached its terminal state keeps its exit code even if the socket dies before
the advisory teardown -- the teardown must not overwrite a computed result.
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
from artalized_cli.commands import EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.commands import run as run_command
from artalized_cli.commands import runs as runs_command
from artalized_cli.config import Config
from artalized_cli.project_config import ProjectConfig

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_PIPELINE_ID = "pid-1"
_PIPELINE_NAME = "build"
_RUN_ID = "run-dropped-1"


class _HangUpServer:
    """A real server that answers normally, then closes the socket on cue.

    ``drop_after`` names the message type whose reply is the last thing the
    client receives: the reply is sent, then the connection is closed outright.
    That places the close in the gap between two round-trips, which is exactly
    where the client's pre-flight status check cannot help -- the next send is
    what fails.
    """

    def __init__(self, drop_after: str, close_code: int = 1000) -> None:
        self._drop_after = drop_after
        self._close_code = close_code
        self.run_status = "running"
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
        assert ready.wait(timeout=10), "hang-up server did not start"

    def stop(self) -> None:
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=5)

    async def _handler(self, ws) -> None:
        try:
            async for raw in ws:
                msg = json.loads(raw)
                for reply in self._replies_for(msg):
                    await ws.send(json.dumps(reply))
                if msg.get("type") == self._drop_after:
                    await ws.close(self._close_code)
                    return
        except websockets.exceptions.ConnectionClosed:
            pass

    def _replies_for(self, msg: dict) -> list[dict]:
        msg_type = msg.get("type")
        if msg_type == "list_projects":
            return [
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
            ]
        if msg_type == "list_pipelines":
            return [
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
            ]
        if msg_type == "pipeline.scan_inputs":
            return [
                {
                    "type": "pipeline.scan_inputs",
                    "pipeline_id": _PIPELINE_ID,
                    "descriptors": [],
                    "traits": {"interactive": False},
                }
            ]
        if msg_type == "trigger_pipeline":
            return [
                {
                    "type": "pipeline_triggered",
                    "pipeline_id": _PIPELINE_ID,
                    "run_id": _RUN_ID,
                }
            ]
        if msg_type == "runs.get":
            return [
                {
                    "type": "run",
                    "run": {
                        "id": _RUN_ID,
                        "status": self.run_status,
                        "node_runs": [{"node_name": "build", "status": "running"}],
                    },
                }
            ]
        if msg_type == "runs.subscribe":
            return [
                {
                    "type": "runs_subscribed",
                    "scope": msg.get("scope"),
                    "scope_id": msg.get("scope_id"),
                },
                {
                    "type": "run_state_changed",
                    "run_id": _RUN_ID,
                    "status": self.run_status,
                },
            ]
        if msg_type == "runs.unsubscribe":
            return [
                {
                    "type": "runs_unsubscribed",
                    "scope": msg.get("scope"),
                    "scope_id": msg.get("scope_id"),
                }
            ]
        return []


def _client_factory(url: str) -> Callable[[Config], ServerClient]:
    def _factory(_config: Config) -> ServerClient:
        return ServerClient(url=url)

    return _factory


def _noop_signal_installer(_event):
    return lambda: None


def _run_on_thread(target: Callable[[dict], None], timeout: float = 30.0) -> dict:
    """Drive a blocking CLI invocation off-thread so a hang fails the test."""
    result: dict = {}
    thread = threading.Thread(target=target, args=(result,), daemon=True)
    thread.start()
    thread.join(timeout=timeout)
    assert not thread.is_alive(), "the CLI invocation hung"
    return result


def _invoke_runs(argv: list[str], url: str) -> dict:
    def _target(result: dict) -> None:
        out = io.StringIO()
        err = io.StringIO()
        result["rc"] = runs_command.run(
            build_arg_parser().parse_args(argv),
            Config(server_url=url),
            client_factory=_client_factory(url),
            workspace_root=_WORKSPACE,
            stdout=out,
            stderr=err,
            stdin_reader=lambda: "",
            signal_installer=_noop_signal_installer,
        )
        result["out"] = out.getvalue()
        result["err"] = err.getvalue()

    return _run_on_thread(_target)


def _invoke_run(argv: list[str], url: str) -> dict:
    def _target(result: dict) -> None:
        out = io.StringIO()
        err = io.StringIO()
        result["rc"] = run_command.run(
            build_arg_parser().parse_args(argv),
            Config(server_url=url),
            client_factory=_client_factory(url),
            project_config_loader=lambda: ProjectConfig(),
            workspace_root=_WORKSPACE,
            stdout=out,
            stderr=err,
            stdin_reader=lambda: "",
            signal_installer=_noop_signal_installer,
        )
        result["out"] = out.getvalue()
        result["err"] = err.getvalue()

    return _run_on_thread(_target)


def _assert_reported_not_raised(result: dict) -> None:
    assert result.get("rc") == EXIT_OTHER_SERVER, result
    assert "error[" in result["err"], result["err"]
    assert "Traceback" not in result["err"], result["err"]


class TestDroppedSocketIsReported:
    def test_runs_status_reports_a_socket_dropped_before_the_run_query(self) -> None:
        server = _HangUpServer(drop_after="list_projects")
        server.start()
        try:
            result = _invoke_runs(["runs", "status", _RUN_ID], server.url)
        finally:
            server.stop()

        _assert_reported_not_raised(result)

    def test_runs_attach_reports_a_socket_dropped_before_the_subscribe(self) -> None:
        server = _HangUpServer(drop_after="list_projects")
        server.start()
        try:
            result = _invoke_runs(["runs", "attach", _RUN_ID], server.url)
        finally:
            server.stop()

        _assert_reported_not_raised(result)

    def test_runs_attach_reports_a_socket_dropped_while_the_loop_is_parked(
        self,
    ) -> None:
        # The other cases place the close where the *next send* discovers it.
        # Here the run is still running when the peer hangs up, so the attach
        # loop is parked in its hour-long event wait with nothing of its own in
        # flight -- the case where only the listen task knows the socket is
        # gone. `_run_on_thread`'s timeout is the real assertion: a loop that
        # waits out its ceiling and then reports `attach_timeout` hangs here.
        server = _HangUpServer(drop_after="runs.subscribe")
        server.run_status = "running"
        server.start()
        try:
            result = _invoke_runs(["runs", "attach", _RUN_ID], server.url)
        finally:
            server.stop()

        _assert_reported_not_raised(result)
        assert "error[connection_lost]" in result["err"], result["err"]

    def test_a_close_for_size_that_the_server_sent_is_a_lost_connection(self) -> None:
        # 1009 from the server means it refused what the client sent, so no answer was too
        # large. The client echoes the code, which must not be read as its own refusal.
        server = _HangUpServer(drop_after="runs.subscribe", close_code=1009)
        server.start()
        try:
            result = _invoke_runs(["runs", "attach", _RUN_ID], server.url)
        finally:
            server.stop()

        _assert_reported_not_raised(result)
        assert "error[connection_lost]" in result["err"], result["err"]

    def test_attached_run_reports_a_socket_dropped_mid_launch(self) -> None:
        server = _HangUpServer(drop_after="list_pipelines")
        server.start()
        try:
            result = _invoke_run(["run", _PIPELINE_NAME, "--attach"], server.url)
        finally:
            server.stop()

        _assert_reported_not_raised(result)


class TestDroppedTeardownKeepsTheExitCode:
    def test_a_completed_run_still_exits_zero_when_the_socket_dies_at_teardown(
        self,
    ) -> None:
        # The run reaches its terminal state and only then does the socket die,
        # so the failing round-trip is the advisory `runs.unsubscribe` issued
        # from the attach loop's `finally`. A teardown error there would replace
        # a success with a traceback -- the outcome the guard exists to prevent.
        server = _HangUpServer(drop_after="runs.subscribe")
        server.run_status = "completed"
        server.start()
        try:
            result = _invoke_runs(["runs", "attach", _RUN_ID], server.url)
        finally:
            server.stop()

        assert result.get("rc") == EXIT_OK, result
        assert f"run {_RUN_ID} completed" in result["out"]
        assert "Traceback" not in result["err"], result["err"]
