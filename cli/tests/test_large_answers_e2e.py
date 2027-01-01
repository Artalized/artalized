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

"""Large answers over a real socket (REQ-CLI-042).

The size limit and the way a refused message closes the connection live in the real
``ServerClient``, so every case here runs it against a real WebSocket server that sends
scripted answers. The 20 MB record of the real server is covered by
``server/tests/test_long_run_cli_e2e.py``.
"""

import asyncio
import contextlib
import io
import json
import threading
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
import websockets

from artalized_cli import client as client_module
from artalized_cli import run_attach
from artalized_cli.app import build_arg_parser
from artalized_cli.client import ConnectionStatus, NotConnectedError, ServerClient
from artalized_cli.commands import EXIT_OK, EXIT_OTHER_SERVER, runs_supervision
from artalized_cli.commands import runs as runs_command
from artalized_cli.config import Config
from tests.server_thread import serve_until_stopped
from tests.test_subcommand_runs_fix import _FAILED_RUN_ID
from tests.test_subcommand_runs_fix import _handlers as _fix_handlers
from tests.test_subcommand_runs_supervision import _RUN_ID, _run
from tests.test_subcommand_runs_supervision import _handlers as _supervision_handlers

_WORKSPACE = Path("/workspace/project")
_LARGE = "x" * (2 * 1024 * 1024)
_LOWERED_LIMIT = 64 * 1024

Replies = dict | list[dict]


@contextlib.contextmanager
def _serving(handlers: dict[str, Callable[[dict], Replies]]) -> Iterator[str]:
    """A real server on its own thread; a handler returns one reply or the list to send."""
    loop = asyncio.new_event_loop()
    ready = threading.Event()
    urls: list[str] = []

    async def answer(ws) -> None:
        with contextlib.suppress(websockets.exceptions.ConnectionClosed):
            async for raw in ws:
                message = json.loads(raw)
                handler = handlers.get(message["type"])
                replies = handler(message) if handler else []
                for reply in replies if isinstance(replies, list) else [replies]:
                    await asyncio.sleep(reply.pop("delay", 0))
                    await ws.send(json.dumps(reply))

    async def boot() -> websockets.Server:
        server = await websockets.serve(answer, "127.0.0.1", 0)
        urls.append(f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}")
        ready.set()
        return server

    thread = threading.Thread(target=serve_until_stopped, args=(loop, boot), daemon=True)
    thread.start()
    assert ready.wait(timeout=10), "the scripted server did not start"
    try:
        yield urls[0]
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=5)
        assert not thread.is_alive(), "the scripted server did not stop"


def _invoke(argv: list[str], handlers: dict) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    with _serving(handlers) as url:
        code = runs_command.run(
            build_arg_parser().parse_args(argv),
            Config(server_url=url),
            client_factory=lambda _config: ServerClient(url=url),
            workspace_root=_WORKSPACE,
            stdout=stdout,
            stderr=stderr,
            stdin_reader=lambda: "",
            signal_installer=lambda _event: lambda: None,
        )
    return code, stdout.getvalue(), stderr.getvalue()


def _large_run(status: str = "running", **members) -> dict:
    run = {**_run(status), **members}
    run["node_runs"][0]["output"] = _LARGE
    return run


def _dag(_message: dict) -> dict:
    node = {
        "id": "begin",
        "type": "agent",
        "run_state": "completed",
        "config": _LARGE,
        "repair_runs": [
            {"attempt": 1, "urgency": None, "item_key": None, "scope": f"{_RUN_ID}/repair/1"}
        ],
    }
    return {"type": "run_dag", "dag": {"variable_scope": _RUN_ID, "nodes": [node]}}


def _large_fix_handlers() -> dict:
    handlers = _fix_handlers()
    small_answer = handlers["runs.get"]

    def large_answer(message: dict) -> dict:
        answer = small_answer(message)
        answer["run"]["node_runs"][0]["output"] = _LARGE
        return answer

    return {**handlers, "runs.get": large_answer}


_AUDIT = {
    "status": "completed",
    "progress": {"done": 1, "total": 1},
    "token_cost": {"total": 85},
    "verdicts": [],
}
_REPAIRED_RUN = _large_run()
_REPAIRED_RUN["node_runs"][0]["variable_scope"] = f"{_RUN_ID}/repair/1"

_COMMANDS = {
    "audit": (
        ["runs", "audit", _RUN_ID],
        _supervision_handlers(_large_run(audit=_AUDIT)),
        "audit: completed 1/1 (0 findings, 85 tokens)",
    ),
    "repair": (
        ["runs", "repair", _RUN_ID, "begin"],
        _supervision_handlers(**{"runs.dag": _dag}),
        f"{_RUN_ID}/repair/1",
    ),
    "repair --attempt": (
        ["runs", "repair", _RUN_ID, "begin", "--attempt", "1"],
        _supervision_handlers(_REPAIRED_RUN, **{"runs.dag": _dag}),
        "begin: completed",
    ),
    "output": (
        ["runs", "output", _RUN_ID],
        _supervision_handlers(_large_run("completed", result="the result")),
        "the result",
    ),
    "answer": (
        ["runs", "answer", _RUN_ID, "ask", "--message", "yes", "--accept"],
        _supervision_handlers(_large_run()),
        "answered ask",
    ),
    "review": (
        ["runs", "review", _RUN_ID, "gate", "--approve"],
        _supervision_handlers(_large_run()),
        "approved gate",
    ),
    "fix": (
        ["runs", "fix", _FAILED_RUN_ID, "--json"],
        _large_fix_handlers(),
        "the script reads a file that does not exist",
    ),
    "dag": (
        ["runs", "dag", _RUN_ID],
        _supervision_handlers(**{"runs.dag": _dag}),
        f"scope {_RUN_ID}",
    ),
    "usage": (
        ["runs", "usage", _RUN_ID],
        _supervision_handlers(
            **{
                "runs.usage": lambda _msg: {
                    "type": "run_usage",
                    "invocations": [{"node_id": "begin", "input_tokens": 1234, "raw": _LARGE}],
                }
            }
        ),
        "1234",
    ),
    "interactions": (
        ["runs", "interactions", _RUN_ID, "begin"],
        _supervision_handlers(
            **{
                "runs.interactions": lambda _msg: {
                    "type": "run_interactions",
                    "turns": [{"turn_index": 0, "tool_name": "Read", "raw": _LARGE}],
                }
            }
        ),
        "Read",
    ),
    "incidents": (
        ["runs", "incidents", _RUN_ID],
        _supervision_handlers(
            **{
                "incidents.list": lambda _msg: {
                    "type": "incidents_list",
                    "incidents": [{"id": "inc-1", "node_id": "begin", "raw": _LARGE}],
                }
            }
        ),
        "incident inc-1 node begin",
    ),
    "list": (
        ["runs", "list"],
        _supervision_handlers(
            **{
                "runs.list": lambda _msg: {
                    "type": "runs_list",
                    "runs": [{**_run("completed", _LARGE), "pipeline_name": "build"}],
                }
            }
        ),
        _RUN_ID,
    ),
}


@pytest.mark.parametrize("command", _COMMANDS)
def test_a_command_that_reads_runs_takes_an_answer_above_one_mebibyte(command: str) -> None:
    argv, handlers, expected = _COMMANDS[command]

    code, out, err = _invoke(argv, handlers)

    assert (code, err) == (EXIT_OK, "")
    assert expected in out


def _subscribed(message: dict) -> dict:
    return {"type": "runs_subscribed", "scope": message["scope"], "scope_id": message["scope_id"]}


def _oversized_event(delay: float) -> dict:
    return {
        "type": "node_run_state_changed",
        "run_id": _RUN_ID,
        "status": "completed",
        "output": _LARGE,
        "delay": delay,
    }


class TestAnswerAboveTheLimit:
    @pytest.fixture(autouse=True)
    def _lowered_limit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(client_module, "MAX_MESSAGE_BYTES", _LOWERED_LIMIT, raising=False)

    @pytest.mark.parametrize(
        "argv", [["runs", "status", _RUN_ID, "--json"], ["runs", "attach", _RUN_ID]]
    )
    def test_the_error_names_the_request(
        self, argv: list[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(run_attach, "_RUN_EVENT_TIMEOUT_SECONDS", 0.2)
        handlers = _supervision_handlers(_large_run(), **{"runs.subscribe": _subscribed})

        code, _out, err = _invoke(argv, handlers)

        assert code == EXIT_OTHER_SERVER
        assert "error[answer_too_large]" in err
        assert "runs.get" in err
        assert "too large" in err
        assert "connection" not in err.lower()

    def test_an_oversized_event_while_attach_waits_names_no_request(self) -> None:
        handlers = _supervision_handlers(
            **{"runs.subscribe": lambda msg: [_subscribed(msg), _oversized_event(0.5)]}
        )

        code, _out, err = _invoke(["runs", "attach", _RUN_ID], handlers)

        assert code == EXIT_OTHER_SERVER
        assert "error[answer_too_large]: a message from the server was too large" in err
        assert "runs." not in err
        assert "connection" not in err.lower()

    def test_an_oversized_event_while_nothing_waits_is_reported_by_the_next_call(self) -> None:
        async def refused_call(url: str) -> NotConnectedError:
            client = ServerClient(url=url)
            await client.connect()
            try:
                await client.request(
                    {"type": "runs.subscribe", "scope": "run", "scope_id": _RUN_ID},
                    expected_types=("runs_subscribed",),
                )
                async with asyncio.timeout(10):
                    while client.status == ConnectionStatus.CONNECTED:
                        await asyncio.sleep(0.01)
                with pytest.raises(NotConnectedError) as raised:
                    await client.wait_for(("run_state_changed",), timeout=1)
            finally:
                await client.disconnect()
            return raised.value

        handlers = {"runs.subscribe": lambda msg: [_subscribed(msg), _oversized_event(0)]}
        with _serving(handlers) as url:
            error = asyncio.run(refused_call(url))

        assert "a message from the server was too large" in str(error)
        assert getattr(error, "code", None) == "answer_too_large"


@pytest.mark.parametrize("argv", [["runs", "status", _RUN_ID], ["runs", "attach", _RUN_ID]])
def test_an_unanswered_run_read_names_the_time_really_waited(
    argv: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run_attach, "_RUN_EVENT_TIMEOUT_SECONDS", 0.2)
    for module in (run_attach, runs_command, runs_supervision):
        monkeypatch.setattr(module, "RUN_READ_TIMEOUT_SECONDS", 1.0, raising=False)
    handlers = _supervision_handlers(**{"runs.get": lambda _msg: [], "runs.subscribe": _subscribed})

    code, _out, err = _invoke(argv, handlers)

    assert code == EXIT_OTHER_SERVER
    assert "error[server_timeout]: server did not answer within 1s" in err
