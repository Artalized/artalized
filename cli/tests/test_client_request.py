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

import asyncio
import json
from collections.abc import AsyncIterator

import pytest
import websockets
from websockets.asyncio.server import ServerConnection, serve

from artalized_cli.client import (
    ConnectionStatus,
    NotConnectedError,
    ServerClient,
)


class _ScriptedServer:
    """In-process websocket server that replies to each inbound message with a scripted payload."""

    def __init__(self, responder) -> None:
        self._responder = responder
        self._server = None
        self.port: int = 0

    async def __aenter__(self) -> "_ScriptedServer":
        self._server = await serve(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        self._server.close()
        await self._server.wait_closed()

    async def _handle(self, ws: ServerConnection) -> None:
        async for raw in ws:
            msg = json.loads(raw)
            replies = self._responder(msg)
            if not isinstance(replies, list):
                replies = [replies]
            for reply in replies:
                await ws.send(json.dumps(reply))


@pytest.fixture
async def connected_client(request) -> AsyncIterator[tuple[ServerClient, _ScriptedServer]]:
    responder = getattr(request, "param", lambda msg: {"type": "ack"})
    async with _ScriptedServer(responder) as server:
        client = ServerClient(f"ws://127.0.0.1:{server.port}")
        await client.connect()
        assert client.status == ConnectionStatus.CONNECTED
        try:
            yield client, server
        finally:
            await client.disconnect()


@pytest.mark.parametrize(
    "connected_client",
    [lambda msg: {"type": "projects_list", "projects": []}],
    indirect=True,
)
class TestRequestResponse:
    async def test_request_returns_matching_response(
        self, connected_client: tuple[ServerClient, _ScriptedServer]
    ) -> None:
        client, _ = connected_client
        response = await client.request(
            {"type": "list_projects"},
            expected_types=["projects_list"],
        )
        assert response == {"type": "projects_list", "projects": []}


@pytest.mark.parametrize(
    "connected_client",
    [
        lambda msg: (
            {"type": "error", "message": "bad"}
            if msg["type"] == "add_project"
            else {"type": "unexpected"}
        )
    ],
    indirect=True,
)
class TestRequestMatchesAnyExpectedType:
    async def test_request_accepts_success_or_error(
        self, connected_client: tuple[ServerClient, _ScriptedServer]
    ) -> None:
        client, _ = connected_client
        response = await client.request(
            {"type": "add_project", "name": "x", "workspace_path": "/y"},
            expected_types=["project_added", "error"],
        )
        assert response["type"] == "error"
        assert response["message"] == "bad"


@pytest.mark.parametrize(
    "connected_client",
    [lambda msg: []],  # No reply at all
    indirect=True,
)
class TestRequestTimeout:
    async def test_request_times_out_when_no_reply(
        self, connected_client: tuple[ServerClient, _ScriptedServer]
    ) -> None:
        client, _ = connected_client
        with pytest.raises(asyncio.TimeoutError):
            await client.request(
                {"type": "list_projects"},
                expected_types=["projects_list"],
                timeout=0.05,
            )
        # After timeout, the waiter entry must be cleaned up so repeat
        # requests do not consume a stale slot.
        assert client._waiters == []


class TestRequestWhileDisconnected:
    async def test_request_without_connection_raises(self) -> None:
        client = ServerClient("ws://127.0.0.1:59998")
        with pytest.raises(NotConnectedError):
            await client.request({"type": "x"}, expected_types=["y"])


@pytest.mark.parametrize(
    "connected_client",
    [
        lambda msg: [
            {"type": "server_event", "payload": "broadcast"},
            {"type": "projects_list", "projects": []},
        ]
    ],
    indirect=True,
)
class TestNonMatchingMessagesFallThroughToOnMessage:
    async def test_unmatched_messages_go_to_on_message_callback(
        self, connected_client: tuple[ServerClient, _ScriptedServer]
    ) -> None:
        client, _ = connected_client
        received: list[dict] = []
        client._on_message = received.append
        response = await client.request(
            {"type": "list_projects"},
            expected_types=["projects_list"],
        )
        assert response["type"] == "projects_list"
        # The non-matching 'server_event' message must have been routed
        # through on_message instead of being swallowed.
        await asyncio.sleep(0.05)
        assert any(m["type"] == "server_event" for m in received)


class _DeadSocket:
    """A connection object whose writes fail the way a dropped socket does.

    Models the window the client cannot close by checking state: the peer has
    gone, but the listen task that owns ``_status`` has not been scheduled to
    observe it yet, so every pre-flight check still says CONNECTED and the frame
    write is what discovers the loss.
    """

    def __init__(self, error: Exception) -> None:
        self._error = error
        self.close_calls = 0

    async def send(self, _payload: str) -> None:
        raise self._error

    async def close(self) -> None:
        self.close_calls += 1
        raise self._error


def _closed_connection_error() -> websockets.exceptions.ConnectionClosedError:
    return websockets.exceptions.ConnectionClosedError(None, None)


def _client_on_dead_socket(error: Exception) -> tuple[ServerClient, _DeadSocket]:
    client = ServerClient("ws://127.0.0.1:59998")
    socket = _DeadSocket(error)
    client._ws = socket
    client._status = ConnectionStatus.CONNECTED
    return client, socket


class TestTransportFailureTranslation:
    """A socket that dies mid-send surfaces as ``NotConnectedError``, not a transport exception.

    ``NotConnectedError`` is the one signal callers guard. The pre-flight status
    check only covers the case where the listen task has already observed the
    close; the write itself covers the race where it has not. If the transport's
    own exception escaped instead, it would pass through every command handler
    and exit the CLI by traceback rather than by the documented exit-code
    contract.
    """

    async def test_request_translates_a_closed_socket(self) -> None:
        client, _ = _client_on_dead_socket(_closed_connection_error())

        with pytest.raises(NotConnectedError):
            await client.request({"type": "runs.get"}, expected_types=["run"])

    async def test_request_translates_an_os_error(self) -> None:
        client, _ = _client_on_dead_socket(ConnectionResetError("reset by peer"))

        with pytest.raises(NotConnectedError):
            await client.request({"type": "runs.get"}, expected_types=["run"])

    async def test_a_translated_failure_leaves_no_stale_waiter(self) -> None:
        # The waiter is registered before the send, so a send that raises must
        # still unregister it or the next request inherits a dead slot.
        client, _ = _client_on_dead_socket(_closed_connection_error())

        with pytest.raises(NotConnectedError):
            await client.request({"type": "runs.get"}, expected_types=["run"])

        assert client._waiters == []

    async def test_send_translates_a_closed_socket(self) -> None:
        client, _ = _client_on_dead_socket(_closed_connection_error())

        with pytest.raises(NotConnectedError):
            await client.send({"type": "runs.unsubscribe"})

    async def test_wait_for_without_connection_raises_not_connected(self) -> None:
        client = ServerClient("ws://127.0.0.1:59998")

        with pytest.raises(NotConnectedError):
            await client.wait_for(["run_state_changed"], timeout=0.05)

    async def test_send_without_connection_raises_not_connected(self) -> None:
        # A fire-and-forget write that returned silently on a dead client would
        # report success for a message the server never received, and would be
        # the one method of the three that answers this condition differently.
        client = ServerClient("ws://127.0.0.1:59998")

        with pytest.raises(NotConnectedError):
            await client.send({"type": "runs.unsubscribe"})

    async def test_disconnect_tolerates_a_closed_socket(self) -> None:
        # disconnect() runs from the commands' `finally` blocks, so a raise here
        # would replace an already-computed exit code.
        client, socket = _client_on_dead_socket(_closed_connection_error())

        await client.disconnect()

        assert socket.close_calls == 1
        assert client.status == ConnectionStatus.DISCONNECTED


@pytest.mark.parametrize(
    "connected_client",
    [lambda msg: {"type": "projects_list", "projects": []}],
    indirect=True,
)
class TestRequestAfterPeerClose:
    async def test_request_on_a_really_closed_socket_raises_not_connected(
        self, connected_client: tuple[ServerClient, _ScriptedServer]
    ) -> None:
        # The same failure against a real peer close rather than a stub: whether
        # the listen task has already flipped the status or the send is what
        # discovers the loss, the caller sees exactly one exception type.
        client, server = connected_client
        await server.__aexit__(None, None, None)
        await asyncio.sleep(0.05)

        with pytest.raises(NotConnectedError):
            await client.request(
                {"type": "list_projects"},
                expected_types=["projects_list"],
                timeout=1.0,
            )


class _CloseOnCueServer:
    """In-process server that holds the connection open until the test cues a close.

    The pre-flight status check and the send translation both need a round-trip
    to be starting; this server models the case where none is — the client is
    parked waiting for a server-pushed event and the peer hangs up underneath it.
    Cueing the close from the test is what makes the waiter provably parked
    first, rather than racing the close against the ``wait_for`` call.
    """

    def __init__(self) -> None:
        self._server = None
        self.port: int = 0
        self.close_now = asyncio.Event()

    async def __aenter__(self) -> "_CloseOnCueServer":
        self._server = await serve(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        self.close_now.set()
        self._server.close()
        await self._server.wait_closed()

    async def _handle(self, ws: ServerConnection) -> None:
        await self.close_now.wait()
        await ws.close()


class TestPeerCloseUnblocksParkedWaiters:
    """A peer close reaches a waiter that has nothing of its own in flight.

    A parked ``wait_for`` cannot discover the loss itself: it already passed the
    pre-flight check and has no send to fail. Without the listen task failing
    the parked future, the caller blocks for its full timeout — for the attach
    loop, up to an hour — and then reports a no-event timeout for what is really
    a lost connection.
    """

    async def test_a_parked_wait_for_fails_immediately_when_the_peer_hangs_up(
        self,
    ) -> None:
        async with _CloseOnCueServer() as server:
            client = ServerClient(f"ws://127.0.0.1:{server.port}")
            await client.connect()
            try:
                waiter = asyncio.ensure_future(
                    client.wait_for(["run_state_changed"], timeout=3600.0)
                )
                await asyncio.sleep(0.05)
                assert client._waiters, "the waiter never parked"

                server.close_now.set()

                # The outer timeout is the assertion: an hour-long ceiling that
                # is honoured instead of pre-empted would hang this test.
                with pytest.raises(NotConnectedError):
                    await asyncio.wait_for(waiter, timeout=5.0)
                assert client._waiters == []
            finally:
                await client.disconnect()
