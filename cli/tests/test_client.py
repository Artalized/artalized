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

import websockets

from artalized_cli.client import ConnectionStatus, ServerClient


class TestServerClient:
    def test_initial_status_is_disconnected(self) -> None:
        client = ServerClient("ws://127.0.0.1:9999")

        assert client.status == ConnectionStatus.DISCONNECTED
        assert client.error_message is None

    async def test_connect_to_unavailable_server_sets_error(self) -> None:
        statuses: list[ConnectionStatus] = []
        client = ServerClient(
            "ws://127.0.0.1:59999",
            on_status_change=lambda s: statuses.append(s),
        )

        await client.connect()

        assert client.status == ConnectionStatus.ERROR
        assert client.error_message is not None
        assert ConnectionStatus.CONNECTING in statuses
        assert ConnectionStatus.ERROR in statuses

    async def test_disconnect_from_never_connected(self) -> None:
        client = ServerClient("ws://127.0.0.1:9999")

        await client.disconnect()

        assert client.status == ConnectionStatus.DISCONNECTED

    async def test_reconnect_loop_cancelled_on_disconnect(self) -> None:
        client = ServerClient("ws://127.0.0.1:59999")

        await client.connect()

        assert client.status == ConnectionStatus.ERROR
        assert client._reconnect_task is not None

        await client.disconnect()

        assert client.status == ConnectionStatus.DISCONNECTED
        assert client._reconnect_task is None or client._reconnect_task.done()


async def _serve_one(handler) -> tuple[str, asyncio.Event]:
    """Spawn a single-connection WebSocket server and return its URL + a ready event."""
    ready = asyncio.Event()
    server_holder: dict = {}

    async def _wrapped(ws):
        await handler(ws)

    server_holder["server"] = await websockets.serve(_wrapped, "127.0.0.1", 0)
    sockname = next(iter(server_holder["server"].sockets)).getsockname()
    url = f"ws://127.0.0.1:{sockname[1]}"
    ready.set()
    server_holder["url"] = url
    server_holder["ready"] = ready
    return server_holder


class TestServerClientEventBuffer:
    """``buffer_events`` closes the gap between consecutive ``wait_for`` calls.

    Reproduces bug-003: the server pushes one frame per detected state change
    with no replay. A frame that the listen task dispatches while no waiter is
    registered — the window between one ``wait_for`` returning and the next
    being registered — is dropped without buffering, re-introducing the AC-003
    hang. These tests drive the real client against a real WebSocket server.
    """

    async def test_event_pushed_between_wait_for_calls_is_buffered(self) -> None:
        # The server pushes two frames back-to-back, then a third only after a
        # signal. The client consumes the first, then is paused (no waiter
        # registered) while the server pushes the second into the gap. With
        # buffering the second is preserved and returned by the next wait_for.
        async def _handler(ws):
            # The client always probes with an unauthenticated `auth` message
            # first when it holds no session token; a real server never
            # pushes anything to a connection before that handshake resolves
            # (broadcasts target only authenticated connections), so the fake
            # server here answers it the same way before pushing test frames.
            await ws.recv()
            await ws.send(json.dumps({"type": "auth_error", "error": "no bypass"}))
            await ws.send(json.dumps({"type": "evt", "n": 1}))
            # Wait until the client has consumed the first and is between calls.
            await asyncio.sleep(0.05)
            await ws.send(json.dumps({"type": "evt", "n": 2}))
            try:
                await ws.wait_closed()
            except Exception:
                pass

        holder = await _serve_one(_handler)
        try:
            client = ServerClient(holder["url"])
            await client.connect(timeout=2.0)
            assert client.status == ConnectionStatus.CONNECTED

            received: list[int] = []
            with client.buffer_events(["evt"]):
                first = await client.wait_for(["evt"], timeout=2.0)
                received.append(first["n"])
                # Let the server push the second frame into the gap before the
                # next wait_for registers a waiter.
                await asyncio.sleep(0.1)
                second = await client.wait_for(["evt"], timeout=2.0)
                received.append(second["n"])

            assert received == [1, 2]
            await client.disconnect()
        finally:
            holder["server"].close()
            await holder["server"].wait_closed()

    async def test_unbuffered_type_falls_through_to_on_message(self) -> None:
        # Types outside the buffered set keep their old behaviour: a pushed
        # message with no waiter reaches on_message.
        seen: list[dict] = []

        async def _handler(ws):
            # See the buffering test above: answer the client's unauthenticated
            # `auth` probe before pushing anything, matching real server order.
            await ws.recv()
            await ws.send(json.dumps({"type": "auth_error", "error": "no bypass"}))
            await ws.send(json.dumps({"type": "other", "n": 9}))
            try:
                await ws.wait_closed()
            except Exception:
                pass

        holder = await _serve_one(_handler)
        try:
            client = ServerClient(holder["url"], on_message=lambda m: seen.append(m))
            await client.connect(timeout=2.0)
            with client.buffer_events(["evt"]):
                await asyncio.sleep(0.1)
            assert seen == [{"type": "other", "n": 9}]
            await client.disconnect()
        finally:
            holder["server"].close()
            await holder["server"].wait_closed()


class TestServerClientAuth:
    async def test_resume_handshake_sent_when_session_token_set(self) -> None:
        received: list[dict] = []

        async def _handler(ws):
            raw = await ws.recv()
            received.append(json.loads(raw))
            await ws.send(json.dumps({"type": "auth_ok"}))
            try:
                await ws.wait_closed()
            except Exception:
                pass

        holder = await _serve_one(_handler)
        try:
            client = ServerClient(holder["url"], session_token="seeded-token")
            await client.connect(timeout=2.0)
            assert client.status == ConnectionStatus.CONNECTED
            assert received == [{"type": "resume", "session_token": "seeded-token"}]
            await client.disconnect()
        finally:
            holder["server"].close()
            await holder["server"].wait_closed()

    async def test_auth_error_transitions_to_error_status(self) -> None:
        async def _handler(ws):
            await ws.recv()
            await ws.send(
                json.dumps(
                    {
                        "type": "auth_error",
                        "error": "unknown session",
                    }
                )
            )
            try:
                await ws.close()
            except Exception:
                pass

        holder = await _serve_one(_handler)
        try:
            client = ServerClient(holder["url"], session_token="bad-token")
            await client.connect(timeout=2.0)
            assert client.status == ConnectionStatus.ERROR
            assert client.error_message is not None
            assert "auth_error" in client.error_message
            await client.disconnect()
        finally:
            holder["server"].close()
            await holder["server"].wait_closed()

    async def test_offline_auth_probe_sent_when_session_token_absent(self) -> None:
        # No session_token configured: the client still probes with an
        # unauthenticated `auth` message, letting a server's offline
        # loopback-owner bypass (oauth-personal mode, trusted loopback caller)
        # mint a session with no Google round trip and no token ever stored
        # in ~/.artalized/config.toml.
        received: list[dict] = []

        async def _handler(ws):
            raw = await ws.recv()
            received.append(json.loads(raw))
            await ws.send(
                json.dumps(
                    {
                        "type": "auth_ok",
                        "session_token": "minted-token",
                    }
                )
            )
            try:
                await ws.wait_closed()
            except Exception:
                pass

        holder = await _serve_one(_handler)
        try:
            client = ServerClient(holder["url"])
            await client.connect(timeout=2.0)
            assert client.status == ConnectionStatus.CONNECTED
            assert received == [{"type": "auth", "id_token": ""}]
            assert client._session_token == "minted-token"
            await client.disconnect()
        finally:
            holder["server"].close()
            await holder["server"].wait_closed()

    async def test_a_refused_probe_is_followed_by_the_local_credential(self, monkeypatch) -> None:
        # The way in while the server runs in remote-access mode.
        monkeypatch.setattr("artalized_cli.client.read_local_credential", lambda url: "from-file")
        received: list[dict] = []

        async def _handler(ws):
            received.append(json.loads(await ws.recv()))
            await ws.send(json.dumps({"type": "auth_error", "error": "sign in"}))
            received.append(json.loads(await ws.recv()))
            await ws.send(json.dumps({"type": "auth_ok", "session_token": "minted-token"}))
            await ws.wait_closed()

        holder = await _serve_one(_handler)
        try:
            client = ServerClient(holder["url"])
            await client.connect(timeout=2.0)
            assert client._session_token == "minted-token"
            assert received == [
                {"type": "auth", "id_token": ""},
                {"type": "auth", "local_credential": "from-file"},
            ]
            await client.disconnect()
        finally:
            holder["server"].close()
            await holder["server"].wait_closed()

    async def test_offline_auth_probe_failure_still_connects(self) -> None:
        # A server not eligible for the offline bypass (--no-auth, api-key
        # mode, non-loopback) answers the probe with auth_error. The
        # connection must still succeed unauthenticated, exactly as it did
        # before this probe existed -- the probe is opportunistic, never a
        # hard requirement.
        async def _handler(ws):
            await ws.recv()
            await ws.send(
                json.dumps(
                    {
                        "type": "auth_error",
                        "error": "Missing required field: id_token",
                    }
                )
            )
            try:
                await ws.wait_closed()
            except Exception:
                pass

        holder = await _serve_one(_handler)
        try:
            client = ServerClient(holder["url"])
            await client.connect(timeout=2.0)
            assert client.status == ConnectionStatus.CONNECTED
            assert client._session_token is None
            await client.disconnect()
        finally:
            holder["server"].close()
            await holder["server"].wait_closed()
