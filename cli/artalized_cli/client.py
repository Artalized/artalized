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
from collections import deque
from contextlib import AbstractContextManager, contextmanager
from enum import Enum
from typing import Any, Callable, Iterator, NamedTuple, Protocol

import websockets
from websockets.asyncio.client import ClientConnection

from .local_access import read_local_credential


class ConnectionStatus(str, Enum):
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    ERROR = "error"


class NotConnectedError(RuntimeError):
    """Raised when a round-trip cannot complete because the socket is gone.

    This is the single "the connection is not usable" signal the client
    exposes. It covers all three ways that happens: the pre-flight status check
    already knows the client is disconnected; the socket dies underneath an
    in-flight send before the listen task has observed the close; and the peer
    hangs up while a waiter is already parked, in which case the listen task
    fails the parked futures with this error (see ``_fail_waiters``). Callers
    guard this one type rather than enumerating transport exceptions, so a new
    failure mode in the transport library cannot reach a command handler
    unguarded.

    ``code`` is the error code a command prints for it.
    """

    code: str = "connection_lost"


class AnswerTooLargeError(NotConnectedError):
    """Raised when the client itself closed the socket over a message above its limit.

    The socket is gone, so this is a ``NotConnectedError``, but the cause is the size of
    what the server sent and not the connection.
    """

    code: str = "answer_too_large"


class AnswerTimeoutError(TimeoutError):
    """Raised when no matching message arrives in time; carries the seconds waited."""

    def __init__(self, waited_seconds: float) -> None:
        super().__init__(f"server did not answer within {waited_seconds:g}s")
        self.waited_seconds = waited_seconds


# The largest message the client accepts: about three times a 20 MB run record, while an
# endless message still cannot fill the memory.
MAX_MESSAGE_BYTES: int = 64 * 1024 * 1024

# WebSocket close code of a peer that refuses a message for its size (RFC 6455, 7.4.1).
_CLOSE_MESSAGE_TOO_BIG = 1009


# Ways the websockets transport reports that a socket is no longer usable.
# ``WebSocketException`` covers ``ConnectionClosedOK`` / ``ConnectionClosedError``
# and their siblings; ``OSError`` covers the underlying socket errors that
# surface before the protocol layer notices. Both are translated to
# ``NotConnectedError`` at every I/O boundary below.
_TRANSPORT_FAILURES = (websockets.exceptions.WebSocketException, OSError)


class RequestCapableClient(Protocol):
    """The subset of :class:`ServerClient` the one-shot subcommands depend on.

    Declaring the dependency structurally is what lets a handler accept a test
    double without inheriting the real client's connection machinery.

    Failure contract, which every implementation (including test doubles) must
    honour: a round-trip that cannot complete because the connection is gone
    raises :class:`NotConnectedError` (:class:`AnswerTooLargeError` when the
    client refused the message for its size), and one the server never answers
    raises :class:`TimeoutError`. Transport-library exceptions are never surfaced to a
    caller — ``ServerClient`` translates them (see ``_TRANSPORT_FAILURES``) so
    command handlers guard two types instead of tracking the transport's
    exception hierarchy.
    """

    @property
    def status(self) -> ConnectionStatus: ...

    @property
    def error_message(self) -> str | None: ...

    async def connect(self, timeout: float = ...) -> None: ...

    async def disconnect(self) -> None: ...

    async def request(
        self,
        message: dict,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = ...,
    ) -> dict: ...

    async def wait_for(
        self,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = ...,
    ) -> dict: ...

    def buffer_events(self, types: list[str] | tuple[str, ...]) -> AbstractContextManager[None]: ...


def _refused_for_size(exc: BaseException) -> bool:
    """Whether the client closed the socket itself because a message was above its limit.

    A server that refuses a request for its size closes with the same code, and the client
    echoes it, so the order of the two close frames decides.
    """
    return (
        isinstance(exc, websockets.exceptions.ConnectionClosed)
        and exc.sent is not None
        and exc.sent.code == _CLOSE_MESSAGE_TOO_BIG
        and not exc.rcvd_then_sent
    )


class _Waiter(NamedTuple):
    """A caller parked for a message; ``request_type`` is empty when it sent no request."""

    expected_types: frozenset[str]
    future: asyncio.Future[dict]
    request_type: str | None = None


class ServerClient:
    """Async WebSocket client for the Artalized server."""

    _RECONNECT_INTERVAL: float = 5.0
    _DEFAULT_REQUEST_TIMEOUT: float = 10.0

    def __init__(
        self,
        url: str,
        on_status_change: Callable[[ConnectionStatus], Any] | None = None,
        on_message: Callable[[dict], Any] | None = None,
        session_token: str | None = None,
    ) -> None:
        self._url = url
        self._on_status_change = on_status_change
        self._on_message = on_message
        self._session_token = session_token
        self._ws: ClientConnection | None = None
        self._status = ConnectionStatus.DISCONNECTED
        self._listen_task: asyncio.Task | None = None
        self._reconnect_task: asyncio.Task | None = None
        self._error_message: str | None = None
        self._stopping = False
        # The message this client refused for its size, until it is connected again.
        self._too_large_error: AnswerTooLargeError | None = None
        # On incoming message, the first matching waiter is resolved and
        # removed. Non-matching messages fall through to the buffer (if their
        # type is buffered) or to the on_message callback.
        self._waiters: list[_Waiter] = []
        # Types the client buffers between waiters (see ``buffer_events``). A
        # pushed message whose type is in this set and that finds no registered
        # waiter is appended to ``_event_buffer`` instead of being dropped to
        # ``on_message``, so the next ``wait_for`` consumes it. This closes the
        # gap where a message arriving between two sequential ``wait_for`` calls
        # would otherwise be lost.
        self._buffered_types: frozenset[str] = frozenset()
        self._event_buffer: deque[dict] = deque()

    @property
    def status(self) -> ConnectionStatus:
        return self._status

    @property
    def error_message(self) -> str | None:
        return self._error_message

    def _set_status(self, status: ConnectionStatus, error: str | None = None) -> None:
        self._status = status
        self._error_message = error
        if self._on_status_change:
            self._on_status_change(status)

    async def connect(self, timeout: float = 5.0) -> None:
        """Attempt to connect to the server; start reconnect loop on failure."""
        self._stopping = False
        await self._try_connect(timeout)
        if self._status == ConnectionStatus.ERROR:
            self._reconnect_task = asyncio.create_task(self._reconnect_loop(timeout))

    async def _try_connect(self, timeout: float = 5.0) -> None:
        """Single connection attempt."""
        self._set_status(ConnectionStatus.CONNECTING)
        try:
            self._ws = await asyncio.wait_for(
                websockets.connect(self._url, max_size=MAX_MESSAGE_BYTES),
                timeout=timeout,
            )
            if self._session_token is not None:
                await self._authenticate(timeout)
            else:
                await self._try_offline_auth(timeout)
            self._too_large_error = None
            self._set_status(ConnectionStatus.CONNECTED)
            self._listen_task = asyncio.create_task(self._listen(timeout))
        except (OSError, websockets.exceptions.WebSocketException, TimeoutError) as exc:
            self._set_status(ConnectionStatus.ERROR, str(exc))

    async def _authenticate(self, timeout: float) -> None:
        """Send a resume handshake and consume the auth response.

        Runs before the listen loop so the auth_ok / auth_error reply is
        read directly via ``ws.recv()`` and never routed through the
        request waiter. Raises ``websockets.exceptions.WebSocketException``
        on auth failure so the surrounding handler transitions to ERROR
        with the server's error message.
        """
        if self._ws is None:
            raise websockets.exceptions.WebSocketException("websocket closed before auth")
        await self._ws.send(json.dumps({"type": "resume", "session_token": self._session_token}))
        try:
            raw = await asyncio.wait_for(self._ws.recv(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise websockets.exceptions.WebSocketException("auth handshake timed out") from exc
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise websockets.exceptions.WebSocketException(f"invalid auth response: {exc}") from exc
        msg_type = msg.get("type")
        if msg_type == "auth_ok":
            return
        error = msg.get("error", "authentication failed")
        raise websockets.exceptions.WebSocketException(f"auth_error: {error}")

    async def _try_offline_auth(self, timeout: float) -> None:
        """Opportunistically authenticate a token-less connection before requests start.

        Sends an ``auth`` probe with no ``id_token``. A server running
        `oauth-personal` mode that trusts this as a loopback caller mints an
        offline owner session with no Google round trip (the server's offline
        loopback-owner bypass) -- this is what lets a freshly registered
        service (REQ-PLATFORM-044) or a fresh CLI invocation work with no
        session token ever stored in ``~/.artalized/config.toml``.

        Any other outcome -- ``auth_error``, a dead socket, a malformed reply
        -- is swallowed and the connection proceeds unauthenticated exactly as
        it did before this probe existed, so a `--no-auth` server or an
        `api-key`/non-loopback deployment (neither eligible for the bypass)
        keeps working unchanged. After an ``auth_error`` the client presents the
        credential file that a server on this computer keeps for its owner's
        programs, which is the way in while remote access is on. Without this probe, the
        connection's first real request gets an unsolicited `auth_error` no request waiter is
        listening for, and the caller sees a bare timeout instead of a
        meaningful error.
        """
        if self._ws is None:
            return
        try:
            msg = await self._ask_to_sign_in({"id_token": ""}, timeout)
            credential = read_local_credential(self._url)
            if msg.get("type") == "auth_error" and credential is not None:
                msg = await self._ask_to_sign_in({"local_credential": credential}, timeout)
        except (asyncio.TimeoutError, json.JSONDecodeError, *_TRANSPORT_FAILURES):
            return
        if msg.get("type") != "auth_ok":
            return
        token = msg.get("session_token")
        if isinstance(token, str) and token:
            self._session_token = token

    async def _ask_to_sign_in(self, fields: dict, timeout: float) -> dict:
        if self._ws is None:
            raise websockets.exceptions.WebSocketException("websocket closed before auth")
        await self._ws.send(json.dumps({"type": "auth", **fields}))
        return json.loads(await asyncio.wait_for(self._ws.recv(), timeout=timeout))

    async def _reconnect_loop(self, timeout: float) -> None:
        """Retry connecting every _RECONNECT_INTERVAL seconds until successful or stopped."""
        try:
            while not self._stopping:
                await asyncio.sleep(self._RECONNECT_INTERVAL)
                if self._stopping:
                    break
                await self._try_connect(timeout)
                if self._status == ConnectionStatus.CONNECTED:
                    break
        except asyncio.CancelledError:
            raise

    async def disconnect(self) -> None:
        """Disconnect from the server and cancel all background tasks."""
        self._stopping = True

        if self._reconnect_task and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            try:
                await self._reconnect_task
            except asyncio.CancelledError:
                pass
            self._reconnect_task = None

        if self._listen_task and not self._listen_task.done():
            self._listen_task.cancel()
            try:
                await self._listen_task
            except asyncio.CancelledError:
                pass
            self._listen_task = None

        if self._ws:
            # Teardown of an already-broken socket must not raise: commands call
            # disconnect() from a `finally` block, where an exception would
            # replace the exit code they have already computed.
            try:
                await self._ws.close()
            except _TRANSPORT_FAILURES:
                pass
            self._ws = None

        self._set_status(ConnectionStatus.DISCONNECTED)

    async def send(self, message: dict) -> None:
        """Send a JSON message to the server.

        Raises ``NotConnectedError`` both when the client is already known to be
        disconnected and when the socket dies during the send. The pre-flight
        guard matches ``request``/``wait_for`` deliberately: a fire-and-forget
        write that silently succeeded on a dead client would report success for
        a message the server never saw.
        """
        if not self._ws or self._status != ConnectionStatus.CONNECTED:
            raise self._not_connected_error()
        await self._send_raw(message)

    async def _send_raw(self, message: dict) -> None:
        """Write one JSON frame, translating transport failures.

        The pre-flight status check callers make reads state the listen task
        owns, and ``_listen`` only flips the status once it is scheduled and
        observes the close. Between the peer closing the connection and that
        happening, the check passes and the write itself is what fails — so the
        translation here, not the check, is what makes ``NotConnectedError`` a
        complete signal.
        """
        try:
            await self._ws.send(json.dumps(message))
        except _TRANSPORT_FAILURES as exc:
            if _refused_for_size(exc):
                # This message was never sent, so what was refused is not its answer.
                raise self._record_too_large(answer_pending=False) from exc
            raise NotConnectedError(f"Connection lost: {exc}") from exc

    def _not_connected_error(self) -> NotConnectedError:
        """Why the client is not connected: a message it refused for its size, or a lost socket."""
        return self._too_large_error or NotConnectedError("Client is not connected")

    def _record_too_large(self, *, answer_pending: bool = True) -> AnswerTooLargeError:
        """The error for a refused message, kept until the connection is restored.

        It names the request that is waiting for an answer. Without one the message was a
        pushed event, and the next call has to learn why the connection is closed.
        """
        if self._too_large_error is None:
            request_types = [waiter.request_type for waiter in self._waiters if waiter.request_type]
            limit = f"{MAX_MESSAGE_BYTES / (1024 * 1024):g} MiB"
            subject = (
                f"the answer to {request_types[0]} is"
                if request_types and answer_pending
                else "a message from the server was"
            )
            text = f"{subject} too large; this client accepts messages up to {limit}"
            self._too_large_error = AnswerTooLargeError(text)
        return self._too_large_error

    async def request(
        self,
        message: dict,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = None,
    ) -> dict:
        """Send a message and await the first response whose type matches.

        The server's request handlers each produce a single reply, so this
        relies on matching by `type` rather than on a per-request correlation
        id. Messages that do not match any registered waiter fall through to
        `on_message` as before.

        Caller constraint: do not issue two `request()` calls in parallel whose
        `expected_types` overlap — whichever waiter was registered first will
        capture the reply. Callers in this codebase serialize their requests
        per flow, so this holds today.

        Raises ``NotConnectedError`` if the connection is gone (whether already
        known or discovered by the send itself) and ``TimeoutError`` if the
        server never answers.
        """
        if not self._ws or self._status != ConnectionStatus.CONNECTED:
            raise self._not_connected_error()
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict] = loop.create_future()
        entry = _Waiter(frozenset(expected_types), future, message.get("type"))
        self._waiters.append(entry)
        try:
            await self._send_raw(message)
            effective_timeout = timeout if timeout is not None else self._DEFAULT_REQUEST_TIMEOUT
            return await self._await_message(future, effective_timeout)
        finally:
            # Wait_for cancels the future on timeout — drop a stale entry so
            # the waiter list does not grow without bound across timeouts.
            if entry in self._waiters:
                self._waiters.remove(entry)

    @contextmanager
    def buffer_events(self, types: list[str] | tuple[str, ...]) -> Iterator[None]:
        """Buffer pushed messages of ``types`` for the duration of the block.

        While active, a pushed message whose type is in ``types`` and that
        arrives with no waiter registered is appended to an internal FIFO
        instead of being dropped to ``on_message``. The next ``wait_for`` drains
        the buffer before blocking, so a message that lands in the gap between
        two sequential ``wait_for`` calls — the exact window where the listen
        task can dispatch while no waiter is registered — is not lost.

        A subscriber consuming a server-pushed stream (e.g. ``run_state_changed``
        / ``node_run_state_changed`` for ``artalized run``) wraps its consume loop in
        this so a terminal event arriving between loop iterations is preserved.
        Nesting is not supported (a single consume loop owns the buffer); on
        exit the buffered types and any undrained events are cleared.
        """
        self._buffered_types = frozenset(types)
        self._event_buffer.clear()
        try:
            yield
        finally:
            self._buffered_types = frozenset()
            self._event_buffer.clear()

    async def wait_for(
        self,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = None,
    ) -> dict:
        """Await the next server-pushed message whose type matches.

        Unlike `request`, this sends nothing — it registers a waiter and blocks
        until a matching message arrives (or the timeout elapses). It is the
        primitive a subscriber uses to consume server-pushed events such as
        `run_state_changed`, where the server emits one message per transition
        with no client request to correlate against.

        If a matching message was buffered (see ``buffer_events``) since the
        previous call, it is returned immediately without registering a waiter —
        this is what makes consecutive calls gap-free.

        The same single-waiter caveat as `request` applies: the first
        registered waiter whose `expected_types` matches an inbound message
        captures it, so callers must not register overlapping waiters in
        parallel.
        """
        if not self._ws or self._status != ConnectionStatus.CONNECTED:
            raise self._not_connected_error()
        expected = frozenset(expected_types)
        buffered = self._take_buffered(expected)
        if buffered is not None:
            return buffered
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict] = loop.create_future()
        entry = _Waiter(expected, future)
        self._waiters.append(entry)
        try:
            effective_timeout = timeout if timeout is not None else self._DEFAULT_REQUEST_TIMEOUT
            return await self._await_message(future, effective_timeout)
        finally:
            if entry in self._waiters:
                self._waiters.remove(entry)

    @staticmethod
    async def _await_message(future: asyncio.Future[dict], timeout: float) -> dict:
        try:
            return await asyncio.wait_for(future, timeout=timeout)
        except TimeoutError as exc:
            raise AnswerTimeoutError(timeout) from exc

    def _take_buffered(self, expected: frozenset[str]) -> dict | None:
        """Pop and return the oldest buffered event whose type matches, else None."""
        for index, event in enumerate(self._event_buffer):
            if event.get("type") in expected:
                del self._event_buffer[index]
                return event
        return None

    def _dispatch_message(self, msg: dict) -> None:
        msg_type = msg.get("type")
        for entry in self._waiters:
            if msg_type in entry.expected_types and not entry.future.done():
                entry.future.set_result(msg)
                self._waiters.remove(entry)
                return
        if msg_type in self._buffered_types:
            self._event_buffer.append(msg)
            return
        if self._on_message:
            self._on_message(msg)

    def _fail_waiters(self, error: NotConnectedError) -> None:
        """Resolve every parked waiter with ``error`` and clear them.

        A waiter blocked in ``wait_for``/``request`` cannot discover a peer close
        by itself — no send of its own is pending, so nothing raises and the
        pre-flight check it already passed cannot be re-run. Without this, a
        connection that dies while the attach loop is parked leaves the caller
        blocked for the full no-event ceiling (up to an hour) and then reports a
        timeout, even though the listen task knew the socket was gone
        immediately. Failing the futures here is what makes
        ``NotConnectedError`` the complete signal its docstring claims.
        """
        parked = self._waiters
        self._waiters = []
        for waiter in parked:
            future = waiter.future
            if not future.done():
                future.set_exception(error)
                # Mark the exception retrieved. A waiter whose surrounding task
                # is cancelled in the same tick (the attach loop races its event
                # waiter against a cancellation signal) never awaits it, and an
                # unretrieved future exception makes asyncio log a warning with a
                # traceback to stderr — the exact output the CLI's error contract
                # promises callers will never see. Awaiting still raises.
                future.exception()

    async def _listen(self, timeout: float = 5.0) -> None:
        """Listen for messages from the server until disconnected."""
        try:
            async for raw in self._ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                self._dispatch_message(msg)
            # Loop ended cleanly — server closed the connection
            self._fail_waiters(NotConnectedError("Connection lost"))
            self._set_status(ConnectionStatus.ERROR, "Connection lost")
        except websockets.exceptions.ConnectionClosed as exc:
            error = (
                self._record_too_large()
                if _refused_for_size(exc)
                else NotConnectedError("Connection lost")
            )
            self._fail_waiters(error)
            self._set_status(ConnectionStatus.ERROR, str(error))
        except asyncio.CancelledError:
            raise

        # Start reconnect loop if not intentionally stopping
        if not self._stopping:
            self._reconnect_task = asyncio.create_task(self._reconnect_loop(timeout))
