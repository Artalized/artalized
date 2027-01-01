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
from collections import deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

from artalized_cli.client import ConnectionStatus, NotConnectedError

RequestResponder = Callable[[dict], dict | list[dict]]


class FakeServerClient:
    """Stand-in for `ServerClient` that returns scripted responses.

    Each inbound request is dispatched to a per-`type` handler in `script`;
    the handler receives the request and returns the response payload. The
    client pretends to be connected so handlers proceed past connection gating.
    Call counts are recorded to make multi-call flows assertable.

    For the run-state stream (``runs.subscribe`` / ``wait_for``), the fake can
    either replay a flat ``pushed_events`` list (legacy, scope-agnostic) or
    model the server's subscription-scope routing and change-detection/replay
    via a :class:`FakeRunStateServer`. The latter is what guards the production
    push contract: it only delivers ``run_state_changed`` to project- or
    pipeline-scope subscribers, only delivers ``node_run_state_changed`` to
    run-scope subscribers, emits a state event only on a *detected change*
    against a known-state cache, and replays the current run/node state once
    to a fresh run-scope subscriber (mirroring server/src/api.py).

    Both modes route server pushes through ``_dispatch_event``, which mirrors
    the real client's drop window: a pushed event is queued only while a
    matching consumer is active — a registered ``wait_for`` waiter or a
    ``buffer_events`` block. An event pushed when neither is active is dropped,
    exactly as the real ``_dispatch_message`` drops a message that no waiter
    claims and no buffer captures. This is what makes the between-call gap
    reproducible in tests rather than masked by a persistent queue.
    """

    def __init__(
        self,
        script: dict[str, RequestResponder] | None = None,
        pushed_events: list[dict] | None = None,
        run_state_server: "FakeRunStateServer | None" = None,
    ) -> None:
        self._script = script or {}
        self._status = ConnectionStatus.CONNECTED
        self._on_message: Callable[[dict], Any] | None = None
        self.sent_requests: list[dict] = []
        #: ``(message type, timeout)`` of every ``request`` call, in order.
        self.request_timeouts: list[tuple[str, float | None]] = []
        # Types currently buffered by an active ``buffer_events`` block, and the
        # FIFO that holds events pushed into the gap between waiters. Mirrors
        # the real client's ``_buffered_types`` / ``_event_buffer``.
        self._buffered_types: frozenset[str] = frozenset()
        self._event_buffer: deque[dict] = deque()
        # Events dropped because no waiter and no buffer claimed them, recorded
        # so a test can assert the production path would have lost them.
        self.dropped_events: list[dict] = []
        # Optional scope-aware run-state model. When present it supersedes the
        # flat ``pushed_events`` seed for the run-state stream.
        self._run_state_server = run_state_server
        if run_state_server is not None:
            run_state_server.bind(self)
            self._initial_pushed_events: list[dict] = []
        else:
            # Legacy flat mode: events are pushed through the dispatch path the
            # first time a run-state ``wait_for`` runs, so the same drop window
            # applies uniformly.
            self._initial_pushed_events = list(pushed_events or [])

    def set_handler(self, message_type: str, responder: RequestResponder) -> None:
        self._script[message_type] = responder

    @property
    def status(self) -> ConnectionStatus:
        return self._status

    @property
    def error_message(self) -> str | None:
        return None

    async def connect(self, timeout: float = 5.0) -> None:
        # Emulate a successful connection: ``_status`` is updated so that callers
        # which connect / disconnect / reconnect a single fake (e.g. a back-to-back
        # invocation of a one-shot subcommand) keep observing CONNECTED.
        self._status = ConnectionStatus.CONNECTED

    async def disconnect(self) -> None:
        self._status = ConnectionStatus.DISCONNECTED

    async def send(self, message: dict) -> None:
        self.sent_requests.append(dict(message))

    async def request(
        self,
        message: dict,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = None,
    ) -> dict:
        self.sent_requests.append(dict(message))
        self.request_timeouts.append((message["type"], timeout))
        # The scope-aware run-state model owns the subscribe handshake (it must
        # replay current state on subscribe), unless the test scripted its own
        # handler for the type.
        if (
            self._run_state_server is not None
            and message["type"] in ("runs.subscribe", "runs.unsubscribe")
            and message["type"] not in self._script
        ):
            return self._run_state_server.handle_request(message)
        responder = self._script.get(message["type"])
        if responder is None and message["type"] == "list_projects":
            # Unless a test says otherwise, the server has no registrations.
            return {"type": "projects_list", "projects": []}
        if responder is None and message["type"] == "pipeline.scan_inputs":
            # Every start scans first; unscripted, the pipeline declares nothing.
            return {
                "type": "pipeline.scan_inputs",
                "pipeline_id": message.get("pipeline_id"),
                "descriptors": [],
                "traits": {},
            }
        if responder is None:
            raise AssertionError(f"FakeServerClient has no handler for type={message['type']!r}")
        response = responder(message)
        if asyncio.iscoroutine(response):
            response = await response
        return response

    @contextmanager
    def buffer_events(self, types: list[str] | tuple[str, ...]) -> Iterator[None]:
        """Mirror the real client's ``buffer_events``: capture pushed events.

        On entry the previously-seeded ``pushed_events`` are flushed into the
        buffer (legacy flat mode); a bound :class:`FakeRunStateServer` already
        pushes via :meth:`_dispatch_event` during the ``runs.subscribe`` it
        handles inside this block. While active, an event whose type is buffered
        and that has no waiter is queued instead of dropped.
        """
        self._buffered_types = frozenset(types)
        self._event_buffer.clear()
        for event in self._initial_pushed_events:
            self._dispatch_event(event)
        self._initial_pushed_events = []
        try:
            yield
        finally:
            self._buffered_types = frozenset()
            self._event_buffer.clear()

    def _dispatch_event(self, event: dict) -> None:
        """Route a server-pushed event, mirroring the real ``_dispatch_message``.

        There is never a registered waiter at push time in this synchronous
        fake (pushes happen during ``buffer_events`` / ``runs.subscribe``, not
        while a ``wait_for`` future is pending), so an event is buffered when its
        type is buffered and dropped otherwise — faithfully reproducing the gap
        in which the real client loses an unbuffered, unwaited message.
        """
        if event.get("type") in self._buffered_types:
            self._event_buffer.append(event)
            return
        self.dropped_events.append(event)

    async def wait_for(
        self,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = None,
    ) -> dict:
        """Return the next buffered event whose type matches ``expected_types``.

        Consumes from the same FIFO the real client drains in ``wait_for``: an
        event reaches this queue only if it was pushed while ``buffer_events``
        was active. An event pushed outside a buffer block was dropped at
        dispatch time (recorded in ``dropped_events``), so it is never seen here
        — this is what reproduces the production between-call gap rather than
        masking it. A queue that runs dry raises so an under-scripted test fails
        loudly instead of modelling the production timeout hang.
        """
        expected = frozenset(expected_types)
        for index, event in enumerate(self._event_buffer):
            if event.get("type") in expected:
                del self._event_buffer[index]
                return event
        raise AssertionError(
            f"FakeServerClient ran out of pushed events for wait_for({expected_types!r})"
        )


class SilentRunClient(FakeServerClient):
    """A client whose run goes quiet: ``wait_for`` hits its ceiling.

    Models the ordinary case of a node that runs longer than the attach loop's
    no-event ceiling without emitting a transition — a long build, test, or
    agent node. The real ``ServerClient.wait_for`` raises ``TimeoutError`` there,
    so this raises exactly that rather than the base fake's AssertionError.
    """

    async def wait_for(
        self,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = None,
    ) -> dict:
        raise TimeoutError(f"Timed out waiting for message types: {list(expected_types)}")

    async def request(self, message: dict, *args, **kwargs) -> dict:
        # A server that cannot say where the run stands.
        if message.get("type") == "runs.get":
            self.sent_requests.append(dict(message))
            return {"type": "error", "message": "unavailable"}
        return await super().request(message, *args, **kwargs)


class DisconnectedRunClient(FakeServerClient):
    """A client whose socket drops while attached to a run."""

    async def wait_for(
        self,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = None,
    ) -> dict:
        raise NotConnectedError("Client is not connected")


class RequestFailingClient(FakeServerClient):
    """A client whose round-trip for one message type raises instead of answering.

    Models the two ways a request fails without producing an ``error`` response
    a handler could branch on: the socket dropped since ``connect()`` succeeded
    (``NotConnectedError``), and the server holds the socket open but never
    answers (``TimeoutError``). Both are raised by the real
    ``ServerClient.request``, so a command that guards only its ``error``
    responses exits by traceback on them.
    """

    def __init__(
        self,
        handlers: dict[str, RequestResponder],
        *,
        failing_type: str,
        error: Exception,
        **kwargs: Any,
    ) -> None:
        super().__init__(handlers, **kwargs)
        self._failing_type = failing_type
        self._error = error

    async def request(
        self,
        message: dict,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = None,
    ) -> dict:
        if message["type"] == self._failing_type:
            self.sent_requests.append(dict(message))
            raise self._error
        return await super().request(message, expected_types, timeout)


class UnsubscribeFailingClient(FakeServerClient):
    """A client that answers everything except the teardown ``runs.unsubscribe``.

    The run itself reaches its terminal state normally; only the unsubscribe
    issued from the attach loop's ``finally`` block fails. That is the shape
    that lets a teardown error replace an already-computed exit code.
    """

    async def request(
        self,
        message: dict,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = None,
    ) -> dict:
        if message["type"] == "runs.unsubscribe":
            self.sent_requests.append(dict(message))
            raise NotConnectedError("Client is not connected")
        return await super().request(message, expected_types, timeout)


class FakeRunStateServer:
    """Scope-aware model of the server's run-state push contract.

    Tests describe the server's database (run statuses, node-run statuses) and a
    timeline of mutations. The model derives which events a subscriber actually
    receives, faithfully reproducing the three behaviours that the production
    push path depends on (server/src/api.py):

    - **Scope routing**: ``run_state_changed`` reaches only project/pipeline
      subscribers from the poll loop; ``node_run_state_changed`` reaches only
      run-scope subscribers. Run-scope subscribers additionally receive
      ``run_state_changed`` (the run-scope poll branch added for REQ-CLI-012).
    - **Change detection**: a poll-driven event fires only when the polled
      status differs from the last-known status. A status already recorded
      before a subscription lands produces no further change event.
    - **Subscribe replay**: on a fresh ``run``-scope subscription the current
      run-level state and node-level states are replayed once, regardless of
      change detection — this is what makes a fast (already-terminal) run report
      its terminal status instead of hanging.

    Usage: set the initial DB state, optionally schedule mutations that are
    applied (and polled) the moment a subscription becomes active, then bind to
    a :class:`FakeServerClient`.
    """

    def __init__(
        self,
        *,
        run_id: str,
        pipeline_id: str,
        initial_run_status: str,
        initial_failure_reason: str | None = None,
        initial_node_states: list[dict] | None = None,
        timeline: list[dict] | None = None,
    ) -> None:
        self._run_id = run_id
        self._pipeline_id = pipeline_id
        # Authoritative "database" state.
        self._run_status = initial_run_status
        self._run_failure_reason = initial_failure_reason
        # node_run_id -> {"node_name", "status"}
        self._node_states: dict[str, dict] = {}
        for entry in initial_node_states or []:
            self._node_states[entry["node_run_id"]] = {
                "node_name": entry["node_name"],
                "status": entry["status"],
            }
        # Pending mutations, drained on the first poll after subscribe.
        self._timeline: list[dict] = list(timeline or [])

        # Known-state caches mirroring the server's _known_* dicts.
        self._known_run_status: str | None = None
        self._known_node_status: dict[str, str] = {}

        # Active run-scope subscription id (None when unsubscribed).
        self._subscribed_run_id: str | None = None
        self._client: FakeServerClient | None = None

    def bind(self, client: FakeServerClient) -> None:
        self._client = client

    def _push(self, event: dict) -> None:
        """Hand a generated event to the bound client's dispatch path."""
        assert self._client is not None, "FakeRunStateServer is not bound"
        self._client._dispatch_event(event)

    def handle_request(self, message: dict) -> dict:
        msg_type = message["type"]
        scope = message.get("scope")
        scope_id = message.get("scope_id")
        if msg_type == "runs.unsubscribe":
            if scope == "run" and scope_id == self._subscribed_run_id:
                self._subscribed_run_id = None
            return {
                "type": "runs_unsubscribed",
                "scope": scope,
                "scope_id": scope_id,
            }

        # runs.subscribe
        if scope == "run":
            self._subscribed_run_id = scope_id
            if scope_id == self._run_id:
                self._replay_on_subscribe()
                self._apply_timeline()
        elif scope in ("pipeline", "project"):
            # Non-run scopes get run_state_changed but no replay and no node
            # events — exactly the tier `artalized run` must NOT use after this fix.
            self._subscribed_run_id = None
            self._apply_timeline()
        return {
            "type": "runs_subscribed",
            "scope": scope,
            "scope_id": scope_id,
        }

    def _replay_on_subscribe(self) -> None:
        """Replay current run + node state once to the new run-scope subscriber."""
        self._known_run_status = self._run_status
        self._push(
            {
                "type": "run_state_changed",
                "pipeline_id": self._pipeline_id,
                "run_id": self._run_id,
                "status": self._run_status,
                "failure_reason": self._run_failure_reason,
            }
        )
        for node_run_id, node in self._node_states.items():
            self._known_node_status[node_run_id] = node["status"]
            self._push(
                {
                    "type": "node_run_state_changed",
                    "run_id": self._run_id,
                    "node_run_id": node_run_id,
                    "node_name": node["node_name"],
                    "status": node["status"],
                }
            )

    def _apply_timeline(self) -> None:
        """Apply scheduled mutations, emitting only change-detected events.

        Each timeline entry mutates the DB and then a poll runs: a run-level
        change is delivered only to a run-scope subscriber here (the CLI's
        scope); a node-level change is delivered only to a run-scope subscriber.
        Mutations on a run with no active run-scope subscription detect no
        deliverable change for this model (matching that the CLI would receive
        nothing).
        """
        run_subscribed = self._subscribed_run_id == self._run_id
        for mutation in self._timeline:
            if "run_status" in mutation:
                self._run_status = mutation["run_status"]
                self._run_failure_reason = mutation.get("failure_reason")
                if run_subscribed and self._known_run_status != self._run_status:
                    self._known_run_status = self._run_status
                    self._push(
                        {
                            "type": "run_state_changed",
                            "pipeline_id": self._pipeline_id,
                            "run_id": self._run_id,
                            "status": self._run_status,
                            "failure_reason": self._run_failure_reason,
                        }
                    )
            if "node" in mutation:
                node = mutation["node"]
                node_run_id = node["node_run_id"]
                self._node_states[node_run_id] = {
                    "node_name": node["node_name"],
                    "status": node["status"],
                }
                if run_subscribed and self._known_node_status.get(node_run_id) != node["status"]:
                    self._known_node_status[node_run_id] = node["status"]
                    self._push(
                        {
                            "type": "node_run_state_changed",
                            "run_id": self._run_id,
                            "node_run_id": node_run_id,
                            "node_name": node["node_name"],
                            "status": node["status"],
                        }
                    )
        self._timeline = []


class LongStepRunClient(SilentRunClient):
    """A silent run the server still knows: each ``runs.get`` returns the next status."""

    def __init__(self, *args, run_records: list[str], **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._run_records = list(run_records)

    async def request(self, message: dict, *args, **kwargs) -> dict:
        if message.get("type") != "runs.get":
            return await super().request(message, *args, **kwargs)
        self.sent_requests.append(dict(message))
        return {"type": "run", "run": {"status": self._run_records.pop(0)}}
