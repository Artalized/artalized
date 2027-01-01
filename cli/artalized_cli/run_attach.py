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

"""Attaching a terminal to a server-side run and blocking to its outcome.

Two commands attach to a run: ``artalized run <name>`` in attached mode, which
triggers the run and then attaches to it, and ``artalized runs attach <run-id>``,
which attaches to a run that is already going. They are required to behave
identically once attached — same progress output, same human-input handling,
same mapping from terminal state to exit code — so the attachment itself lives
here rather than in either command, and neither can drift from the other.

What attaching involves:

- **Run-scope subscription.** That is the tier the server pushes
  ``node_run_state_changed`` to, and on subscribe it replays the run's current
  run-level and node-level state. The replay is what makes attaching race-free:
  a run that already reached its terminal status is reported from the replay
  rather than blocking on a state *change* that will never recur.
- **Human-in-the-loop turns.** The same stream carries ``hitl.pending`` when an
  interactive node pauses. Each open turn is fetched, printed, answered from
  stdin, and submitted under the split ``hitl.respond.message`` /
  ``hitl.respond.accept`` contract. This is also what makes detaching safe: a
  run paused at a gate is not stranded, because re-attaching later reaches the
  same still-open turn.
- **Cooperative cancellation.** A SIGINT/SIGTERM received while blocking sends
  ``runs.cancel`` and exits non-zero once the server acknowledges.
"""

import asyncio
import signal
import sys
import threading
from collections.abc import Awaitable, Callable
from typing import NamedTuple, TextIO

from artalized_cli.client import AnswerTimeoutError, NotConnectedError, RequestCapableClient
from artalized_cli.commands import EXIT_OK, EXIT_OTHER_SERVER, EXIT_RUNTIME
from artalized_cli.review_gate import (
    DECISION_REJECTED,
    format_review,
    parse_decision,
    review_block,
    send_review_decision,
    split_long_review,
)

_SUBSCRIBE_RESPONSE_TYPES: tuple[str, ...] = ("runs_subscribed", "error")
_HITL_CHUNK_TYPES: tuple[str, ...] = ("hitl.get_chunk", "error")
_HITL_MESSAGE_ACK_TYPES: tuple[str, ...] = ("hitl.respond.message_ok", "error")
_HITL_ACCEPT_ACK_TYPES: tuple[str, ...] = ("hitl.respond.accept_ok", "error")
_CANCEL_RESPONSE_TYPES: tuple[str, ...] = ("runs.cancel_ok", "error")

# Run-scope events the blocking loop consumes. ``hitl.pending`` is interleaved
# with the run/node state stream so an interactive pause is surfaced inline.
RUN_EVENT_TYPES: tuple[str, ...] = (
    "run_state_changed",
    "node_run_state_changed",
    "hitl.pending",
)

REQUEST_TIMEOUT_SECONDS: float = 5.0

# A request that reads a run or a list of runs waits longer: the server reads, encodes and
# compresses the whole record before the first byte arrives.
RUN_READ_TIMEOUT_SECONDS: float = 60.0

# A run can outlive a single request timeout, so the wait for the next pushed
# transition uses a generous ceiling rather than the short request timeout.
_RUN_EVENT_TIMEOUT_SECONDS: float = 3600.0

# How often an unanswered prompt asks the server whether the gate is still open, so an
# answer given in the UI or by another command frees the terminal.
GATE_OPEN_CHECK_SECONDS: float = 2.0

# Server codes that say a gate no longer waits for an answer.
_CLOSED_GATE_CODES: frozenset[str] = frozenset({"already_resolved", "not_found"})

# Exit code used when the run is cancelled via a received SIGINT/SIGTERM. The
# run did not complete, so the process exits non-zero.
_EXIT_CANCELLED: int = EXIT_RUNTIME

# Run statuses that end a run. Mirrors the server's terminal set
# (server/artalized_server/run_monitor.py). ``completed`` is the only success
# state; the others map to a non-zero exit code.
TERMINAL_STATUSES: frozenset[str] = frozenset({"completed", "failed", "cancelled", "incomplete"})

StdinReader = Callable[[], str]

# REQ-UI-114: the node-run status a node takes while the Agent Watchdog works on it.
_RECOVERING_STATUS: str = "recovering"

# The node-run status of a step that waits for an answer, and how a person reads it.
_NEEDS_ANSWER_STATUS: str = "hitl_needed"
_NEEDS_ANSWER_TEXT: str = "waiting for you"


def format_node_progress(event: dict) -> str:
    """Render one ``node_run_state_changed`` frame as a node progress line.

    Prints ``  <node>: <status>``. A ``recovering`` node (REQ-UI-114) also
    shows its Agent Watchdog attempt counter and binding from the frame's
    public ``recovery`` object -- ``  <node>: recovering (attempt N of M,
    skill)`` -- so a terminal supervisor sees the same recovery the run
    monitor shows. A frame without ``recovery`` (an older server) prints the
    bare status. A node that needs an answer reads ``waiting for you``.
    """
    node_name = event.get("node_name") or event.get("node_id", "")
    status = event.get("status", "")
    recovery = event.get("recovery")
    shown_status = _NEEDS_ANSWER_TEXT if status == _NEEDS_ANSWER_STATUS else status
    line = f"  {node_name}: {shown_status}"
    if status == _RECOVERING_STATUS and isinstance(recovery, dict):
        line = (
            f"{line} (attempt {recovery.get('attempt')} of {recovery.get('max_attempts')}, "
            f"{recovery.get('binding')})"
        )
    return line


# Installs SIGINT/SIGTERM handlers that set the returned event when a signal is
# received, and returns a teardown callable that removes them. The default uses
# ``asyncio``'s loop signal handlers; tests inject a seam that fires the event
# synchronously so the cancellation path is exercised without real signals.
SignalInstaller = Callable[[asyncio.Event], Callable[[], None]]


def waited_seconds(exc: TimeoutError) -> float:
    """The seconds an unanswered request really waited, for the message that reports it."""
    return exc.waited_seconds if isinstance(exc, AnswerTimeoutError) else REQUEST_TIMEOUT_SECONDS


class RunEventTimeoutError(RuntimeError):
    """Raised when the run pushes no event within the no-event ceiling.

    Distinct from a plain ``TimeoutError`` so the attach loop can tell "the run
    went quiet for an hour" (the run is probably still going; say so and offer
    the way back in) apart from "a server round-trip went unanswered", which is
    a different failure with a different exit code.
    """


class HitlPromptError(RuntimeError):
    """Raised when the open HITL prompt cannot be fetched/assembled.

    Surfaces as a clean ``error[hitl_prompt_failed]`` message and a non-zero
    exit instead of a raw traceback: a follow-up ``hitl.get_chunk`` frame that
    is genuinely late (or never arrives) makes the prompt fetch time out, and a
    timeout parked mid-fetch must never crash the CLI with a Python stack trace.

    ``code`` carries the server's own error code when the server refused the
    fetch (``already_resolved``, ``not_found``) and is empty for a local failure
    such as a timeout, so a non-interactive caller can report the server's code.
    """

    def __init__(self, message: str, code: str = "") -> None:
        super().__init__(message)
        self.code = code


class HitlTurn(NamedTuple):
    """One open human-input turn as the server reports it through ``hitl.get``.

    ``content_blocks`` is the structured payload carried on the final chunk
    (a ``choice`` or ``review`` block); empty for a plain dialogue turn.
    ``created_at`` and ``reprompt`` are the turn's creation time and re-ask flag
    from the final chunk; ``None`` when an older server did not send them.
    ``recommended`` is the gate's ``{value, reason?}`` default from the final
    chunk; ``None`` when the gate offers none.
    """

    prompt: str
    turn_index: int
    content_blocks: list[dict]
    created_at: str | None = None
    reprompt: bool | None = None
    recommended: dict | None = None


class EndOfInput(str):
    """The empty line a closed stdin yields, told apart from an empty line someone typed."""


def default_stdin_readline() -> str:
    """Read one line of the human's HITL response from stdin.

    Returns the line without its trailing newline. A closed stdin yields
    ``EndOfInput``, an empty string: a dialogue turn takes it as an empty
    finalising response so the node still resumes, and a review gate stays open,
    because a closed stdin decides nothing.
    """
    line = sys.stdin.readline()
    return line.rstrip("\n") if line else EndOfInput()


def default_signal_installer(cancel_event: asyncio.Event) -> Callable[[], None]:
    """Wire SIGINT/SIGTERM to set ``cancel_event`` on the running loop.

    Returns a teardown callable that restores the loop's default disposition for
    both signals. ``add_signal_handler`` is unavailable on some platforms (e.g.
    Windows); there the command simply does not arm cooperative cancellation and
    a signal terminates the process the default way.
    """
    loop = asyncio.get_running_loop()
    signals = (signal.SIGINT, signal.SIGTERM)
    try:
        for sig in signals:
            loop.add_signal_handler(sig, cancel_event.set)
    except (NotImplementedError, RuntimeError):
        return lambda: None

    def _teardown() -> None:
        for sig in signals:
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError):
                pass

    return _teardown


def exit_code_for_status(status: str) -> int:
    """Map a terminal run status to a process exit code.

    ``completed`` is the only success state; ``failed``, ``cancelled`` and
    ``incomplete`` (a run whose declared deciding node reported that the work did
    not meet its bar, REQ-PIPELINE-112) and any unexpected terminal value exit
    non-zero. Both attached mode and the
    blocking re-attach share this mapping.
    """
    if status == "completed":
        return EXIT_OK
    return EXIT_RUNTIME


def format_run_outcome(run_id: str, status: str, reason: str | None) -> str:
    """Render a run's terminal line, with a reason of several lines set out below it."""
    outcome = f"run {run_id} {status}"
    if reason:
        outcome += f"\n\n{reason}" if "\n" in reason else f" ({reason})"
    return outcome


async def fetch_hitl_turn(
    client: RequestCapableClient,
    run_id: str,
    node_run_id: str,
) -> HitlTurn:
    """Fetch the open HITL turn, reassembling the prompt from its chunks.

    Sends ``hitl.get`` and consumes the ``hitl.get_chunk`` frames in index
    order, joining their content into the complete prompt text. ``turn_index``
    is echoed back in the subsequent ``hitl.respond.*`` calls so the server
    matches the open turn, and the final chunk's ``content_blocks`` say what kind
    of decision the turn asks for.

    The caller must run this inside ``client.buffer_events(("hitl.get_chunk",))``
    so a trailing chunk arriving between two waits is queued, not dropped.
    """
    # The server streams the prompt as one or more `hitl.get_chunk` frames in
    # response to `hitl.get`; the first arrives as the request reply, the rest
    # as pushed frames. The first frame is captured here, then the loop drains
    # the remainder until the `final` frame.
    #
    # The trailing frames are not lost across the gap between consuming one
    # chunk and registering the next waiter: the caller's run loop wraps this
    # fetch in `client.buffer_events((..., "hitl.get_chunk"))`, so a follow-up
    # frame arriving in that window is buffered and drained by the next
    # `wait_for` rather than dropped to `on_message`. Should a follow-up frame
    # still be genuinely late (or the prompt otherwise fail to assemble), the
    # `wait_for` times out — caught here and re-raised as a `HitlPromptError`
    # so the CLI reports a clean error instead of dumping an asyncio traceback.
    first = await client.request(
        {"type": "hitl.get", "run_id": run_id, "node_run_id": node_run_id},
        expected_types=_HITL_CHUNK_TYPES,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    if first.get("type") == "error":
        message = first.get("message", "server rejected hitl.get")
        raise HitlPromptError(message, first.get("code", ""))
    chunks: dict[int, str] = {}
    turn_index = 0
    content_blocks: list[dict] = []
    created_at: str | None = None
    reprompt: bool | None = None
    recommended: dict | None = None
    chunk = first
    try:
        while True:
            chunks[chunk.get("index", 0)] = chunk.get("content", "")
            turn_index = chunk.get("turn_index", turn_index)
            if chunk.get("final"):
                content_blocks = chunk.get("content_blocks") or []
                created_at = chunk.get("created_at")
                reprompt = chunk.get("reprompt")
                recommended = chunk.get("recommended")
                break
            chunk = await client.wait_for(("hitl.get_chunk",), timeout=REQUEST_TIMEOUT_SECONDS)
    except (asyncio.TimeoutError, TimeoutError) as exc:
        raise HitlPromptError("timed out waiting for the rest of the prompt") from exc
    prompt = "".join(chunks[index] for index in sorted(chunks))
    return HitlTurn(prompt, turn_index, content_blocks, created_at, reprompt, recommended)


def format_recommended(recommended: dict) -> str:
    """The line that shows a gate's recommended answer, with its reason when one was given."""
    line = f"  recommended: {recommended.get('value')}"
    reason = recommended.get("reason")
    if reason:
        line += f" ({reason})"
    return line


class TerminalInput:
    """The human's answers, one line at a time, read without blocking the event loop.

    The blocking ``stdin_reader()`` (default ``sys.stdin.readline()``) only
    returns on newline/EOF, so calling it directly on the event loop wedges the
    process when a SIGINT/SIGTERM arrives while parked at a HITL prompt: the
    signal handler sets ``cancel_event`` but the loop never regains control to
    act on it. The read therefore runs off-loop.

    It runs on an **explicitly-created daemon thread**, not the loop's default
    ``ThreadPoolExecutor``. When the wait ends without an answer the reader is
    still parked in a blocking ``readline()`` that may never return. A
    default-executor worker in that state wedges teardown: ``asyncio.run()`` ->
    ``Runner.close()`` -> ``loop.shutdown_default_executor()`` blocks forever
    joining it. A daemon thread is never joined by asyncio teardown.

    A read that is still parked when its prompt goes away (somebody answered the
    gate elsewhere) serves the next prompt: a second reader beside it would let
    the abandoned one swallow the next answer.
    """

    def __init__(self, stdin_reader: StdinReader) -> None:
        self._stdin_reader = stdin_reader
        self._pending_read: asyncio.Future[str] | None = None

    async def read_line(
        self, cancel_event: asyncio.Event, is_gate_open: Callable[[], Awaitable[bool]]
    ) -> str | None:
        """The next line, or ``None`` when cancellation or a closed gate ends the wait first."""
        if self._pending_read is None:
            self._pending_read = self._start_read()
        read_future = self._pending_read
        cancel_task = asyncio.ensure_future(cancel_event.wait())
        line: str | None = None
        try:
            while True:
                done, _pending = await asyncio.wait(
                    {read_future, cancel_task},
                    return_when=asyncio.FIRST_COMPLETED,
                    timeout=GATE_OPEN_CHECK_SECONDS,
                )
                if read_future in done:
                    self._pending_read = None
                    line = read_future.result()
                    break
                if cancel_task in done or not await is_gate_open():
                    break
        finally:
            cancel_task.cancel()
        return line

    def _start_read(self) -> asyncio.Future[str]:
        loop = asyncio.get_running_loop()
        read_future: asyncio.Future[str] = loop.create_future()

        def _run_read() -> None:
            try:
                result = self._stdin_reader()
            except BaseException as exc:  # noqa: BLE001 - relayed to the awaiting loop
                _schedule_settle(loop, _settle_exception, read_future, exc)
                return
            _schedule_settle(loop, _settle_result, read_future, result)

        threading.Thread(target=_run_read, name="art-run-stdin", daemon=True).start()
        return read_future


async def _is_turn_open(
    client: RequestCapableClient, run_id: str, node_run_id: str, turn_index: int
) -> bool:
    """Whether the turn still waits for an answer; an unclear reply counts as open."""
    try:
        turn = await fetch_hitl_turn(client, run_id, node_run_id)
    except HitlPromptError as exc:
        return exc.code not in _CLOSED_GATE_CODES
    except TimeoutError:
        return True
    return turn.turn_index == turn_index


def _schedule_settle(
    loop: asyncio.AbstractEventLoop,
    settle: Callable[..., None],
    *args: object,
) -> None:
    """Hand a future-settling callback back to the loop thread, safely.

    The reader runs on a daemon thread that may finish after cancellation has
    already exited the command and closed the loop (the abandoned blocked read
    eventually returns or raises). ``call_soon_threadsafe`` on a closed loop
    raises ``RuntimeError``; the late result is simply discarded in that case
    since the caller has long since stopped awaiting it.
    """
    try:
        loop.call_soon_threadsafe(settle, *args)
    except RuntimeError:
        pass


def _settle_result(future: asyncio.Future[str], result: str) -> None:
    """Resolve ``future`` from the loop thread unless cancellation already won."""
    if not future.done():
        future.set_result(result)


def _settle_exception(future: asyncio.Future[str], exc: BaseException) -> None:
    """Fail ``future`` from the loop thread unless cancellation already won."""
    if not future.done():
        future.set_exception(exc)


def _hitl_turn_key(event: dict) -> tuple[str, int] | None:
    """Return the dedup key ``(node_run_id, turn_index)`` for a ``hitl.pending``.

    The server stamps both fields on every ``hitl.pending`` broadcast
    (server/artalized_server/api.py), so re-deliveries of the same open turn
    share a key while a genuinely new turn (new node run, or a higher turn index
    for multi-turn dialogue) carries a distinct one. Returns ``None`` when the
    event lacks a ``node_run_id`` so the caller falls through to its missing-id
    guard.
    """
    node_run_id = event.get("node_run_id")
    if not node_run_id:
        return None
    turn_index = event.get("turn_index", 0)
    return (node_run_id, turn_index)


async def send_hitl_message(
    client: RequestCapableClient,
    run_id: str,
    node_run_id: str,
    turn_index: int,
    response: str,
) -> dict:
    """Send a conversational ``hitl.respond.message``; the gate stays open."""
    return await client.request(
        {
            "type": "hitl.respond.message",
            "run_id": run_id,
            "node_run_id": node_run_id,
            "turn_index": turn_index,
            "response": response,
        },
        expected_types=_HITL_MESSAGE_ACK_TYPES,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )


async def send_hitl_accept(
    client: RequestCapableClient,
    run_id: str,
    node_run_id: str,
    turn_index: int,
    selected_choice: str | None = None,
) -> dict:
    """Send the finalising ``hitl.respond.accept``, optionally carrying a ``selected_choice``."""
    request: dict = {
        "type": "hitl.respond.accept",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "turn_index": turn_index,
    }
    if selected_choice is not None:
        request["selected_choice"] = selected_choice
    return await client.request(
        request,
        expected_types=_HITL_ACCEPT_ACK_TYPES,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )


async def _handle_hitl_pending(
    client: RequestCapableClient,
    run_id: str,
    event: dict,
    *,
    stdout: TextIO,
    stderr: TextIO,
    terminal_input: TerminalInput,
    cancel_event: asyncio.Event,
) -> bool:
    """Surface a HITL prompt, read the human's reply, and submit it.

    A review gate shows what it reviews and takes an approval or a rejection. Any
    other turn implements the REQ-SERVER-021 split contract from the terminal:
    the human's line is sent as ``hitl.respond.message`` (the conversational
    turn, persisted while the node stays paused), then ``hitl.respond.accept``
    finalises the turn so the node resumes and the run continues downstream. The
    fetched prompt is reassembled from ``hitl.get_chunk`` frames before printing.

    The stdin read is cancellable: a SIGINT/SIGTERM received while parked at the
    prompt sets ``cancel_event`` and the read is abandoned. Returns ``True`` when
    the gate needs nothing more from this terminal, ``False`` when cancellation
    interrupted the read; the caller then drives ``runs.cancel`` on the next loop
    pass.
    """
    node_run_id = event.get("node_run_id")
    if not node_run_id:
        return True
    turn = await fetch_hitl_turn(client, run_id, node_run_id)
    turn_index = turn.turn_index
    label = event.get("node_label") or event.get("short_id") or "input"

    async def read_answer() -> str | None:
        stdout.flush()
        answer = await terminal_input.read_line(
            cancel_event, lambda: _is_turn_open(client, run_id, node_run_id, turn_index)
        )
        if answer is None and not cancel_event.is_set():
            print(f"[{label}] answered elsewhere", file=stdout)
        return answer

    # An interactive script's turn is labelled with its own prompt: print that once.
    is_labelled_with_prompt = label.strip() == turn.prompt.strip()
    print(turn.prompt if is_labelled_with_prompt else f"[{label}] {turn.prompt}", file=stdout)

    review = review_block(turn.content_blocks)
    if review is not None:
        shown, details = split_long_review(format_review(review))
        print(f"\n{shown}\n", file=stdout)
        await _decide_review(
            client,
            run_id,
            node_run_id,
            node=event.get("node_id") or node_run_id,
            details=details,
            stdout=stdout,
            stderr=stderr,
            read_answer=read_answer,
        )
        return not cancel_event.is_set()

    if turn.recommended is not None:
        print(format_recommended(turn.recommended), file=stdout)
    response = await read_answer()
    if response is None:
        return not cancel_event.is_set()

    message_ack = await send_hitl_message(client, run_id, node_run_id, turn_index, response)
    if message_ack.get("type") == "error":
        message = message_ack.get("message", "failed to submit response")
        print(f"error[hitl_respond_failed]: {message}", file=stderr)
        return True

    accept_ack = await send_hitl_accept(client, run_id, node_run_id, turn_index)
    if accept_ack.get("type") == "error":
        message = accept_ack.get("message", "failed to finalise response")
        print(f"error[hitl_accept_failed]: {message}", file=stderr)
    return True


async def _decide_review(
    client: RequestCapableClient,
    run_id: str,
    node_run_id: str,
    *,
    node: str,
    details: str,
    stdout: TextIO,
    stderr: TextIO,
    read_answer: Callable[[], Awaitable[str | None]],
) -> None:
    """Ask for an approval or a rejection and send it; without an answer the gate stays open.

    *details* is the part of the review that was not printed: on request, or when nobody can ask.
    """
    if details:
        print(f"({len(details.splitlines())} more lines: answer m to read them)\n", file=stdout)
    choices = "[a/r/m]" if details else "[a/r]"
    decision: str | None = None
    feedback: str | None = None
    while decision is None or (decision == DECISION_REJECTED and not feedback):
        question = f"approve or reject? {choices}" if decision is None else "what should change?"
        print(question, end=" ", file=stdout)
        answer = await read_answer()
        if answer is None:
            return
        if isinstance(answer, EndOfInput):
            if details:
                print(f"\n\n{details}", file=stdout)
            print(
                f"\nThe run waits for this decision. Take it in the UI, or with:\n"
                f"  artalized runs review {run_id} {node} --approve\n"
                f'  artalized runs review {run_id} {node} --reject --feedback "what should change"',
                file=stdout,
            )
            stdout.flush()
            return
        if decision is None and details and answer.strip().lower() in ("m", "more"):
            print(f"\n{details}\n", file=stdout)
        elif decision is None:
            decision = parse_decision(answer)
        else:
            feedback = answer.strip()

    response = await send_review_decision(
        client, run_id, node_run_id, decision, feedback, timeout=REQUEST_TIMEOUT_SECONDS
    )
    if response.get("type") == "error":
        message = response.get("message", "failed to submit the decision")
        print(f"error[review_failed]: {message}", file=stderr)


async def request_cancel(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
) -> dict:
    """Send ``runs.cancel`` and return the server's reply (``runs.cancel_ok`` or ``error``)."""
    return await client.request(
        {"type": "runs.cancel", "run_id": run_id, "project_id": project_id},
        expected_types=_CANCEL_RESPONSE_TYPES,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )


async def _cancel_run(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Send ``runs.cancel`` for the blocking run and await the ack.

    Returns the cancellation exit code once the server acknowledges with
    ``runs.cancel_ok`` (the run reached terminal ``cancelled`` and any open HITL
    turn was closed). A cancel error is reported but still exits non-zero — the
    run did not complete from the caller's perspective.
    """
    response = await request_cancel(client, run_id, project_id)
    if response.get("type") == "error":
        message = response.get("message", "failed to cancel run")
        print(f"error[cancel_failed]: {message}", file=stderr)
        return _EXIT_CANCELLED
    print(f"run {run_id} cancelled", file=stdout)
    return _EXIT_CANCELLED


async def await_terminal_state(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
    quiet: bool = False,
) -> int:
    """Subscribe to the run's event stream and block until ``run_id`` ends.

    Returns 0 when the run completes and non-zero otherwise, which is the
    exit-code contract shared by attached mode and the blocking re-attach.

    The subscription is at **run** scope: that is the tier the server pushes
    ``node_run_state_changed`` to (so node progress is live, not dead code), and
    on subscribe the server replays the run's current run-level and node-level
    state. The replay is what makes this race-free — a run that already reached
    its terminal status before the subscription landed is reported via the
    replayed ``run_state_changed``, instead of the command blocking until the
    long event timeout waiting for a state *change* that will never recur.
    Events are filtered to ``run_id`` so a replayed/concurrent run on the same
    stream cannot terminate the wait for ours.

    ``quiet`` suppresses the per-node progress lines while still blocking to the
    terminal state — the difference is what is rendered, never whether the
    command waits. Human-input prompts are printed regardless: a suppressed
    prompt would leave the caller staring at a terminal that is waiting on them
    with no indication why.
    """
    cancel_event = asyncio.Event()
    terminal_input = TerminalInput(stdin_reader)
    remove_signal_handlers = signal_installer(cancel_event)
    # Buffer run events before subscribing so any event the server pushes —
    # the subscribe-time replay, or a transition arriving in the gap between
    # consecutive wait_for calls — is queued rather than dropped. Without this,
    # a terminal run_state_changed landing while no waiter is registered would
    # be lost and the command would block to the long event timeout.
    # `hitl.get_chunk` is buffered too so the trailing prompt chunks streamed
    # after the first (request-reply) frame are not lost across the fetch loop.
    with client.buffer_events(RUN_EVENT_TYPES + ("hitl.get_chunk",)):
        # The server's HitLPoller re-broadcasts `hitl.pending` for every
        # still-open turn on every poll cycle (server/artalized_server/hitl.py,
        # DEFAULT_POLL_INTERVAL=1s) — by design, so a late-joining UI re-syncs
        # the open prompts. Clients MUST dedupe these re-deliveries
        # idempotently (the Flutter UI does). Each open turn is identified by
        # `(node_run_id, turn_index)`; we record a turn before handing it to
        # `_handle_hitl_pending` and skip any re-delivery for a turn already
        # seen. Without this, a human taking longer than the poll interval to
        # answer lets a duplicate `hitl.pending` for the now-resolved turn drain
        # after the answer, driving `hitl.get` on a closed turn — the server
        # replies "No open HITL turn" and the CLI exits non-zero. A genuinely
        # new turn (new node_run_id, or a higher turn_index for true multi-turn
        # dialogue on the same node) carries a fresh key and is still handled.
        handled_hitl_turns: set[tuple[str, int]] = set()
        # The `runs.subscribe` round-trip sits INSIDE this try, not before it.
        # It can raise `NotConnectedError` (the socket dropped between
        # `connect()` and here) or `TimeoutError` (the server accepted the
        # socket but never acknowledged the subscribe), and both must surface
        # as the same structured `error[...]` line plus documented exit code
        # that a failure later in the loop produces — never a Python traceback
        # (REQ-CLI-017 AC-003/AC-007). Keeping it inside also keeps the
        # `finally` (signal-handler removal) reachable on that path.
        try:
            subscribe_response = await client.request(
                {"type": "runs.subscribe", "scope": "run", "scope_id": run_id},
                expected_types=_SUBSCRIBE_RESPONSE_TYPES,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            if subscribe_response.get("type") == "error":
                message = subscribe_response.get("message", "failed to subscribe")
                print(f"error[subscribe_failed]: {message}", file=stderr)
                return EXIT_OTHER_SERVER

            while True:
                if cancel_event.is_set():
                    return await _cancel_run(
                        client, run_id, project_id, stdout=stdout, stderr=stderr
                    )
                try:
                    event = await _next_event_or_cancel(client, cancel_event)
                except RunEventTimeoutError:
                    # A long step pushes no transition. The server's own record
                    # says whether there is still something to wait for.
                    run = await _read_run(client, run_id, project_id)
                    status = run.get("status", "")
                    if not status:
                        raise
                    if status not in TERMINAL_STATUSES:
                        continue
                    reason = run.get("end_message") or run.get("failure_reason")
                    print(format_run_outcome(run_id, status, reason), file=stdout)
                    return exit_code_for_status(status)
                if event is None:
                    # The cancel event won the race — handle it on the next loop
                    # iteration via the guard above.
                    continue
                if event.get("run_id") != run_id:
                    continue
                event_type = event.get("type")
                if event_type == "hitl.pending":
                    turn_key = _hitl_turn_key(event)
                    if turn_key is not None and turn_key in handled_hitl_turns:
                        # A re-broadcast of a turn the CLI has already started
                        # handling or answered — drop it idempotently.
                        continue
                    if turn_key is not None:
                        handled_hitl_turns.add(turn_key)
                    try:
                        await _handle_hitl_pending(
                            client,
                            run_id,
                            event,
                            stdout=stdout,
                            stderr=stderr,
                            terminal_input=terminal_input,
                            cancel_event=cancel_event,
                        )
                    except HitlPromptError as exc:
                        # The prompt could not be fetched (a late/dropped
                        # follow-up chunk timed the fetch out). Fail gracefully
                        # with a clear message and a non-zero exit instead of
                        # letting a raw asyncio TimeoutError crash the CLI.
                        print(f"error[hitl_prompt_failed]: {exc}", file=stderr)
                        return EXIT_OTHER_SERVER
                    # A cancellation that interrupted the stdin read sets
                    # `cancel_event`; the guard at the loop top drives
                    # `runs.cancel` on the next pass.
                    continue
                status = event.get("status", "")
                if event_type == "node_run_state_changed":
                    if not quiet:
                        print(format_node_progress(event), file=stdout)
                    continue
                # run_state_changed for our run.
                if status in TERMINAL_STATUSES:
                    # REQ-PIPELINE-126 AC-004: the message a node ended the run
                    # with is the run's own account of why it ended; any other
                    # run reports its failure reason, if it has one.
                    reason = event.get("end_message") or event.get("failure_reason")
                    print(format_run_outcome(run_id, status, reason), file=stdout)
                    if status == "completed" and not quiet:
                        print(f"see its result with: artalized runs output {run_id}", file=stdout)
                    return exit_code_for_status(status)
                print(f"run {run_id} {status}", file=stdout)
        except RunEventTimeoutError:
            # The run pushed no event for `_RUN_EVENT_TIMEOUT_SECONDS` and the
            # server could not say where it stands. It must read as a reported
            # outcome, not a Python stack trace.
            print(
                f"error[attach_timeout]: no event for run {run_id} within "
                f"{_RUN_EVENT_TIMEOUT_SECONDS:.0f}s; the run may still be going — "
                f"re-attach with: artalized runs attach {run_id}",
                file=stderr,
            )
            return EXIT_RUNTIME
        except TimeoutError as exc:
            # A server round-trip made from inside the loop (the cancel ack, or
            # the read of the run's record) went unanswered. Same rule as above:
            # report it, never traceback.
            print(
                f"error[server_timeout]: server did not answer within "
                f"{waited_seconds(exc):g}s while attached to run {run_id}",
                file=stderr,
            )
            return EXIT_OTHER_SERVER
        except NotConnectedError as exc:
            # The socket dropped mid-run. The run itself is unaffected (it is
            # server-side), so say so and point at the way back in.
            print(
                f"error[{exc.code}]: {exc}; the run continues server-side — "
                f"re-attach with: artalized runs attach {run_id}",
                file=stderr,
            )
            return EXIT_OTHER_SERVER
        finally:
            remove_signal_handlers()
            await _unsubscribe_quietly(client, run_id)


async def _read_run(client: RequestCapableClient, run_id: str, project_id: str) -> dict:
    """The server's record of the run, or an empty dict when it refuses to give one."""
    response = await client.request(
        {"type": "runs.get", "run_id": run_id, "project_id": project_id},
        expected_types=("run", "error"),
        timeout=RUN_READ_TIMEOUT_SECONDS,
    )
    return response.get("run") or {}


async def _next_event_or_cancel(
    client: RequestCapableClient,
    cancel_event: asyncio.Event,
) -> dict | None:
    """Await the next run event, returning ``None`` if cancellation wins first.

    Races the next pushed run event against the SIGINT/SIGTERM cancellation
    event so a signal received while blocking on the long event timeout is acted
    on promptly rather than waiting up to an hour for the next transition.

    Raises ``RunEventTimeoutError`` when the no-event ceiling elapses, so the
    caller reports it rather than letting a bare ``TimeoutError`` crash the CLI.
    """
    event_task = asyncio.ensure_future(
        client.wait_for(RUN_EVENT_TYPES, timeout=_RUN_EVENT_TIMEOUT_SECONDS)
    )
    cancel_task = asyncio.ensure_future(cancel_event.wait())
    done, pending = await asyncio.wait(
        {event_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED
    )
    for task in pending:
        task.cancel()
    if event_task in done:
        try:
            return event_task.result()
        except TimeoutError as exc:
            raise RunEventTimeoutError(
                f"no run event within {_RUN_EVENT_TIMEOUT_SECONDS:.0f}s"
            ) from exc
    return None


async def _unsubscribe_quietly(
    client: RequestCapableClient,
    run_id: str,
) -> None:
    """Drop the run subscription, tolerating a connection that is already gone.

    This runs from the attach loop's ``finally`` block, where a raised exception
    would replace the exit code the loop has already computed — a run that
    completed successfully would report a teardown failure instead. Teardown is
    advisory anyway: the server drops the subscription when the socket closes.

    The guard is categorical rather than a list of expected failures: enumerating
    them means every new way a round-trip can fail re-opens the exit-code bug
    here. ``asyncio.CancelledError`` is a ``BaseException`` and still propagates,
    so a cancelled CLI still unwinds.
    """
    try:
        await client.request(
            {
                "type": "runs.unsubscribe",
                "scope": "run",
                "scope_id": run_id,
            },
            expected_types=("runs_unsubscribed", "error"),
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
    except Exception:
        pass
