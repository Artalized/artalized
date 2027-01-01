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
import logging
import os
import re
import threading
from collections.abc import Awaitable, Callable
from subprocess import Popen, TimeoutExpired

from artalized_pipeline.concurrency_key import ConcurrencyKeyHeld
from artalized_pipeline.worktree_lock import WorktreeLockHeld, WorktreeLockStore

from .failure_reason import format_run_failure_reason
from .invocation_context import InvocationContext, lock_key_for, pipeline_takes_worktree_lock
from .kept_session_stores import remove_kept_stores_of_chain
from .registry import PipelineRegistry
from .run_monitor import RunMonitorStore

logger = logging.getLogger(__name__)

# Failure kind stamped when a run is refused because another active run holds
# its worktree (REQ-PLATFORM-058). Never retried.
_WORKTREE_LOCKED_KIND = "worktree_locked"

# Default execution timeout in seconds.

# Base delay for exponential backoff between retries (seconds).
_BACKOFF_BASE = 5

# Maximum backoff delay (seconds).
_BACKOFF_MAX = 60

# Grace period (seconds) a terminated pipeline subprocess is given to exit
# after SIGTERM before it is force-killed with SIGKILL on cancel.
_TERMINATE_GRACE_SECONDS = 5

# Polling interval (seconds) for the HITL-aware execution watchdog. The
# watchdog samples the run's node-run states this often to decide whether the
# timeout clock should advance (no node waiting on a human) or be suspended (a
# node is `hitl_needed`).
_TIMEOUT_POLL_INTERVAL = 1.0

# Node-run status that means the run is blocked on human input. While any node
# of the run is in this status the execution-timeout clock is suspended, so a
# human's think-time at an interactive gate never counts as a compute timeout
# (bug-009 — PRD "Human-in-the-Loop by Design").
_HITL_BLOCKED_STATUS = "hitl_needed"

# REQ-PIPELINE-131: a node parked on an open Message Batches job is not compute either, so
# it suspends the clock for the other branches still running beside it.
_CLOCK_SUSPENDING_NODE_STATUSES = (_HITL_BLOCKED_STATUS, "waiting_for_batch")

# Maximum length (characters) of a failure message stamped into
# `runs.failure_reason` / `node_runs.failure_reason` / `pipelines.last_error`.
# `PipelineSubprocessError` embeds the subprocess's full captured stderr in
# its message; a crashing agent/script can dump an arbitrarily large stack
# trace or config dump there. These fields are rendered verbatim as an
# operator-facing failure banner (REQ-SERVER-025 AC-002), not a raw debug
# log, so the propagated message is capped with a clear truncation marker
# (bug-002).
_MAX_FAILURE_MESSAGE_LEN = 4000

# Marker appended when a failure message is truncated to `_MAX_FAILURE_MESSAGE_LEN`.
_TRUNCATION_MARKER = "... [truncated]"

# Redacts common secret-shaped `key=value` / `key: value` fragments (API keys,
# tokens, passwords, authorization headers, credentials) that a crashing
# subprocess might accidentally echo to stderr before it is stamped into the
# operator-facing failure fields (bug-002).
#
# The identifier side consumes any `[a-z0-9_]*` run around the sensitive
# keyword so SCREAMING_SNAKE_CASE compound identifiers such as
# `DB_PASSWORD`, `GITHUB_TOKEN`, or `AWS_SECRET_ACCESS_KEY` are matched as a
# whole -- a plain `\b` boundary does NOT split on `_` (it is a `\w` char),
# so it only ever matched the bare keyword standing alone (bug-004).
#
# arch-004: that same suffix wildcard also matches compound identifiers where
# the keyword is merely a prefix/infix of an unrelated, non-secret field name
# (e.g. `token_limit=100`, `retry_token_count=5`). This is a deliberate,
# accepted tradeoff: it never under-redacts (the safe direction), it only
# occasionally over-redacts ordinary diagnostic values, and there is no
# reliable syntactic way to tell a genuine secret-shaped compound
# (`AWS_SECRET_ACCESS_KEY`) apart from a benign one (`retry_token_count`)
# without a semantic allowlist that would itself risk under-redaction.
#
# The `authorization` keyword is matched by a dedicated branch (`auth_key`)
# whose value side (`auth_val`) captures the rest of the line rather than a
# single `\S+` token. `Authorization` header values are not always a bare
# `<scheme> <token>` pair -- schemes such as Digest/NTLM/AWS4-HMAC-SHA256
# carry multi-part, comma-separated credential material after the scheme
# word -- so enumerating scheme literals (as the bug-004 fix did for
# `bearer`/`basic` only) always leaves some scheme's credential exposed
# (bug-005). Capturing the full remainder of the line redacts the credential
# regardless of which scheme produced it, with no scheme allowlist to
# maintain.
#
# All other sensitive keywords keep the original single-token (`\S+`) value
# match: those are conventional `key=value` / `key: value` secrets, not
# multi-part header values, so redacting only the one token avoids
# swallowing unrelated trailing text on the same line.
_SECRET_PATTERN = re.compile(
    r"(?i)"
    r"(?:"
    r"(?P<auth_key>[a-z0-9_]*authorization[a-z0-9_]*)(?P<auth_sep>\s*[:=]\s*)(?P<auth_val>.+)"
    r"|"
    r"(?P<key>[a-z0-9_]*(?:api[_-]?key|token|secret|password|passwd"
    r"|credential)[a-z0-9_]*)(?P<sep>\s*[:=]\s*)(?P<val>\S+)"
    r")"
)


def _redact_secret_match(match: re.Match[str]) -> str:
    """Rebuild a `_SECRET_PATTERN` match with its value replaced by `<redacted>`.

    The `authorization` and generic-keyword branches populate different
    named groups (`auth_key`/`auth_sep` vs `key`/`sep`), so a static
    backreference replacement string cannot express "keep whichever
    identifier/separator matched" -- a callback picks the populated pair.
    """
    if match.group("auth_key") is not None:
        return f"{match.group('auth_key')}{match.group('auth_sep')}<redacted>"
    return f"{match.group('key')}{match.group('sep')}<redacted>"


def _sanitize_failure_message(message: str) -> str:
    """Redact secret-shaped fragments and cap `message` to a bounded length.

    Applied to any exception message propagated into `failure_reason` /
    `last_error` so an unbounded, unsanitized subprocess stderr (embedded
    verbatim in `PipelineSubprocessError`) never lands unmodified in an
    operator-facing UI field (bug-002).

    This function covers the server-side write paths only (the generic
    exception handler below, `fail_node_runs_for_run`'s orphaned-subprocess
    stamp, and the `PipelineConfigError` handler). The pipeline-engine
    subprocess writes `node_runs.failure_reason` directly via
    `pipeline/src/identity.py:transition_node_run`, which cannot import this
    module (`pipeline/src` and `server/src` are separate deployable packages
    sharing the top-level `src` namespace -- see
    `server/src/api.py:_scan_binding_profiles`), so that module carries a
    byte-for-byte duplicate of this function applied at its own write point
    (bug-006). Keep both copies in sync.
    """
    redacted = _SECRET_PATTERN.sub(_redact_secret_match, message)
    if len(redacted) <= _MAX_FAILURE_MESSAGE_LEN:
        return redacted
    keep = _MAX_FAILURE_MESSAGE_LEN - len(_TRUNCATION_MARKER)
    return redacted[:keep] + _TRUNCATION_MARKER


def _failure_message_for_exception(exc: BaseException) -> str:
    """Derive the raw (pre-sanitization) failure text for a dead-subprocess exception.

    `subprocess_died` is the reserved literal for a genuine crash that
    produced no captured reason (arch-002, REQ-PIPELINE-056 AC-002/AC-005).
    The production subprocess-death exception, `PipelineSubprocessError`
    (`pipeline_fn.py`), always formats a non-empty `str(exc)` -- it embeds
    "artalized run subprocess exited <N>: " even when the captured stderr is
    empty -- so `str(exc) or "subprocess_died"` alone can never reach the
    fallback on that real path (arch-003). Detect the "no captured reason"
    case from the exception's own `stderr` attribute instead of its
    top-level message; duck-typed via `getattr` rather than an import to
    avoid a circular dependency (`pipeline_fn` imports from this module).
    """
    stderr = getattr(exc, "stderr", None)
    if stderr is not None:
        return stderr.strip() or "subprocess_died"
    return str(exc) or "subprocess_died"


def _failure_kind_for_message(message: str) -> str:
    """Classify a run failure from the message `_failure_message_for_exception` derived.

    REQ-PIPELINE-056 AC-002/AC-003: the classification mirrors the reservation
    the message already encodes -- the `subprocess_died` literal is produced
    only when the subprocess left no captured reason, so anything else is a
    real node failure. Values mirror
    `pipeline/artalized_pipeline/identity.py:RunFailureKind`, duplicated as
    plain strings because `pipeline` and `server` are separate deployable
    packages and neither imports the other.

    Scope: this helper covers ONLY the generic subprocess-exception branch.
    Causes that are known at the point they are caught set their kind directly
    rather than round-tripping through the message text -- `timeout` in the
    `asyncio.TimeoutError` branch and `configuration_error` in the
    `PipelineConfigError` handler. Re-deriving those from a message string
    would classify by prose, which is how a timed-out run previously came to be
    recorded as a node failure.
    """
    if message == "subprocess_died":
        return "subprocess_died"
    return "node_failure"


class RunProcessRegistry:
    """Thread-safe map of ``run_id`` to the live pipeline subprocess.

    The production pipeline_fn spawns the pipeline engine as a child process
    (``artalized-engine run ...``) inside the runner's worker thread. This registry
    lets the server's ``runs.cancel`` handler reach back into that thread and
    terminate the child it owns, so a cancelled run leaves no orphaned process
    polling and minting fresh ``pending`` HITL items (bug-002). The pipeline_fn
    registers its process on spawn and unregisters it on exit; ``terminate``
    is invoked from the event loop's thread on cancel.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._processes: dict[str, Popen] = {}

    def register(self, run_id: str, process: Popen) -> None:
        """Record the live subprocess for ``run_id`` (called on spawn)."""
        with self._lock:
            self._processes[run_id] = process

    def unregister(self, run_id: str) -> None:
        """Drop the entry for ``run_id`` once its subprocess has exited."""
        with self._lock:
            self._processes.pop(run_id, None)

    def is_registered(self, run_id: str) -> bool:
        """Return True when a live subprocess is tracked for ``run_id``.

        Used by ``runs.resume`` (REQ-SERVER-037) to tell an in-lifetime pause
        (the engine child is still alive, just SIGSTOPped) apart from a pause
        that survived a server restart (nothing registered, since the
        registry itself is rebuilt empty on every server start).
        """
        with self._lock:
            return run_id in self._processes

    def terminate(self, run_id: str) -> bool:
        """Terminate the tracked subprocess for ``run_id`` if one is live.

        Sends SIGTERM, waits a short grace period for the child to exit, then
        escalates to SIGKILL if it has not. Returns ``True`` when a tracked
        process was signalled, ``False`` when no live process was registered for
        the run (e.g. the run had no subprocess, or it already exited).

        Concurrent reaping is safe (bug-003): this method runs on the event-loop
        thread while the runner worker thread owns the child's primary
        ``communicate()`` call. Both ``terminate``/``kill`` (which route through
        ``Popen.send_signal`` -> ``Popen.poll()``) and the grace-period
        ``Popen.wait()`` below perform ``waitpid`` reaps on the same ``Popen``,
        but CPython serialises every reap on that object behind
        ``Popen._waitpid_lock``: whichever thread wins the lock reaps and sets
        ``returncode``; the other observes it already set and backs off. There is
        no double-reap and no lost status. Because ``poll``/``wait`` are
        ``returncode``-aware (bpo-38630 PID-reuse guard), an already-reaped child
        is correctly reported dead and never mistaken for a recycled pid.

        The only constraint ``terminate`` must honour is to not block the loop
        worker indefinitely on the reap — hence the bounded ``wait`` plus the
        SIGKILL fallback rather than an unbounded ``wait()``/``communicate()``.

        We also defensively ``unregister`` after signalling rather than relying
        solely on the pipeline_fn's ``finally`` block (bug-003 observation b), so
        no dead entry lingers in the registry.
        """
        with self._lock:
            process = self._processes.get(run_id)
        if process is None:
            return False
        process.terminate()
        try:
            # Bounded reap: returns promptly once the child exits (or has already
            # been reaped by the worker, in which case returncode is set and wait
            # returns immediately). pid-reuse-safe via returncode + _waitpid_lock.
            process.wait(timeout=_TERMINATE_GRACE_SECONDS)
        except TimeoutExpired:
            # Grace period elapsed without exit — force-kill. The reap remains
            # serialised by _waitpid_lock; kill() only delivers SIGKILL.
            process.kill()
        self.unregister(run_id)
        return True


class PipelineConfigError(Exception):
    """Pipeline refused to start due to configuration errors (no retry)."""


class PipelineRunner:
    """Runs registered pipelines in-process via a callable.

    The callable is invoked in a worker thread (``asyncio.to_thread``) to
    avoid blocking the event loop. It must raise :class:`PipelineConfigError`
    for fatal configuration problems (no retry) and any other exception for
    transient failures (eligible for retry with exponential backoff).

    When a ``run_writer`` (``RunMonitorStore``) is provided, the runner
    additionally transitions the per-attempt ``runs`` row through the
    canonical lifecycle (REQ-SERVER-016 AC-003):

    - ``running`` -> ``completed`` (success)
    - ``running`` -> ``failed`` (terminal failure)
    - On retry: the failed run row stays terminal; a NEW ``runs`` row is
      created via ``run_writer.create_run`` with ``parent_run_id`` linking
      back to the previous attempt, and the loop dispatches the engine
      against the new run id.

    When ``subprocess_mode`` is ``True`` the runner applies the
    REQ-SERVER-017 AC-003 subprocess-death check: after any unhandled
    exception it reads the ``runs`` row back from the DB and, if the row is
    still non-terminal, concludes that the subprocess died before it could
    write its own terminal status.  Both ``runs.failure_reason`` and
    ``pipelines.last_error`` are stamped with the caught exception's message
    (bug-001) — never the opaque literal ``'subprocess_died'`` — so the real
    cause (e.g. a captured subprocess exit code and stderr) reaches the user
    instead of being masked.  No retry is attempted.  Set this flag only when
    ``pipeline_fn`` is a real subprocess wrapper; leave it ``False`` for
    in-process callables so the normal retry logic applies.
    """

    def __init__(
        self,
        registry: PipelineRegistry,
        pipeline_fn: Callable[..., None] | None = None,
        timeout_seconds: float | None = None,
        run_writer: RunMonitorStore | None = None,
        subprocess_mode: bool = False,
        worktree_lock_store: WorktreeLockStore | None = None,
        on_worktree_lock_change: Callable[[dict], Awaitable[None]] | None = None,
    ) -> None:
        self._worktree_lock_store = worktree_lock_store
        self._on_worktree_lock_change = on_worktree_lock_change
        self._registry = registry
        self._pipeline_fn = pipeline_fn
        self._timeout = timeout_seconds
        self._run_writer = run_writer
        self._subprocess_mode = subprocess_mode
        # Tracks each run's live pipeline subprocess so runs.cancel can tear it
        # down (bug-002). Only populated when the wired pipeline_fn supports the
        # `process_registry` kwarg (the production subprocess wrapper does); an
        # in-process callable simply ignores the unused kwarg.
        self._process_registry = RunProcessRegistry()
        self._run_terminal_listeners: list[Callable[[str], None]] = []
        # The attempt-id lists of every `run` call whose attempt loop is still going,
        # so a cancel can tell whether this runner will announce the run itself.
        self._active_attempt_chains: list[list[str]] = []
        # Runs whose last attempt ended `waiting` on batch jobs: not terminal, so `run`
        # does not announce them to the terminal listeners.
        self._parked_run_ids: set[str] = set()

    def add_run_terminal_listener(self, listener: Callable[[str], None]) -> None:
        """Register a callback told when a run's final attempt has ended (REQ-PIPELINE-107).

        Several observers may listen (such as the watchdog integration trigger); each is told in
        registration order. A callback must return promptly (that trigger starts a task), so the
        run's terminal transition is never delayed by it.
        """
        self._run_terminal_listeners.append(listener)

    def notify_run_terminal(self, run_id: str | None) -> None:
        """Tell every terminal listener a run ended; one listener's error reaches neither the
        other listeners nor the run."""
        if run_id is None:
            return
        for listener in self._run_terminal_listeners:
            try:
                listener(run_id)
            except Exception:  # noqa: BLE001 - observers must not fail the run or each other
                logger.exception("Run terminal listener failed for %s", run_id)

    def is_driving(self, run_id: str) -> bool:
        """Return True while a `run` attempt loop of this runner is driving ``run_id``.

        Such a run is announced to the terminal listener by that loop once it has
        finished -- that is, once the engine process has stopped and written its last
        node execution -- so a caller must not announce it earlier (REQ-PIPELINE-107).
        """
        return any(run_id in chain for chain in self._active_attempt_chains)

    def driven_run_ids(self) -> list[str]:
        """The run of the latest attempt of every attempt loop that is going, from any thread.

        Between two attempts that is the failed one, whose retry has no row yet.
        """
        return [chain[-1] for chain in list(self._active_attempt_chains) if chain]

    def set_worktree_lock_listener(
        self, listener: Callable[[dict], Awaitable[None]] | None
    ) -> None:
        """Set the worktree-occupancy change listener after construction.

        `ServerCore` builds the runner before `WebSocketAPI`, so the API
        registers its broadcaster here once it exists.
        """
        self._on_worktree_lock_change = listener

    def cancel_run(self, run_id: str) -> bool:
        """Terminate the live pipeline subprocess for ``run_id``, if any.

        Invoked by the server's ``runs.cancel`` handler so cancellation leaves
        no orphaned engine process polling and re-opening HITL turns. Returns
        ``True`` when a live subprocess was signalled.
        """
        return self._process_registry.terminate(run_id)

    def has_live_process(self, run_id: str) -> bool:
        """Return True when an engine child is currently registered for ``run_id``.

        Lets ``runs.resume`` (REQ-SERVER-037) tell apart the two shapes of a
        paused run: one whose engine subprocess is still alive (just
        SIGSTOPped, and CONT alone is enough to resume it) versus one that
        survived a server restart (this runner instance's registry starts
        empty, so nothing is registered, and the run must be respawned
        instead).
        """
        return self._process_registry.is_registered(run_id)

    async def run(
        self,
        pipeline_id: str,
        run_id: str | None = None,
        binding_profile: str | None = None,
        max_retries: int | None = None,
        timeout_seconds: float | None = None,
    ) -> None:
        """Run a registered pipeline, retrying on transient failure.

        Once the final attempt has ended -- whatever its outcome -- the run terminal
        listeners are told (`add_run_terminal_listener`); an attempt a retry follows is not
        announced.

        ``binding_profile`` is the caller's profile for a run whose row stores none; a stored
        row profile takes precedence on every attempt (see ``_profile_of_attempt``).

        ``max_retries`` and ``timeout_seconds`` (REQ-CLI-028 AC-002) are the
        caller's run-level controls. When given, ``max_retries`` replaces the
        pipeline record's retry limit and ``timeout_seconds`` replaces the
        runner's default compute timeout for this run only; a retry row
        inherits both. ``None`` keeps the pipeline-level limit and the default.

        Pipeline-record transitions (REQ-SERVER-001/002):
        - registered/retrying -> running -> completed (success)
        - running -> failed (config error or retries exhausted)
        - running -> retrying (transient failure, retries remaining)

        When the runner is constructed without a ``pipeline_fn`` (e.g. the
        server entry point in ``__main__.py``, which has never wired in a
        real execution backend), ``run`` is a silent no-op: it leaves the
        pipeline at whatever status the registry currently records rather
        than burning three retries on a guaranteed-to-fail dummy invocation
        and parking the row at ``failed``. Callers always invoke ``run``
        via ``asyncio.create_task`` and never await the result, so the
        no-op is invisible to them.

        Per-attempt run-row transitions (REQ-SERVER-016, when run_writer set):
        - existing row -> running -> {completed, failed}
        - retry creates a NEW row; the previous row keeps its terminal status.
        """
        attempt_run_ids: list[str] = [] if run_id is None else [run_id]
        self._active_attempt_chains.append(attempt_run_ids)
        try:
            await self._run_attempts(
                pipeline_id, run_id, binding_profile, max_retries, timeout_seconds, attempt_run_ids
            )
        finally:
            self._active_attempt_chains.remove(attempt_run_ids)
            last_run_id = attempt_run_ids[-1] if attempt_run_ids else None
            if last_run_id in self._parked_run_ids:
                self._parked_run_ids.discard(last_run_id)
            else:
                self.notify_run_terminal(last_run_id)

    async def run_replay(self, pipeline_id: str, run_id: str, replay_command: list[str]) -> None:
        """Run a node-replay worker for an already-created replay run (REQ-PIPELINE-108).

        The worker is spawned through the same ``pipeline_fn`` a pipeline run
        uses, registered under *run_id* so ``runs.cancel`` terminates it. A
        replay is an experiment: it is never retried, and it leaves the replayed
        pipeline's own registry status alone. The run row ends ``completed``, or
        ``failed`` with the worker's reason (a refusal's `replay_refused` line
        included) unless a cancel already made it terminal.
        """
        if self._pipeline_fn is None:
            return
        attempt_run_ids: list[str] = [run_id]
        self._active_attempt_chains.append(attempt_run_ids)
        try:
            record = self._registry.get(pipeline_id)
            try:
                await asyncio.to_thread(
                    self._execute_replay,
                    record.id,
                    record.workspace_path,
                    record.pipeline_config,
                    run_id,
                    replay_command,
                )
            except Exception as exc:  # noqa: BLE001 - every failure is recorded on the run row
                self._fail_replay_run(run_id, exc)
            else:
                if self._run_writer is not None:
                    self._run_writer.transition_run(run_id, "completed")
        finally:
            self._active_attempt_chains.remove(attempt_run_ids)
            self.notify_run_terminal(run_id)

    def _execute_replay(
        self,
        pipeline_id: str,
        workspace_path: str,
        pipeline_config: str,
        run_id: str,
        replay_command: list[str],
    ) -> None:
        assert self._pipeline_fn is not None
        kwargs: dict = {"run_id": run_id, "replay_command": replay_command}
        if self._subprocess_mode:
            kwargs["process_registry"] = self._process_registry
        self._pipeline_fn(pipeline_id, workspace_path, pipeline_config, **kwargs)

    def _fail_replay_run(self, run_id: str, exc: BaseException) -> None:
        """Stamp a replay run failed with the worker's reason, unless it is already terminal."""
        if self._run_writer is None or not self._is_run_non_terminal(run_id):
            return
        message = _sanitize_failure_message(_failure_message_for_exception(exc))
        self._run_writer.transition_run(
            run_id,
            "failed",
            failure_reason=message,
            failure_kind=_failure_kind_for_message(message),
        )
        self._run_writer.fail_node_runs_for_run(run_id, message)

    async def _run_attempts(
        self,
        pipeline_id: str,
        run_id: str | None,
        binding_profile: str | None,
        max_retries: int | None,
        timeout_seconds: float | None,
        attempt_run_ids: list[str],
    ) -> None:
        """The attempt loop of `run`; `attempt_run_ids` collects each attempt's run id."""
        if self._pipeline_fn is None:
            return

        record = self._registry.get(pipeline_id)
        current_run_id = run_id
        effective_timeout = self._timeout if timeout_seconds is None else timeout_seconds
        # A run-level limit counts this run's own attempts: the pipeline
        # record's retry_count is cumulative across runs and would charge
        # earlier runs against a limit the caller chose for this one.
        attempts_retried = 0

        while True:
            self._registry.set_running(record.id, os.getpid())
            if self._run_writer is not None and current_run_id is not None:
                self._run_writer.transition_run(current_run_id, "running")

            # REQ-CLI-018 AC-004: a terminal-triggered run carries a persisted
            # invocation-context whose exec_cwd is the caller's worktree. Thread
            # it to the engine as --exec-cwd so nodes act on that worktree while
            # definitions still resolve from the registered workspace_path. A run
            # without invocation context (scheduler, auto_start, in-process
            # callable, retry-preserved) resolves to None and runs unchanged.
            exec_cwd = self._resolve_exec_cwd(current_run_id)

            lock_key = self._resolve_worktree_lock_key(
                current_run_id, exec_cwd, record.workspace_path, record.pipeline_config
            )
            if lock_key is not None and current_run_id is not None:
                try:
                    await self._acquire_worktree_lock(lock_key, current_run_id)
                except WorktreeLockHeld as held:
                    reason = _sanitize_failure_message(str(held))
                    self._registry.set_failed(pipeline_id, reason)
                    if self._run_writer is not None:
                        self._run_writer.transition_run(
                            current_run_id,
                            "failed",
                            failure_reason=reason,
                            failure_kind=_WORKTREE_LOCKED_KIND,
                        )
                    return

            try:
                await self._await_execution_with_hitl_aware_timeout(
                    asyncio.to_thread(
                        self._execute,
                        record.id,
                        record.workspace_path,
                        record.pipeline_config,
                        current_run_id,
                        self._profile_of_attempt(current_run_id, binding_profile),
                        exec_cwd,
                    ),
                    run_id=current_run_id,
                    timeout=effective_timeout,
                )
                self._registry.set_completed(pipeline_id)
                if current_run_id is not None and self._run_is_waiting(current_run_id):
                    # REQ-PIPELINE-131: the engine parked its batch nodes and exited
                    # cleanly while their Message Batches jobs are open. The run is
                    # neither completed nor failed, so it is neither retried nor announced
                    # as terminal; the batch poller resumes it when the jobs end.
                    self._parked_run_ids.add(current_run_id)
                    return
                if self._run_writer is not None and current_run_id is not None:
                    self._run_writer.transition_run(current_run_id, "completed")
                    self._discard_kept_session_stores(current_run_id, record.workspace_path)
                return

            except PipelineConfigError as exc:
                # bug-006: a malformed binding config can echo back a
                # secret-shaped fragment (e.g. an API key from the
                # environment) into the exception message. Sanitize both
                # operator-facing fields the same way the generic exception
                # handler below does, so this path is not a redaction gap.
                self._registry.set_failed(
                    pipeline_id,
                    _sanitize_failure_message(f"Config error — {exc}"),
                )
                if self._run_writer is not None and current_run_id is not None:
                    self._run_writer.transition_run(
                        current_run_id,
                        "failed",
                        failure_reason=_sanitize_failure_message(f"config_error: {exc}"),
                        failure_kind="configuration_error",
                    )
                return

            except asyncio.TimeoutError:
                error_msg = "Execution timed out"
                # Node executions still running when the limit expired belong to
                # a worker that has just been terminated, so none of them will
                # ever write its own terminal status.
                if self._run_writer is not None and current_run_id is not None:
                    self._run_writer.fail_node_runs_for_run(current_run_id, error_msg)
                # No node reported a failure — the runner killed the run for
                # exceeding its time budget. Classified at the point the cause
                # is known rather than re-derived from the message downstream.
                error_kind = "timeout"

            except Exception as exc:
                # arch-002/arch-003 (REQ-PIPELINE-056 AC-002/AC-005):
                # `subprocess_died` remains the reserved fallback literal for
                # a genuine subprocess crash that produced no captured reason
                # at all. Any exception that DOES carry a captured reason —
                # e.g. `PipelineSubprocessError` with non-empty stderr —
                # still propagates that real reason (bug-001) rather than
                # falling back to the literal. See
                # `_failure_message_for_exception` for why this can't be a
                # plain `str(exc) or "subprocess_died"` check.
                # bug-002: the propagated message is sanitized/truncated
                # before it is stamped into the operator-facing
                # failure_reason/last_error fields — see
                # `_sanitize_failure_message`.
                error_msg = _sanitize_failure_message(_failure_message_for_exception(exc))
                error_kind = _failure_kind_for_message(error_msg)
                # Attribute the run to the node that actually failed, when one
                # did: the `subprocess_died` classification is reserved for a
                # crash that captured no reason at all (arch-002/arch-003), so
                # it must never be overridden with a node's row -- there is
                # nothing there to attribute it to. Any other classification
                # already means real, non-empty captured text; refine it to
                # the run's own `node_runs` row so the run and the node agree
                # on the wording (bug-001's guarantee, extended to the
                # single-owner template).
                if error_kind != "subprocess_died":
                    error_msg = self._compose_node_attributed_reason(current_run_id, error_msg)
                # bug-003: a cancel terminates the engine child, which surfaces
                # here as a subprocess exception. By the time we get here the
                # runs row may already be terminal — either the cancel handler
                # wrote `cancelled`, or the engine wrote its own terminal status
                # before exiting. A terminal row means the run already reached
                # its outcome, so we must NOT fall through to the retry path:
                # retrying would respawn a fresh engine child for a run the
                # operator deliberately cancelled, re-orphaning a polling process
                # (re-violating bug-002). Stop cleanly and leave the terminal row
                # untouched.
                if (
                    self._subprocess_mode
                    and self._run_writer is not None
                    and current_run_id is not None
                    and not self._is_run_non_terminal(current_run_id)
                ):
                    return

                # REQ-SERVER-017 AC-003: if the subprocess exited without
                # writing its own terminal `runs.status`, stamp both rows
                # immediately and skip the retry loop.  The existing poll loop
                # picks up the DB change and broadcasts `run_state_changed`
                # (AC-004) within its next cycle.
                #
                # bug-001: the caught exception's message (`error_msg`) already
                # carries the real cause — e.g. `PipelineSubprocessError` embeds
                # the subprocess's exit code and captured stderr, which itself
                # may quote an underlying tool error such as a failed
                # `human_input` wait. Stamping the generic literal
                # `"subprocess_died"` here discarded that real message and left
                # the user guessing. Propagate `error_msg` instead so
                # `failure_reason` always reflects the actual failure.
                if (
                    self._subprocess_mode
                    and self._run_writer is not None
                    and current_run_id is not None
                    and self._is_run_non_terminal(current_run_id)
                ):
                    self._run_writer.transition_run(
                        current_run_id,
                        "failed",
                        failure_reason=error_msg,
                        failure_kind=error_kind,
                    )
                    # bug-013: the dead engine process never wrote a terminal
                    # status for the node_run it was executing, leaving it
                    # stuck `running` with no failure_reason for the monitor
                    # to render. Stamp it failed alongside the run row.
                    self._run_writer.fail_node_runs_for_run(current_run_id, error_msg)
                    self._registry.set_failed(pipeline_id, error_msg)
                    return

            finally:
                if lock_key is not None and current_run_id is not None:
                    await self._release_worktree_lock(lock_key, current_run_id)

            # The previous attempt failed. Stamp its run row terminal before
            # deciding whether to retry — AC-003: the old row is not mutated
            # again, a new row is created for the next attempt.
            failed_run_id = current_run_id
            if self._run_writer is not None and failed_run_id is not None:
                self._run_writer.transition_run(
                    failed_run_id,
                    "failed",
                    failure_reason=error_msg,
                    failure_kind=error_kind,
                )

            record = self._registry.get(pipeline_id)
            if max_retries is None:
                retry_limit, retries_used = record.max_retries, record.retry_count
            else:
                retry_limit, retries_used = max_retries, attempts_retried
            if retries_used >= retry_limit:
                limit_text = (
                    "Retries disabled for this run"
                    if retry_limit == 0 and max_retries is not None
                    else f"Max retries ({retry_limit}) exceeded"
                )
                self._registry.set_failed(pipeline_id, f"{limit_text} — last error: {error_msg}")
                return

            attempts_retried += 1
            record = self._registry.increment_retry(pipeline_id, error_msg)
            delay = min(_BACKOFF_BASE * (2 ** (retries_used)), _BACKOFF_MAX)
            await asyncio.sleep(delay)

            # AC-003: on retry, a new runs row is created for the next attempt.
            # The previous row stays in `failed`; `parent_run_id` threads the
            # retry chain so consumers can reconstruct it.
            if self._run_writer is not None and failed_run_id is not None:
                try:
                    retry_run_id = self._run_writer.create_retry(failed_run_id)
                except ConcurrencyKeyHeld as held:
                    self._registry.set_failed(
                        pipeline_id, f"Retry abandoned — {held} — last error: {error_msg}"
                    )
                    return
                if retry_run_id is not None:
                    current_run_id = retry_run_id
                    attempt_run_ids.append(current_run_id)

    def _profile_of_attempt(self, run_id: str | None, requested: str | None) -> str | None:
        """The profile the worker of this attempt runs on: the run row's, else the caller's.

        Runner contract (REQ-BUG-030 D-2): the row wins. The row holds the profile the run
        resolved at creation, and a retry row copies it, so every attempt of a chain runs on one
        profile whatever the caller passed. The caller's ``binding_profile`` argument only
        covers a run with no writer, no row or a row that stores none (created before that
        change).
        """
        if self._run_writer is None or run_id is None:
            return requested
        row = self._run_writer.get_run_raw(run_id)
        stored = row.get("binding_profile") if row is not None else None
        return stored or requested

    def _discard_kept_session_stores(self, run_id: str, workspace_path: str) -> None:
        """Remove the session stores kept for the chain *run_id* ends, once it ended `completed`.

        REQ-PIPELINE-134 AC-005: a failed or cancelled attempt keeps its stores so a
        continuation can resume them; when the chain completes nothing can need them.
        A run that settled `incomplete` leaves the chain open, so it keeps them.
        """
        assert self._run_writer is not None
        run = self._run_writer.get_run_raw(run_id)
        if run is not None and run["status"] == "completed":
            remove_kept_stores_of_chain(run_id, workspace_path, self._run_writer.get_run_raw)

    def _compose_node_attributed_reason(self, run_id: str | None, fallback: str) -> str:
        """Prefer the run's own failed-node attribution over the raw exception text.

        `fallback` (`_failure_message_for_exception`, already classified as a
        real captured reason rather than the reserved `subprocess_died`
        literal — callers must not invoke this for that case, see the call
        site) is what the caught exception's own message says. It is not
        guaranteed to match the wording the failing node's own `node_runs`
        row captured (a wrapping exception can reformat or truncate the
        underlying message differently). `get_failed_node_summary` reads the
        SAME rows through the single-owner selection rule
        (`failure_reason.select_failed_node`) the pipeline engine's CLI path
        applies, so the two components attribute a run to the same node with
        the same wording. Falls back to `fallback` unchanged when no node run
        explains the failure (e.g. the writer is unavailable, or the crash
        genuinely predates any node recording a reason).
        """
        if self._run_writer is None or run_id is None:
            return fallback
        selected = self._run_writer.get_failed_node_summary(run_id)
        if selected is None:
            return fallback
        return _sanitize_failure_message(format_run_failure_reason(*selected))

    def _resolve_worktree_lock_key(
        self, run_id: str | None, exec_cwd: str | None, workspace_path: str, pipeline_config: str
    ) -> str | None:
        """Return the worktree path to lock for this attempt, or ``None``.

        Only a run launched from inside a git worktree takes a lock
        (REQ-PLATFORM-058 AC-001): the invocation context must name a
        ``worktree`` and the resolved ``exec_cwd`` must be that worktree. A
        run with no context, or whose cwd was clamped to a non-worktree
        directory, is unlocked, as is a run of a pipeline that declares
        ``worktree_lock: false`` (REQ-CLI-035). A run that holds a
        ``concurrency_key`` is excluded by its key alone and takes no lock
        (REQ-PIPELINE-140).
        """
        if self._worktree_lock_store is None or self._run_writer is None:
            return None
        if not pipeline_takes_worktree_lock(workspace_path, pipeline_config):
            return None
        if run_id is None or exec_cwd is None:
            return None
        row = self._run_writer.get_run_raw(run_id)
        if row is None:
            return None
        context = InvocationContext.from_json(row.get("invocation_context"))
        if context is None or context.exec_cwd != exec_cwd:
            return None
        if self._run_writer.concurrency_key_of(run_id) is not None:
            return None
        return lock_key_for(context)

    async def _acquire_worktree_lock(self, lock_key: str, run_id: str) -> None:
        """Acquire the worktree lock and emit one change event per real transition."""
        assert self._worktree_lock_store is not None
        result = await asyncio.to_thread(self._worktree_lock_store.acquire, lock_key, run_id)
        if result["already_held"]:
            return
        previous_run_id = result["reclaimed_run_id"]
        await self._emit_worktree_lock_change(
            "reclaimed" if previous_run_id is not None else "acquired",
            result["worktree_path"],
            run_id,
            previous_run_id,
        )

    async def _release_worktree_lock(self, lock_key: str, run_id: str) -> None:
        """Release the lock held by ``run_id``; emit ``released`` only if it was held."""
        assert self._worktree_lock_store is not None
        try:
            released = await asyncio.to_thread(self._worktree_lock_store.release, lock_key, run_id)
        except Exception:
            logger.exception("failed to release worktree lock %s for run %s", lock_key, run_id)
            return
        if released:
            normalized = self._worktree_lock_store._normalize(lock_key)
            await self._emit_worktree_lock_change("released", normalized, run_id, None)

    async def _emit_worktree_lock_change(
        self,
        change: str,
        worktree_path: str,
        run_id: str,
        previous_run_id: str | None,
    ) -> None:
        """Hand a change event to the listener; listener errors never fail the run."""
        listener = self._on_worktree_lock_change
        if listener is None:
            return
        pipeline_id = None
        if self._run_writer is not None:
            row = self._run_writer.get_run_raw(run_id)
            pipeline_id = row["pipeline_id"] if row is not None else None
        try:
            await listener(
                {
                    "change": change,
                    "worktree_path": worktree_path,
                    "run_id": run_id,
                    "pipeline_id": pipeline_id,
                    "previous_run_id": previous_run_id,
                }
            )
        except Exception:
            logger.exception("worktree lock listener failed for run %s", run_id)

    def _resolve_exec_cwd(self, run_id: str | None) -> str | None:
        """Read the run's persisted invocation-context execution cwd, if any.

        Returns the caller's worktree (``invocation_context.exec_cwd``) so the
        engine subprocess runs there. Returns ``None`` when there is no run
        writer, no run row, or no invocation context — an un-instrumented run
        then executes in the registered workspace path as before.
        """
        if self._run_writer is None or run_id is None:
            return None
        row = self._run_writer.get_run_raw(run_id)
        if row is None:
            return None
        context = InvocationContext.from_json(row.get("invocation_context"))
        return context.exec_cwd if context is not None else None

    def _execute(
        self,
        pipeline_id: str,
        workspace_path: str,
        pipeline_config: str,
        run_id: str | None,
        binding_profile: str | None = None,
        exec_cwd: str | None = None,
    ) -> None:
        # ``run`` returns early when ``_pipeline_fn`` is None, so this is
        # only reached when a callable was wired in.
        assert self._pipeline_fn is not None
        # Use keyword args so callers with the legacy positional signature
        # remain compatible (they accept **kwargs or ignore unknown fields).
        kwargs: dict = {"run_id": run_id}
        if binding_profile:
            kwargs["binding_profile"] = binding_profile
        # Only forwarded when a terminal caller supplied invocation context, so
        # in-process test callables (which do not accept it) stay compatible.
        if exec_cwd is not None:
            kwargs["exec_cwd"] = exec_cwd
        # The production subprocess wrapper registers its spawned child so
        # runs.cancel can terminate it (bug-002). Only the subprocess-mode
        # pipeline_fn accepts this kwarg; in-process callables run synchronously
        # with no child to track, so it is withheld from them.
        if self._subprocess_mode and run_id is not None:
            kwargs["process_registry"] = self._process_registry
        self._pipeline_fn(pipeline_id, workspace_path, pipeline_config, **kwargs)

    async def _await_execution_with_hitl_aware_timeout(
        self,
        coro,
        run_id: str | None,
        timeout: float | None = None,
    ) -> None:
        """Await the execution coroutine, bounding only its *compute* time.

        A run has a limit only when its caller, or whoever built this runner,
        gave one. Without it nothing bounds the run: a script or agent execution
        has a wall-clock limit only when the operator configured one, so a hung
        process holds the run open until somebody cancels it.

        The execution timeout must bound actual compute, not a human's
        think-time at an interactive gate (bug-009). A run blocked at a HITL
        node holds the engine subprocess open while it waits for a response, so
        wrapping the whole execution in a fixed ``asyncio.wait_for`` kills a
        legitimately-paused run at the timeout boundary — violating the PRD
        "Human-in-the-Loop by Design" principle.

        Instead of a single fixed timeout, run the execution as a task and poll
        the run's node-run states: the timeout clock only advances while NO node
        is ``hitl_needed``. While a node waits on a human the clock is suspended,
        so unbounded human think-time never trips the timeout. Once the response
        arrives and the node leaves ``hitl_needed`` the clock resumes.

        When we cannot observe HITL state (no ``run_writer``/``run_id`` — e.g.
        in-process callables or pre-run-row paths) this degrades to a plain
        fixed timeout, preserving the prior behaviour for those callers.

        Raises:
            asyncio.TimeoutError: When accumulated compute time exceeds the
                configured timeout. The caller's existing handler stamps the run
                failed with "Execution timed out".
        """
        task = asyncio.ensure_future(coro)
        budget = self._timeout if timeout is None else timeout

        # No HITL observability: fall back to the simple fixed timeout so the
        # in-process / no-run-writer callers behave exactly as before.
        if self._run_writer is None or run_id is None:
            try:
                await asyncio.wait_for(task, timeout=budget)
            except asyncio.TimeoutError:
                task.cancel()
                await self._end_worker_of_timed_out_run(run_id)
                raise
            return

        if budget is None:
            # Shielded like the polling below, so cancelling this wait leaves
            # the execution to its own cancellation path.
            await asyncio.shield(task)
            return

        compute_elapsed = 0.0
        while True:
            try:
                # Wait up to one poll interval for the task to finish. If it
                # does, success — return its result (propagating any exception).
                await asyncio.wait_for(asyncio.shield(task), timeout=_TIMEOUT_POLL_INTERVAL)
                return
            except asyncio.TimeoutError:
                # The poll interval elapsed without completion. Only count it
                # against the budget when the run is NOT blocked on a human.
                if task.done():
                    # Completed exactly at the poll boundary; surface its result.
                    await task
                    return
                if not await self._run_is_clock_suspended(run_id):
                    # The blocked-read runs on a worker thread and takes real
                    # time, during which a gate answered right at the poll
                    # boundary lets the run finish: its node leaves
                    # ``hitl_needed`` (read as not-blocked) and the task
                    # completes. Re-check completion before accruing, otherwise
                    # that run is misclassified as "Execution timed out".
                    if task.done():
                        await task
                        return
                    compute_elapsed += _TIMEOUT_POLL_INTERVAL
                    if compute_elapsed >= budget:
                        task.cancel()
                        await self._end_worker_of_timed_out_run(run_id)
                        raise asyncio.TimeoutError()
                # else: HITL-blocked — clock suspended, do not accrue elapsed.

    async def _end_worker_of_timed_out_run(self, run_id: str | None) -> None:
        """Terminate the engine worker of a run that reached its compute limit.

        Cancelling the asyncio task only abandons the thread that waits on the
        engine child; the child, and every agent or script process it started,
        would keep running. This reuses the run-cancel termination path
        (``RunProcessRegistry.terminate``: SIGTERM, then SIGKILL after
        ``_TERMINATE_GRACE_SECONDS``). On SIGTERM the engine ends the process
        groups of its own agent and script processes, so no process of the run
        outlives the grace period. Runs off the event loop because the bounded
        reap blocks for up to the grace period.

        The worker is signalled the same way for a cancel and for a timeout, so the
        cause is recorded on the run first (REQ-BUG-034): the worker reads it to name
        why the usage of its running agent calls is partial.
        """
        if run_id is None:
            return
        if self._run_writer is not None:
            await asyncio.to_thread(
                self._run_writer.record_run_termination_cause, run_id, "run_timeout"
            )
        await asyncio.to_thread(self._process_registry.terminate, run_id)

    async def _run_is_clock_suspended(self, run_id: str) -> bool:
        """Return True while the execution-timeout clock must not advance.

        Independent conditions suspend the clock, each because the delay
        is caused by something other than the engine's own compute:

        - Any node of the run is awaiting human input (``hitl_needed``,
          bug-009): the engine subprocess is blocked on a human response.
        - The run itself is ``paused`` (REQ-SERVER-037): a supervisor's
          ``runs.pause`` has SIGSTOPped every running node's process group,
          so the run is not consuming compute either, and must not trip
          "Execution timed out" while it waits to be resumed.
        - Any node of the run is ``waiting_for_batch`` (REQ-PIPELINE-131): its
          Message Batches job is open while another branch still runs. The wait
          while no engine runs at all is outside any timeout by construction.

        Reads the run's node-run states and the run's own status off the
        worker thread (the store is sync).
        """
        if self._run_writer is None:
            return False
        run_row = await asyncio.to_thread(self._run_writer.get_run_raw, run_id)
        if run_row is not None and run_row["status"] == "paused":
            return True
        states = await asyncio.to_thread(self._run_writer.list_run_node_run_states, run_id)
        return any(s["status"] in _CLOCK_SUSPENDING_NODE_STATUSES for s in states)

    def _run_is_waiting(self, run_id: str | None) -> bool:
        """Return True when the runs row is ``waiting`` on open batch jobs (REQ-PIPELINE-131)."""
        if self._run_writer is None or run_id is None:
            return False
        raw = self._run_writer.get_run_raw(run_id)
        return raw is not None and raw["status"] == "waiting"

    def _is_run_non_terminal(self, run_id: str) -> bool:
        """Return True when the runs row is still in a non-terminal status.

        Used by the subprocess-death check (REQ-SERVER-017 AC-003) to decide
        whether the subprocess exited before writing its own terminal status.
        """
        if self._run_writer is None:
            return False
        raw = self._run_writer.get_run_raw(run_id)
        if raw is None:
            return False
        return raw["status"] not in ("completed", "failed", "cancelled", "incomplete")
