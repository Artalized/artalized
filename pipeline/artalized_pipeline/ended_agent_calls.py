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
"""Why and when the engine ends an agent call, so the usage it reported is never lost (REQ-BUG-034).

An agent call the engine ends records one partial ledger row with the usage its agent reported up
to the end and the cause of the end. Three ends reach that row:

- a sandbox limit or a cancellation of the awaiting stream, handled where the stream is read;
- an agent process that exits without its terminal result, classified by
  :func:`end_cause_of_exit_without_result`;
- a SIGTERM to the engine worker (the server's cancel and run-timeout delivery), after which the
  awaiting stream never resumes: the worker's signal handler drains the registry below, and the
  cause comes from :func:`engine_signal_cause`.
"""

from __future__ import annotations

import contextlib
import itertools
from collections.abc import Callable

from .identity import PARTIAL_USAGE_CAUSES, IdentityStore, RunStatus
from .sandbox import classify_limit_failure, describe_setup_failure, shows_address_space_breach

# The shell convention a relayed signal death takes: 128 plus the signal number (a signal-killed
# direct child reports a negative code instead).
_SHELL_SIGNAL_EXIT_FLOOR = 128


def end_cause_of_exit_without_result(
    returncode: int, output: str, stderr: str | None = None
) -> str | None:
    """Return why an agent process that exited with no terminal result counts as ended.

    ``None`` for a clean exit, for a sandbox that never started (nothing ran, so no call was
    ended) and for an ordinary non-zero exit the process chose (a failing script, a tool that
    rejected its input): those are the call's own failure, not an end the engine reads off the
    process. Otherwise the resource limit the exit shows (``cpu`` by its signal, ``memory`` by the
    allocation failure it printed under an address-space cap) or ``worker_death`` for a process a
    signal killed.
    """
    if returncode == 0:
        return None
    if describe_setup_failure(returncode, stderr if stderr is not None else output) is not None:
        return None
    limit = classify_limit_failure(returncode)
    if limit is None and shows_address_space_breach(returncode, output):
        limit = "memory"
    killed_by_signal = returncode < 0 or returncode > _SHELL_SIGNAL_EXIT_FLOOR
    return limit or ("worker_death" if killed_by_signal else None)


# Recorders of the agent calls running in this engine process, each writing the partial ledger row
# of its call. The engine worker cannot resume after the SIGTERM the server sends on a cancel or a
# run timeout, so its signal handler records the usage of every running call through this registry
# before the process dies. No lock guards it: the handler runs on the main thread between two
# bytecodes and must never wait on a lock the interrupted frame holds; a dict insert, a pop and a
# copy are each atomic. A recorder reads the stream state of the interrupted frame as it stands, so
# the row is a floor of what the agent reported, never an estimate.
_live_agent_call_recorders: dict[int, Callable[[str], None]] = {}
_live_agent_call_tokens = itertools.count()


def register_live_agent_call(recorder: Callable[[str], None]) -> int:
    """Register the recorder of a running agent call; returns the token to forget it with."""
    token = next(_live_agent_call_tokens)
    _live_agent_call_recorders[token] = recorder
    return token


def forget_live_agent_call(token: int) -> None:
    """Drop a finished agent call's recorder."""
    _live_agent_call_recorders.pop(token, None)


def record_usage_of_live_agent_calls(cause: str) -> int:
    """Record the partial usage of every running agent call; returns how many were running.

    Best effort per call: one call that cannot be recorded never keeps the others from it.
    """
    recorders = list(_live_agent_call_recorders.values())
    for recorder in recorders:
        with contextlib.suppress(Exception):
            recorder(cause)
    return len(recorders)


def engine_signal_cause(identity_store: IdentityStore, run_id: str) -> str:
    """Return the cause of a SIGTERM to this run's engine worker.

    The server signals the worker the same way for a cancel and for a run timeout, and tells them
    apart only by what it recorded first: a cancel leaves the run `cancelled`, a timeout records
    `termination_cause = run_timeout`. A cancelled run is a cancel whatever else was recorded, so a
    stale timeout never outranks it. A signal the server did not explain (a shutdown, an operator)
    is `engine_terminated`.
    """
    run = identity_store.get_run(run_id) or {}
    if run.get("status") == RunStatus.CANCELLED.value:
        return "cancel"
    recorded_cause = run.get("termination_cause")
    if recorded_cause in PARTIAL_USAGE_CAUSES:
        return recorded_cause
    return "engine_terminated"
