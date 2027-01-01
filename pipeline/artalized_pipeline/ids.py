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

"""UUIDv7 identifier helpers for the pipeline identity model.

UUIDv7 primary keys are used for `run_id`, `node_run_id`, and `branch_id`
per REQ-PIPELINE-008 Resolved Design Decisions D2 and D3. The version-7
variant is time-ordered, which keeps B-tree index locality friendly
while remaining portable across projects and safe for log correlation.

The stdlib `uuid` module (Python 3.11) does not yet expose UUIDv7; the
`uuid6` package provides `uuid6.uuid7()` until stdlib support lands.
"""

import re

import uuid6


def new_run_id() -> str:
    return str(uuid6.uuid7())


def new_node_run_id() -> str:
    return str(uuid6.uuid7())


def new_batch_job_id() -> str:
    return str(uuid6.uuid7())


def new_branch_id() -> str:
    return str(uuid6.uuid7())


def new_output_chunk_id() -> str:
    return str(uuid6.uuid7())


def new_usage_id() -> str:
    return str(uuid6.uuid7())


# A retried nested pipeline gets its own scope segment `<invocation key>#attempt<N>`
# (REQ-EXTENSION-026); the first attempt carries no suffix.
ATTEMPT_SCOPE_SEPARATOR = "#attempt"
_ATTEMPT_SUFFIX = re.compile(re.escape(ATTEMPT_SCOPE_SEPARATOR) + r"(\d+)")


def attempt_scope_suffix(attempt: int) -> str:
    """Return the scope-segment suffix for a nested-pipeline attempt (empty for the first)."""
    return "" if attempt <= 1 else f"{ATTEMPT_SCOPE_SEPARATOR}{attempt}"


def scope_segment_invocation_key(segment: str) -> str:
    """Strip the attempt suffix from a scope segment, leaving the invocation key."""
    return segment.split(ATTEMPT_SCOPE_SEPARATOR, 1)[0]


# The Agent Watchdog starts a ``watchdog.pipeline`` repair as a nested run whose variable-scope
# segment is `<failed storage key>__agent_watchdog_recovery` for the first attempt and
# `<failed storage key>__agent_watchdog_recovery_<N>` for attempt N. The engine writes the
# segment; the run monitor and the audit evidence read it back, so all three share these helpers.
WATCHDOG_RECOVERY_NODE_SUFFIX = "__agent_watchdog_recovery"

_WATCHDOG_RECOVERY_SEGMENT = re.compile(
    rf"^(?P<failed_key>.+){re.escape(WATCHDOG_RECOVERY_NODE_SUFFIX)}(?:_(?P<attempt>\d+))?$"
)


def watchdog_recovery_node_id(storage_key: str, attempt_number: int = 1) -> str:
    """Return the synthetic node id an Agent Watchdog recovery attempt runs under.

    Distinct from the failed node's own storage key so the recovery invocation's
    MCP-scoped ``signal_confidence`` write never collides with the failed node's identity, and
    so the invocation is never mistaken for a second execution of the original node. Every
    attempt after the first carries its own ``_<N>`` suffix so each attempt's confidence write
    lands in a distinct file; the first attempt keeps the unqualified id.
    """
    suffix = (
        WATCHDOG_RECOVERY_NODE_SUFFIX
        if attempt_number <= 1
        else f"{WATCHDOG_RECOVERY_NODE_SUFFIX}_{attempt_number}"
    )
    return f"{storage_key}{suffix}"


def parse_watchdog_recovery_segment(segment: str) -> tuple[str, int] | None:
    """Read a scope segment as an Agent Watchdog repair run: ``(failed storage key, attempt)``.

    Returns ``None`` for any segment that is not one, including a pipeline node's own
    invocation segment, so a caller never counts a repair run as a node's sub-run.
    """
    match = _WATCHDOG_RECOVERY_SEGMENT.match(segment)
    if match is None:
        return None
    attempt = match.group("attempt")
    return match.group("failed_key"), int(attempt) if attempt is not None else 1


def strip_attempt_suffix(identity: str) -> str:
    """Return a node identity or scope path without any `#attempt<N>` segment suffix."""
    return _ATTEMPT_SUFFIX.sub("", identity)


def scope_attempt(variable_scope: str | None) -> int | None:
    """Return the nested-pipeline attempt a variable scope names, or None when it carries none."""
    match = _ATTEMPT_SUFFIX.search(variable_scope or "")
    return int(match.group(1)) if match else None
