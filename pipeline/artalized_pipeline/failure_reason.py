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

"""Canonical run-failure-reason composition.

The rule "a run's failure reason names the node that actually failed" has a
selection half (which node is the cause) and a rendering half (how the reason
is worded). Both halves need to agree between the engine CLI's own terminal
transition and the server runner's terminal transition, or a headless run and
a server-launched run can report a different cause for the same underlying
``node_runs`` rows. This module owns the rule for the pipeline package.

``server/artalized_server/failure_reason.py`` mirrors it, because the server
does not depend on the pipeline package at runtime (it is a dev-only
dependency, declared for exactly the cross-package contract test that pins
the two together).

MIRROR CONTRACT. The mirrored surface is exactly the shared rule:
:data:`RUN_FAILURE_REASON_TEMPLATE`, :data:`FAILED_NODE_ORDER_BY`,
:func:`format_run_failure_reason` and :func:`select_failed_node`. A rule
helper added here belongs on both sides.

:func:`exception_reason` is the one deliberate exception, and is
pipeline-only. It renders a caught exception as the run's stored reason when
no node run explains the failure, which is the engine's job because the
engine owns its own terminal transition. The server's equivalent fallback
(a genuine subprocess crash with nothing captured) is classified through
``server/artalized_server/runner.py``'s own subprocess-death detection
instead, which has no pipeline-side counterpart.

The two sides are kept honest by
``server/tests/test_failure_reason_contract.py``, which asserts both modules
produce the same reason and name the same node for the same rows, and pins
the mirrored public surface -- both ``__all__`` and the public names each
module actually defines, which must agree -- so an addition on either side
forces an explicit decision even when ``__all__`` was not updated.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

__all__ = [
    "RUN_FAILURE_REASON_TEMPLATE",
    "FAILED_NODE_ORDER_BY",
    "exception_reason",
    "format_run_failure_reason",
    "select_failed_node",
]


# The one rendering of a node-attributed run failure. Kept as a module
# constant so a drift check can compare the literal across packages.
RUN_FAILURE_REASON_TEMPLATE = "node '{label}' failed: {reason}"

# The one ordering that decides WHICH failed node is "the" cause: the earliest
# started row wins, `rowid` breaking a timestamp tie deterministically. Both
# the engine's `list_node_runs` and the server's `get_failed_node_summary`
# splice this into their SQL so a run cannot be attributed to different nodes
# depending on which component is asked.
FAILED_NODE_ORDER_BY = "start_timestamp ASC, rowid ASC"

_FAILED_STATUS = "failed"


def exception_reason(exc: BaseException) -> str:
    """Render an exception as a non-empty operator-facing reason.

    ``str(exc)`` is the empty string for an argless exception. An empty
    reason is worse than a generic one: every reader that filters on
    ``failure_reason`` being non-blank then reports no cause at all. Naming
    the exception type keeps the row honest.

    Applied at the CLI boundary when no node run explains the failure --
    only the site holding the exception object knows its type.
    """
    message = str(exc).strip()
    return message or f"{type(exc).__name__} (no message)"


def format_run_failure_reason(node_label: str, node_reason: str) -> str:
    """Render the run-level reason for a failure attributed to one node."""
    return RUN_FAILURE_REASON_TEMPLATE.format(label=node_label, reason=node_reason)


def select_failed_node(node_runs: Iterable[Mapping]) -> tuple[str, str] | None:
    """Return ``(node label, reason)`` for the run's causal failed node.

    ``node_runs`` must already be ordered by :data:`FAILED_NODE_ORDER_BY`.

    Rows with no recorded reason are ignored: they carry nothing worth
    surfacing, and a generic sweep-stamped row would otherwise outrank a row
    whose reason the failing node genuinely captured. The author-facing
    ``short_id`` is preferred over ``node_id``, which is an opaque UUID
    whenever the node declares a short ID.

    Returns ``None`` when no failed node carries a reason -- a failure
    outside any node's execution has no node to name, and the caller falls
    back to the raised exception's own text.
    """
    for node_run in node_runs:
        if node_run["status"] != _FAILED_STATUS:
            continue
        reason = node_run["failure_reason"]
        if not reason or not reason.strip():
            continue
        # The first failure is the cause; later ones are consequences of it.
        return (node_run["short_id"] or node_run["node_id"], reason)
    return None
