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

Mirrors the shared rule surface of
``pipeline/artalized_pipeline/failure_reason.py`` -- that module is the
canonical statement of the rule; this is the server's copy. The duplication
exists because the server does not depend on the pipeline package at runtime
(it is a dev-only dependency, declared for the cross-package contract test),
the same mirroring convention already used elsewhere for cross-package
enums and formats.

MIRROR CONTRACT. The mirrored surface is exactly: ``RUN_FAILURE_REASON_TEMPLATE``,
``FAILED_NODE_ORDER_BY``, ``format_run_failure_reason`` and
``select_failed_node`` -- the rule for WHICH node is named and HOW the reason
is rendered, which both components must answer identically for the same
rows.

``exception_reason`` is deliberately NOT mirrored. It is pipeline-only: it
renders a caught exception as the run's stored reason when no node run
explains the failure, which is the engine's job because the engine owns its
own terminal transition. The server's equivalent fallback is a genuine
subprocess crash with nothing captured, classified through
``server/artalized_server/runner.py``'s own subprocess-death detection, which
has no pipeline-side counterpart.

``server/tests/test_failure_reason_contract.py`` asserts the two modules
render the same reason and select the same node for the same rows, AND pins
the mirrored surface twice over: ``__all__`` against the named set, and each
module's ``__all__`` against the public names it actually defines. Adding a
rule helper to either side therefore forces an explicit mirror-or-not
decision rather than silent drift, whether or not the author remembered to
list it in ``__all__``.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

__all__ = [
    "RUN_FAILURE_REASON_TEMPLATE",
    "FAILED_NODE_ORDER_BY",
    "format_run_failure_reason",
    "select_failed_node",
]


# The one rendering of a node-attributed run failure.
RUN_FAILURE_REASON_TEMPLATE = "node '{label}' failed: {reason}"

# The one ordering that decides WHICH failed node is "the" cause. Spliced into
# `RunMonitorStore.get_failed_node_summary`'s SQL.
FAILED_NODE_ORDER_BY = "start_timestamp ASC, rowid ASC"

_FAILED_STATUS = "failed"


def format_run_failure_reason(node_label: str, node_reason: str) -> str:
    """Render the run-level reason for a failure attributed to one node."""
    return RUN_FAILURE_REASON_TEMPLATE.format(label=node_label, reason=node_reason)


def select_failed_node(node_runs: Iterable[Mapping]) -> tuple[str, str] | None:
    """Return ``(node label, reason)`` for the run's causal failed node.

    ``node_runs`` must already be ordered by :data:`FAILED_NODE_ORDER_BY`.
    See the pipeline-side module for the full rationale; the selection is
    identical: skip rows with no recorded reason, prefer the author-facing
    ``short_id``, and take the first remaining row as the cause.
    """
    for node_run in node_runs:
        if node_run["status"] != _FAILED_STATUS:
            continue
        reason = node_run["failure_reason"]
        if not reason or not reason.strip():
            continue
        return (node_run["short_id"] or node_run["node_id"], reason)
    return None
