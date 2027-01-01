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

"""Why an enabled Agent Watchdog did not attempt to recover a failed node (REQ-UI-115).

A terminal failure's incident records the Agent Watchdog's involvement in two
places: its ``attempts`` count and the ``suggested_fix`` note the engine wrote
(``_fail_node_terminal``). This module reads those two facts back into one
structured reason, so the run monitor, ``art`` and any other client render the
same words instead of each re-deriving them from the note text.

``attempts`` is ``0`` only when the pipeline declares an enabled watchdog that
made no attempt; it is ``None`` for a pipeline without one. That is the fact
that keeps a configuration-finding note on an unwatched pipeline from reading
as a skipped recovery.
"""

from __future__ import annotations

import re

from .failure_diagnostic import ENVIRONMENTAL_FAILURE_CLASSES

__all__ = [
    "REASON_BUDGET_CAP",
    "REASON_CONFIGURATION_FINDING",
    "REASON_ENVIRONMENTAL_CLASS",
    "watchdog_not_attempted",
]

REASON_BUDGET_CAP = "budget_cap"
REASON_CONFIGURATION_FINDING = "configuration_finding"
REASON_ENVIRONMENTAL_CLASS = "environmental_class"

_PREFIX = "Agent Watchdog recovery not attempted"

_CONFIGURATION_NOTE = re.compile(
    r"^configuration finding: failure class (?P<failure_class>[^\s:]+): "
    r"(?P<detail>.*); not attempted by Agent Watchdog recovery$",
    re.DOTALL,
)
_BUDGET_CAP_NOTE = re.compile(
    r"^agent watchdog diagnosis: agent watchdog run budget cap reached "
    r"\((?P<detail>[^)]*)\) before this attempt started;"
)


def watchdog_not_attempted(attempts: int | None, suggested_fix: str | None) -> dict | None:
    """Return the structured not-attempted reason for an incident, or ``None``.

    ``None`` covers every case the run monitor must stay silent about: no
    watchdog involvement (``attempts`` is ``None``), one or more genuine
    attempts, and a watchdog that never entered its recovery loop.

    The result carries ``reason`` (one of the ``REASON_*`` tokens),
    ``failure_class`` and ``detail`` (each ``None`` when they do not apply)
    and ``summary``, the sentence every client shows verbatim.
    """
    if attempts != 0 or not suggested_fix:
        return None
    budget_cap = _BUDGET_CAP_NOTE.match(suggested_fix)
    if budget_cap is not None:
        detail = budget_cap.group("detail")
        return {
            "reason": REASON_BUDGET_CAP,
            "failure_class": None,
            "detail": detail,
            "summary": f"{_PREFIX}: run budget cap reached before the first attempt ({detail}).",
        }
    configuration = _CONFIGURATION_NOTE.match(suggested_fix)
    if configuration is None:
        return None
    failure_class = configuration.group("failure_class")
    detail = configuration.group("detail")
    if failure_class in ENVIRONMENTAL_FAILURE_CLASSES:
        reason = REASON_ENVIRONMENTAL_CLASS
        label = f"environmental failure class {failure_class}"
    else:
        reason = REASON_CONFIGURATION_FINDING
        label = f"configuration finding (failure class {failure_class})"
    return {
        "reason": reason,
        "failure_class": failure_class,
        "detail": detail,
        "summary": f"{_PREFIX}: {label}: {detail}",
    }
