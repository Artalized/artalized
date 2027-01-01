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

"""Separate an invocation's own usage from a resumed session's cumulative usage.

REQ-PIPELINE-111 (AC-003, D-8, D-9). Claude Code restores its usage and cost
tracker when a session is resumed, so the ``modelUsage`` figures and
``total_cost_usd`` of a resumed invocation are cumulative over the whole
session. Recording them as that invocation's usage would count the earlier
invocations again in every run total. The own figures are recovered by
subtracting the cumulative figures of the predecessor invocation (the latest
ledger row of the session being resumed).

Which fields grow on resume was confirmed against a recorded fixture pair
(``tests/fixtures/resumed_session``): ``modelUsage`` tokens and
``total_cost_usd`` are cumulative after both a same-session resume and a
``--fork-session`` resume; the top-level ``usage`` object is own. Only the
former feed the ledger's ``usage_*`` and ``reported_cost`` columns.
"""

from collections.abc import Mapping
from dataclasses import dataclass

TOKEN_FIELDS = (
    "input_tokens",
    "output_tokens",
    "cache_creation_tokens",
    "cache_read_tokens",
    "thinking_tokens",
)
COST_FIELD = "cost"

# Fields of the reported usage that are session-cumulative on a resumed
# invocation. A field outside this set is taken as the invocation's own figure.
CUMULATIVE_FIELDS_ON_RESUME = frozenset((*TOKEN_FIELDS, COST_FIELD))

# Context modes whose invocation resumes a recorded session, and for which the
# tool reports session-cumulative figures.
CUMULATIVE_CONTEXT_MODES = frozenset(("shared", "fork"))

SCOPE_OWN = "own"
SCOPE_SESSION_CUMULATIVE = "session_cumulative"

_COST_DECIMALS = 12


@dataclass(frozen=True)
class ScopedUsage:
    """One invocation's own figures next to the session-cumulative figures.

    ``own`` maps every field in :data:`CUMULATIVE_FIELDS_ON_RESUME` to the
    figure for this invocation alone (``None`` when it cannot be derived).
    ``session`` holds the tool's cumulative figures, or ``None`` for a fresh
    session. ``cost_scope`` states what the ledger's ``reported_cost`` is.
    """

    own: Mapping[str, int | float | None]
    session: Mapping[str, int | float | None] | None
    cost_scope: str


def _difference(
    reported: int | float | None, predecessor: int | float | None, field: str
) -> int | float | None:
    if reported is None or predecessor is None:
        return None
    difference = reported - predecessor
    if difference < 0:
        return None
    return round(difference, _COST_DECIMALS) if field == COST_FIELD else difference


def _decreased(reported: int | float | None, predecessor: int | float | None) -> bool:
    return reported is not None and predecessor is not None and reported < predecessor


def split_session_usage(
    reported: Mapping[str, int | float | None],
    *,
    resumed: bool,
    predecessor: Mapping[str, int | float | None] | None,
) -> ScopedUsage:
    """Derive this invocation's own figures from what the tool reported.

    A fresh session reports its own figures. A resumed one reports cumulative
    figures: own is the reported value minus the predecessor's cumulative
    value. Without a predecessor row, or when any cumulative field went
    backwards (the premise failed), no own tokens are claimed and the cost is
    kept as the cumulative value under scope ``session_cumulative``, so a
    cumulative figure is never presented as own.
    """
    own = {field: reported.get(field) for field in CUMULATIVE_FIELDS_ON_RESUME}
    if not resumed:
        return ScopedUsage(own=own, session=None, cost_scope=SCOPE_OWN)

    session = dict(own)
    if predecessor is None:
        return ScopedUsage(
            own={**dict.fromkeys(TOKEN_FIELDS), COST_FIELD: reported.get(COST_FIELD)},
            session=session,
            cost_scope=SCOPE_SESSION_CUMULATIVE,
        )

    differences = {
        field: _difference(reported.get(field), predecessor.get(field), field)
        for field in CUMULATIVE_FIELDS_ON_RESUME
    }
    went_backwards = any(
        _decreased(reported.get(field), predecessor.get(field))
        for field in CUMULATIVE_FIELDS_ON_RESUME
    )
    if went_backwards:
        return ScopedUsage(
            own={**dict.fromkeys(TOKEN_FIELDS), COST_FIELD: reported.get(COST_FIELD)},
            session=session,
            cost_scope=SCOPE_SESSION_CUMULATIVE,
        )
    return ScopedUsage(own=differences, session=session, cost_scope=SCOPE_OWN)
