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

"""The recommended-default check both gate writers share (REQ-CLI-037).

A waiting turn may carry the answer its author recommends and the reason. When the turn
offers a closed set of answers, a recommendation outside that set is dropped with a
warning rather than stored, so a client never reads a recommendation it cannot submit.
"""

from __future__ import annotations


def offered_values(
    choices: list[str] | None, content_blocks: list[dict] | None
) -> list[str] | None:
    """The closed set of answers the turn offers, or ``None`` when it offers none.

    A ``choice`` content block wins over the legacy ``choices`` list, as a client sees
    only the block.
    """
    values: list[str] | None = None
    for block in content_blocks or []:
        if isinstance(block, dict) and block.get("type") == "choice":
            values = []
            for option in block.get("options") or []:
                if isinstance(option, dict) and "value" in option:
                    values.append(str(option["value"]))
                elif isinstance(option, str):
                    values.append(option)
            break
    if values is None and choices:
        values = [str(choice) for choice in choices]
    return values


def check_recommended(
    recommended: object,
    recommended_reason: object,
    choices: list[str] | None,
    content_blocks: list[dict] | None,
    node_label: str,
) -> tuple[str | None, str | None, str | None]:
    """Return ``(value, reason, warning)`` to store for one turn.

    ``value`` is ``None`` when absent, empty, or outside the offered closed set (the last
    case sets ``warning``). The reason is kept only alongside a stored value.
    """
    value = str(recommended).strip() if isinstance(recommended, (str, int, float)) else ""
    reason = (
        recommended_reason.strip()
        if isinstance(recommended_reason, str) and recommended_reason.strip()
        else None
    )
    warning: str | None = None
    allowed = offered_values(choices, content_blocks)
    if not value:
        value = ""
    elif allowed is not None and value not in allowed:
        warning = (
            f"node '{node_label}': recommended default '{value}' is not one of the "
            f"offered choices ({', '.join(allowed)}); dropped"
        )
        value = ""
    stored_value = value or None
    return stored_value, reason if stored_value else None, warning
