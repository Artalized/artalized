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

"""The improver's numeric inputs: one set of defaults, bounds and refusals.

``pipeline-improver`` parses its inputs here, and so does a pipeline that passes them through to a
nested improver, so the caller can refuse at its own startup exactly what the improver would refuse.

Pure stdlib, importable standalone like its sibling modules.
"""

from __future__ import annotations

# The improver's `decide` node carries a static `retry.max_attempts: 49` (50 measured hypotheses
# including the first attempt), so a cap above that ceiling could never be reached.
MAX_ITERATION_CAP = 50
_DEFAULT_ITERATION_CAP = "3"
_DEFAULT_RUNS_PER_VARIANT = "3"


class InputError(ValueError):
    """An input value the improver refuses; the message names the input."""


def _positive_int(value: str, name: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise InputError(f"{name} must be an integer, got {value!r}") from exc
    if parsed < 1:
        raise InputError(f"{name} must be >= 1, got {parsed}")
    return parsed


def _number(value: str, name: str) -> float:
    try:
        return float(value)
    except ValueError as exc:
        raise InputError(f"{name} must be a number, got {value!r}") from exc


def non_negative_float(value: str, name: str) -> float:
    parsed = _number(value, name)
    if parsed < 0:
        raise InputError(f"{name} must be >= 0, got {parsed}")
    return parsed


def iteration_cap(value: str) -> int:
    """The iteration cap; blank is the default."""
    parsed = _positive_int(value or _DEFAULT_ITERATION_CAP, "iteration_cap")
    if parsed > MAX_ITERATION_CAP:
        raise InputError(
            f"iteration_cap must be <= {MAX_ITERATION_CAP} (retry.max_attempts bound), got {parsed}"
        )
    return parsed


def runs_per_variant(value: str) -> int:
    """The number of runs per variant; blank is the default."""
    return _positive_int(value or _DEFAULT_RUNS_PER_VARIANT, "runs_per_variant")


def token_budget(value: str) -> float | None:
    """The operator's token budget, or None when it is blank and has to be resolved."""
    stated = value.strip()
    if not stated:
        return None
    parsed = _number(stated, "token_budget")
    if parsed <= 0:
        raise InputError(f"token_budget must be > 0, got {parsed}")
    return parsed
