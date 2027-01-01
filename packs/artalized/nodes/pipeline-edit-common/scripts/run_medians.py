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

"""Median figures over measured runs, shared by the improver and by callers that report its findings.

Operates on the plain run dicts of the findings file. Pure stdlib, importable standalone.
"""

from __future__ import annotations

import statistics
from typing import Any


def _median_of_present(values: list[Any]) -> float | None:
    present = [value for value in values if value is not None]
    return statistics.median(present) if present else None


def tokens_median(runs: list[dict[str, Any]]) -> float | None:
    """Median total tokens across runs, None when no run reported any."""
    return _median_of_present([run.get("metrics", {}).get("total_tokens") for run in runs])


def _runs_reporting_usage(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The runs that report cost or tokens, or every run when none does.

    The ``measure_non_mock_exercises`` opt-in measures mock exercises beside real ones. A mock run
    reports neither cost nor tokens and finishes in a fraction of a second, so its wall-clock time is
    no figure either: it would pull the median of a mixed set towards zero. A set with no reporting
    run at all (a pure mock target) keeps every run.
    """
    reporting = [
        run for run in runs
        if run.get("metrics", {}).get("cost") is not None or run.get("metrics", {}).get("total_tokens") is not None
    ]
    return reporting or list(runs)


def wall_clock_median(runs: list[dict[str, Any]]) -> float | None:
    """Median wall-clock seconds across runs, None for runs measured before it was recorded.

    Runs that report neither cost nor tokens are left out when another run reports one
    (see ``_runs_reporting_usage``).
    """
    return _median_of_present(
        [run.get("metrics", {}).get("wall_clock_seconds") for run in _runs_reporting_usage(runs)]
    )
