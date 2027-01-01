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

"""Order statistics shared by the node analytics (server) and the replay worker (REQ-PIPELINE-108).

Lives in the pipeline package because the engine never imports `artalized_server`.
"""

import math
from collections.abc import Sequence

SPREAD_DIGITS = 6


def nearest_rank(sorted_values: Sequence[float], fraction: float) -> float:
    """Return the nearest-rank percentile of an ascending, non-empty sequence."""
    return sorted_values[max(math.ceil(fraction * len(sorted_values)), 1) - 1]


def spread_block(values: Sequence[float | int]) -> dict[str, float | int | None]:
    """Return min, median, p95 and max of *values*; every entry is `None` when empty."""
    block: dict[str, float | int | None]
    if not values:
        block = {"min": None, "median": None, "p95": None, "max": None}
    else:
        ordered = sorted(values)
        block = {
            "min": round(ordered[0], SPREAD_DIGITS),
            "median": round(nearest_rank(ordered, 0.5), SPREAD_DIGITS),
            "p95": round(nearest_rank(ordered, 0.95), SPREAD_DIGITS),
            "max": round(ordered[-1], SPREAD_DIGITS),
        }
    return block
