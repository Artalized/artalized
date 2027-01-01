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

"""Prompt-cache lapse detection for shared/fork session resumes (REQ-PIPELINE-089).

A ``context: shared`` or ``fork`` node resumes its predecessor's session. If
more wall-clock time has passed since the predecessor completed than the
effective prompt-cache TTL, the provider cache has expired and the resume
pays a full cache-write instead of a cheap cache-read. Detection is pure
arithmetic on one timestamp -- no extra model call, no added latency.
"""

import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from .models import CacheTtl

DEFAULT_CACHE_TTL_SECONDS = 300
_TTL_SECONDS = {CacheTtl.FIVE_MINUTES: 300, CacheTtl.ONE_HOUR: 3600}

# Demo/test only: seconds added to the engine's notion of "now" so a lapse can
# be produced deterministically without sleeping past a real TTL.
CLOCK_OFFSET_ENV_VAR = "ARTALIZED_CACHE_LAPSE_CLOCK_OFFSET_SECONDS"


@dataclass(frozen=True)
class CacheLapse:
    """A detected cache lapse: who the node resumed and how stale it was."""

    predecessor_node_id: str
    elapsed_seconds: float
    effective_ttl_seconds: int


def ttl_seconds(ttl: CacheTtl | None) -> int:
    """Return the TTL in seconds; ``None`` means the 5m provider default."""
    return _TTL_SECONDS.get(ttl, DEFAULT_CACHE_TTL_SECONDS)


def current_time() -> datetime:
    """UTC now plus the demo/test clock offset from the environment, if set."""
    now = datetime.now(timezone.utc)
    raw_offset = os.environ.get(CLOCK_OFFSET_ENV_VAR)
    if not raw_offset:
        return now
    try:
        return now + timedelta(seconds=float(raw_offset))
    except ValueError:
        return now


def _parse_iso8601(value: str) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


def detect_cache_lapse(
    predecessor_node_id: str,
    predecessor_completed_at: str | None,
    now: datetime,
    ttl: CacheTtl | None,
) -> CacheLapse | None:
    """Return a :class:`CacheLapse` when the gap exceeds the TTL, else ``None``.

    ``None`` is also returned when the predecessor has no usable completion
    timestamp -- no evidence of a lapse is not a lapse.
    """
    if not predecessor_completed_at:
        return None
    completed = _parse_iso8601(predecessor_completed_at)
    if completed is None:
        return None
    elapsed = (now - completed).total_seconds()
    limit = ttl_seconds(ttl)
    if elapsed <= limit:
        return None
    return CacheLapse(predecessor_node_id, elapsed, limit)
