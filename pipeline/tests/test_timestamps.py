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

import re
import time
from datetime import datetime, timezone

from artalized_pipeline import timestamps
from artalized_pipeline.timestamps import now_iso8601

_ISO8601_UTC_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$")


def _freeze_now(monkeypatch, instant: datetime) -> None:
    """Pin `timestamps.datetime.now(...)` to a fixed instant so the whole-second
    rendering path is exercised deterministically (a real `now()` almost never
    lands on microsecond == 0)."""

    class _FrozenClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return instant

    monkeypatch.setattr(timestamps, "datetime", _FrozenClock)


def test_now_iso8601_matches_utc_microsecond_format() -> None:
    assert _ISO8601_UTC_PATTERN.match(now_iso8601()) is not None


def test_now_iso8601_is_monotonically_non_decreasing() -> None:
    ts_a = now_iso8601()
    # Sleep past a microsecond tick so lexicographic compare is strict.
    time.sleep(0.001)
    ts_b = now_iso8601()
    assert ts_b > ts_a


def test_now_iso8601_round_trips_as_utc_datetime() -> None:
    parsed = datetime.fromisoformat(now_iso8601().replace("Z", "+00:00"))
    assert parsed.tzinfo is not None
    assert parsed.utcoffset() == timezone.utc.utcoffset(parsed)


def test_now_iso8601_renders_fixed_width_at_whole_second(monkeypatch) -> None:
    """bug-004: a whole-second instant (microsecond == 0) renders an explicit
    `.000000` field, not a truncated `...:00Z`. This engine writer is the primary
    writer of runs/node_runs.start_timestamp; it must render the identical
    fixed-width form the server's `canonicalize_timestamp` does, or `list_runs`
    ORDER BY / since-until lexicographic comparison mis-sorts whole-second rows."""
    _freeze_now(monkeypatch, datetime(2026, 6, 1, 5, 0, 0, tzinfo=timezone.utc))
    rendered = now_iso8601()
    assert rendered == "2026-06-01T05:00:00.000000Z"
    assert _ISO8601_UTC_PATTERN.match(rendered) is not None


def test_now_iso8601_whole_second_sorts_before_sub_second(monkeypatch) -> None:
    """bug-004: fixed width makes the engine's whole-second rendering sort BEFORE
    a sub-second rendering at the same second -- the lexicographic-equals-temporal
    property `list_runs` relies on, which variable-width rendering inverted."""
    _freeze_now(monkeypatch, datetime(2026, 6, 1, 5, 0, 0, tzinfo=timezone.utc))
    whole_rendered = now_iso8601()
    _freeze_now(monkeypatch, datetime(2026, 6, 1, 5, 0, 0, 1, tzinfo=timezone.utc))
    sub_rendered = now_iso8601()

    assert whole_rendered == "2026-06-01T05:00:00.000000Z"
    assert sub_rendered == "2026-06-01T05:00:00.000001Z"
    assert whole_rendered < sub_rendered
