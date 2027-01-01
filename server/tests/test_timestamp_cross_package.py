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

"""Cross-package guard for the two canonical timestamp writers.

`runs` / `node_runs` rows are written by two intentionally non-importing writers:
the pipeline engine (`artalized_pipeline.timestamps.to_canonical_iso8601`) and
the server (`artalized_server.run_monitor.canonicalize_timestamp`). `list_runs`
compares `start_timestamp` as lexicographic TEXT, so temporal order equals text
order only when both writers render byte-for-byte identical fixed-width strings.
This test fails loudly if the two renderings ever diverge (REVIEW-001 #3).
"""

from datetime import datetime, timedelta, timezone

import pytest

from artalized_pipeline.timestamps import to_canonical_iso8601
from artalized_server.run_monitor import canonicalize_timestamp


@pytest.mark.parametrize(
    "value",
    [
        datetime(2026, 4, 19, 5, 0, 0, tzinfo=timezone.utc),  # whole second
        datetime(2026, 4, 19, 5, 0, 0, 1, tzinfo=timezone.utc),  # 1 microsecond
        datetime(2026, 4, 19, 5, 0, 0, 123456, tzinfo=timezone.utc),  # full microseconds
        datetime(2026, 4, 19, 5, 0, 0),  # tz-naive (assumed UTC)
        datetime(2026, 4, 19, 7, 0, 0, tzinfo=timezone(timedelta(hours=2))),  # non-UTC offset
    ],
)
def test_server_and_pipeline_writers_render_identically(value: datetime) -> None:
    assert canonicalize_timestamp(value) == to_canonical_iso8601(value)
