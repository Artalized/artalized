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

"""Timestamp helpers for the pipeline identity model.

Per REQ-PIPELINE-008 Resolved Design Decision D6, all run and node run
timestamps are UTC ISO 8601 strings with a `Z` suffix (e.g.
`2026-04-19T15:30:00.123456Z`). The format is chosen for debuggability,
lexicographic ordering, and native SQLite date-function support.

Two-writer sync convention: `runs` / `node_runs` rows are written by two
independent, intentionally non-importing writers -- the pipeline engine (this
module, the primary writer during real execution via `identity.py`) and the
server (`server/artalized_server/run_monitor.py:canonicalize_timestamp`, the
trigger-time / recovery writer). `list_runs` compares `start_timestamp` values
as lexicographic TEXT, so temporal order equals text order ONLY when every
writer renders the SAME fixed width. Both writers therefore MUST pin
`timespec="microseconds"`; a variable-width rendering here re-opens the
whole-second mis-sort the server side already closed (bug-003 / bug-004). Keep
this rendering byte-for-byte identical to `canonicalize_timestamp`.
"""

from datetime import datetime, timezone


def to_canonical_iso8601(value: datetime) -> str:
    """Render *value* in the canonical fixed-width UTC ISO 8601 form.

    Pins `timespec="microseconds"` so a whole-second instant renders an explicit
    `.000000` fractional field (`...T05:00:00.000000Z`) rather than omitting it.
    Fixed width is a correctness requirement: it keeps lexicographic text order
    equal to chronological order for the `runs.start_timestamp` /
    `node_runs.start_timestamp` columns `list_runs` sorts and range-filters. A
    tz-naive input is assumed UTC. Kept byte-for-byte identical to the server's
    `canonicalize_timestamp` (the two-writer sync convention at the top of this
    module); the equality is guarded by a cross-package test.
    """
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def now_iso8601() -> str:
    """Return the current UTC time as a fixed-width canonical UTC ISO 8601 string.

    Delegates to `to_canonical_iso8601` so this engine writer stays byte-for-byte
    in sync with the server's `canonicalize_timestamp`.
    """
    return to_canonical_iso8601(datetime.now(timezone.utc))
