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

"""Standard 5-field cron expressions (stdlib only).

The one parser behind both ends of a pipeline's ``schedule:`` block: the engine refuses a
pipeline whose ``schedule.cron`` is not valid when it starts, and the server's scheduler
evaluates the same expression against the clock. Keeping the grammar in one module means a
schedule the engine accepted is a schedule the scheduler can fire.

Supported per field: numbers, ``*``, ``,`` (lists), ``-`` (ranges) and ``/`` (steps). Day of
week is 0-6 with 0 as Sunday.
"""

from datetime import datetime

CRON_FIELD_COUNT = 5

_FIELD_RANGES = [
    (0, 59),  # minute
    (0, 23),  # hour
    (1, 31),  # day of month
    (1, 12),  # month
    (0, 6),  # day of week (0=Sunday)
]


def validate_cron(expression: str) -> None:
    """Validate a 5-field cron expression. Raises ValueError on bad syntax."""
    fields = expression.strip().split()
    if len(fields) != CRON_FIELD_COUNT:
        raise ValueError(
            f"Cron expression must have {CRON_FIELD_COUNT} fields (got {len(fields)}): "
            f"{expression!r}"
        )
    for index, field_text in enumerate(fields):
        lowest, highest = _FIELD_RANGES[index]
        parse_cron_field(field_text, lowest, highest)


def parse_cron_field(field_text: str, lowest: int, highest: int) -> set[int]:
    """Parse a single cron field into the set of matching integer values."""
    matching: set[int] = set()
    for part in field_text.split(","):
        matching |= _parse_part(part.strip(), lowest, highest)
    return matching


def _parse_part(part: str, lowest: int, highest: int) -> set[int]:
    """Parse one comma-separated element (may contain ``/`` step and ``-`` range)."""
    step = 1
    if "/" in part:
        range_part, step_text = part.split("/", 1)
        step = int(step_text)
        if step < 1:
            raise ValueError(f"Step must be >= 1, got {step}")
    else:
        range_part = part

    if range_part == "*":
        return set(range(lowest, highest + 1, step))

    if "-" in range_part:
        start_text, end_text = range_part.split("-", 1)
        start, end = int(start_text), int(end_text)
        if start < lowest or end > highest or start > end:
            raise ValueError(f"Range {start}-{end} out of bounds [{lowest}-{highest}]")
        return set(range(start, end + 1, step))

    value = int(range_part)
    if value < lowest or value > highest:
        raise ValueError(f"Value {value} out of bounds [{lowest}-{highest}]")
    return {value}


def cron_matches(expression: str, moment: datetime) -> bool:
    """Check whether a datetime matches a 5-field cron expression."""
    fields = expression.strip().split()
    if len(fields) != CRON_FIELD_COUNT:
        return False

    # Python weekday: Monday=0; cron: Sunday=0. Convert.
    cron_day_of_week = (moment.weekday() + 1) % 7
    checks = [moment.minute, moment.hour, moment.day, moment.month, cron_day_of_week]
    for index, field_text in enumerate(fields):
        lowest, highest = _FIELD_RANGES[index]
        if checks[index] not in parse_cron_field(field_text, lowest, highest):
            return False
    return True
