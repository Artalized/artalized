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

"""Access-level metadata for allowlist entries.

An allowlist entry's *access level* layers a write-permission semantic on top of
the per-project visibility allowlist: ``read-only`` participants may observe a
project but never author prompts to the agent thread, while ``read-write``
participants may author prompts when the workspace multi-user-write toggle is on
and the active auth mode permits it.

This module owns the canonical access values and the strict parse/validate logic
so every surface (the WebSocket handlers, the CLI builders, the store) shares one
source of truth — mirroring the ``auth_mode`` module's pattern.
"""

from enum import Enum


class AccessLevel(str, Enum):
    """The two access levels an allowlist entry may carry.

    Inheriting from ``str`` lets a member serialize directly to its wire value
    and compare equal to that literal, matching the existing ``AuthMode`` and
    ``ThreadType`` enums.
    """

    READ_ONLY = "read-only"
    READ_WRITE = "read-write"


# Access level assigned to entries created without an explicit level. New
# allowlist entries are read-only until an owner promotes them.
DEFAULT_ACCESS = AccessLevel.READ_ONLY


class AccessValueError(ValueError):
    """Raised when an access value is not a recognised access level."""


def parse_access(value: str) -> AccessLevel:
    """Parse a wire string into an ``AccessLevel``, failing on any other value."""
    try:
        return AccessLevel(value)
    except ValueError as exc:
        valid = ", ".join(level.value for level in AccessLevel)
        raise AccessValueError(f"Invalid access value {value!r}. Valid values: {valid}") from exc
