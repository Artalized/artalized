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

"""Access policy for workspace / pipeline registration (the *registration policy*).

The registration policy selects who may call ``register_pipeline`` — the path
that accepts a caller-supplied workspace filesystem path and creates a pipeline
record for it. It is fixed once, at process startup, and cannot be changed at
runtime — a change requires editing the server configuration and restarting.

Three modes are supported:

* ``owner-only`` — only the workspace owner (localhost trust or a configured
  owner subject) may register. This is the default and reuses the same owner
  resolution that already gates allowlist and multi-user-write mutations.
* ``allowlisted`` — the owner plus any identity present in a dedicated
  server-level registration allowlist may register.
* ``open`` — any authenticated caller may register.

This module owns the canonical mode values and the strict parse/validate logic
so every configuration source shares one source of truth and one error message,
mirroring ``auth_mode.py``.
"""

from enum import Enum


class RegistrationPolicy(str, Enum):
    """The supported registration-access modes.

    Inheriting from ``str`` lets the member serialize directly to its wire value
    (e.g. JSON in the ``server.info`` reply) and compare equal to that literal,
    matching the existing ``AuthMode`` / ``PipelineStatus`` enums.
    """

    OWNER_ONLY = "owner-only"
    ALLOWLISTED = "allowlisted"
    OPEN = "open"


# The safe default applied when no policy is configured: only the workspace
# owner may register, matching today's owner gate on the other mutation paths.
DEFAULT_REGISTRATION_POLICY = RegistrationPolicy.OWNER_ONLY


class RegistrationPolicyError(ValueError):
    """Raised when a configured registration-policy value is not a recognised mode.

    A ``ValueError`` subclass so callers that already translate configuration
    ``ValueError``s into a process exit (Fail Fast at Startup) reject it without
    special-casing.
    """


def parse_registration_policy(value: str) -> RegistrationPolicy:
    """Parse a configured string into a ``RegistrationPolicy``, failing fast otherwise."""
    try:
        return RegistrationPolicy(value)
    except ValueError as exc:
        valid = ", ".join(mode.value for mode in RegistrationPolicy)
        raise RegistrationPolicyError(
            f"Invalid registration policy {value!r}. Valid values: {valid}"
        ) from exc
