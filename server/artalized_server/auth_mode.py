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

"""AI-tool credential mode for the server (the *auth mode*).

The auth mode selects which credentials the underlying Anthropic AI tool uses:
``oauth-personal`` (an OAuth subscription such as Pro / Max / Team / Enterprise)
or ``api-key`` (an Anthropic API key). It is fixed once, at process startup, and
cannot be changed at runtime — a change requires editing the server configuration
and restarting the process.

This is distinct from the *client connection auth* (Google OAuth + session token)
handled in ``auth.py``; both operate simultaneously.

This module owns the canonical mode values and the strict parse/validate logic so
every configuration source (``server.json`` and the ``ARTALIZED_AUTH_MODE``
environment variable) shares one source of truth and one error message.
"""

from enum import Enum

# Environment variable that overrides the configured auth mode (highest precedence).
AUTH_MODE_ENV_VAR = "ARTALIZED_AUTH_MODE"


class AuthMode(str, Enum):
    """The two supported AI-tool credential modes.

    Inheriting from ``str`` lets the member serialize directly to its wire value
    (e.g. JSON in the ``server.info`` reply) and compare equal to that literal,
    matching the existing ``PipelineStatus`` / ``ThreadType`` enums.
    """

    OAUTH_PERSONAL = "oauth-personal"
    API_KEY = "api-key"


# The safe, no-additional-cost default applied when no mode is configured.
DEFAULT_AUTH_MODE = AuthMode.OAUTH_PERSONAL


class AuthModeError(ValueError):
    """Raised when a configured auth-mode value is not a recognised mode.

    A ``ValueError`` subclass so callers that already translate configuration
    ``ValueError``s into a process exit (Fail Fast at Startup) reject it without
    special-casing.
    """


def parse_auth_mode(value: str) -> AuthMode:
    """Parse a configured string into an ``AuthMode``, failing fast on any other value."""
    try:
        return AuthMode(value)
    except ValueError as exc:
        valid = ", ".join(mode.value for mode in AuthMode)
        raise AuthModeError(f"Invalid auth mode {value!r}. Valid values: {valid}") from exc
