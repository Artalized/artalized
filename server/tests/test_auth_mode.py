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

"""Unit tests for auth-mode parsing and startup precedence."""

import pytest

from artalized_server.__main__ import _resolve_auth_mode
from artalized_server.auth_mode import (
    DEFAULT_AUTH_MODE,
    AuthMode,
    AuthModeError,
    parse_auth_mode,
)
from artalized_server.server_config import ServerConfig


class TestParseAuthMode:
    def test_parse_valid_modes(self):
        assert parse_auth_mode("oauth-personal") is AuthMode.OAUTH_PERSONAL
        assert parse_auth_mode("api-key") is AuthMode.API_KEY

    def test_parse_invalid_raises_naming_valid_values(self):
        with pytest.raises(AuthModeError) as exc:
            parse_auth_mode("personal")
        message = str(exc.value)
        assert "oauth-personal" in message
        assert "api-key" in message

    def test_parse_empty_string_raises(self):
        with pytest.raises(AuthModeError):
            parse_auth_mode("")

    def test_default_is_oauth_personal(self):
        assert DEFAULT_AUTH_MODE is AuthMode.OAUTH_PERSONAL


class TestResolveAuthModePrecedence:
    def test_env_overrides_config(self):
        config = ServerConfig(auth_mode=AuthMode.OAUTH_PERSONAL)
        assert _resolve_auth_mode("api-key", config) is AuthMode.API_KEY

    def test_config_used_when_no_env(self):
        config = ServerConfig(auth_mode=AuthMode.API_KEY)
        assert _resolve_auth_mode(None, config) is AuthMode.API_KEY

    def test_default_when_neither_set(self):
        assert _resolve_auth_mode(None, ServerConfig()) is DEFAULT_AUTH_MODE

    def test_invalid_env_raises(self):
        with pytest.raises(AuthModeError):
            _resolve_auth_mode("bogus", ServerConfig())
