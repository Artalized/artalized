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

"""Unit tests for registration-policy parsing and the default."""

import pytest

from artalized_server.registration_policy import (
    DEFAULT_REGISTRATION_POLICY,
    RegistrationPolicy,
    RegistrationPolicyError,
    parse_registration_policy,
)


class TestParseRegistrationPolicy:
    def test_parse_valid_modes(self) -> None:
        assert parse_registration_policy("owner-only") is RegistrationPolicy.OWNER_ONLY
        assert parse_registration_policy("allowlisted") is RegistrationPolicy.ALLOWLISTED
        assert parse_registration_policy("open") is RegistrationPolicy.OPEN

    def test_parse_invalid_raises_naming_offending_value_and_valid_values(self) -> None:
        with pytest.raises(RegistrationPolicyError) as exc:
            parse_registration_policy("everyone")
        message = str(exc.value)
        assert "everyone" in message
        assert "owner-only" in message
        assert "allowlisted" in message
        assert "open" in message

    def test_parse_empty_string_raises(self) -> None:
        with pytest.raises(RegistrationPolicyError):
            parse_registration_policy("")


class TestDefault:
    def test_default_is_owner_only(self) -> None:
        assert DEFAULT_REGISTRATION_POLICY is RegistrationPolicy.OWNER_ONLY
