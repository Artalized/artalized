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

"""Unit coverage for the allowlist access-level parser and defaults."""

import pytest

from artalized_server.access import DEFAULT_ACCESS, AccessLevel, AccessValueError, parse_access


class TestParseAccess:
    def test_parses_read_only(self) -> None:
        assert parse_access("read-only") is AccessLevel.READ_ONLY

    def test_parses_read_write(self) -> None:
        assert parse_access("read-write") is AccessLevel.READ_WRITE

    def test_rejects_unknown_value(self) -> None:
        with pytest.raises(AccessValueError) as exc:
            parse_access("rw")
        assert "read-only" in str(exc.value)
        assert "read-write" in str(exc.value)


class TestDefaults:
    def test_default_is_read_only(self) -> None:
        assert DEFAULT_ACCESS is AccessLevel.READ_ONLY

    def test_member_serialises_to_wire_value(self) -> None:
        assert AccessLevel.READ_WRITE.value == "read-write"
        assert AccessLevel.READ_ONLY == "read-only"
