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

"""Unit coverage for the registration-access decision function."""

from artalized_server.registration_gate import is_registration_permitted
from artalized_server.registration_policy import RegistrationPolicy


class TestOpenPolicy:
    def test_any_caller_permitted(self) -> None:
        assert (
            is_registration_permitted(
                policy=RegistrationPolicy.OPEN,
                is_owner=False,
                caller_email=None,
                registration_allowlist=None,
            )
            is True
        )


class TestOwnerOnlyPolicy:
    def test_owner_permitted(self) -> None:
        assert (
            is_registration_permitted(
                policy=RegistrationPolicy.OWNER_ONLY,
                is_owner=True,
                caller_email=None,
                registration_allowlist=None,
            )
            is True
        )

    def test_non_owner_rejected(self) -> None:
        assert (
            is_registration_permitted(
                policy=RegistrationPolicy.OWNER_ONLY,
                is_owner=False,
                caller_email="dev@example.com",
                registration_allowlist=frozenset({"dev@example.com"}),
            )
            is False
        )


class TestAllowlistedPolicy:
    def test_owner_always_permitted_even_when_absent_from_allowlist(self) -> None:
        # The owner is a baseline permit across every mode so a tightened policy
        # can never lock the localhost owner out of registration.
        assert (
            is_registration_permitted(
                policy=RegistrationPolicy.ALLOWLISTED,
                is_owner=True,
                caller_email="owner@example.com",
                registration_allowlist=frozenset({"someone-else@example.com"}),
            )
            is True
        )

    def test_listed_non_owner_permitted(self) -> None:
        assert (
            is_registration_permitted(
                policy=RegistrationPolicy.ALLOWLISTED,
                is_owner=False,
                caller_email="dev@example.com",
                registration_allowlist=frozenset({"dev@example.com"}),
            )
            is True
        )

    def test_unlisted_non_owner_rejected(self) -> None:
        assert (
            is_registration_permitted(
                policy=RegistrationPolicy.ALLOWLISTED,
                is_owner=False,
                caller_email="intruder@example.com",
                registration_allowlist=frozenset({"dev@example.com"}),
            )
            is False
        )

    def test_non_owner_without_email_rejected(self) -> None:
        assert (
            is_registration_permitted(
                policy=RegistrationPolicy.ALLOWLISTED,
                is_owner=False,
                caller_email=None,
                registration_allowlist=frozenset({"dev@example.com"}),
            )
            is False
        )

    def test_non_owner_rejected_when_allowlist_unset(self) -> None:
        assert (
            is_registration_permitted(
                policy=RegistrationPolicy.ALLOWLISTED,
                is_owner=False,
                caller_email="dev@example.com",
                registration_allowlist=None,
            )
            is False
        )
