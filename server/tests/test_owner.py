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

"""Unit coverage for the workspace owner-identification decision function."""

from artalized_server.owner import is_loopback_host, is_owner_caller


class TestIsLoopbackHost:
    def test_ipv4_loopback(self) -> None:
        assert is_loopback_host("127.0.0.1") is True

    def test_ipv6_loopback(self) -> None:
        assert is_loopback_host("::1") is True

    def test_localhost_name(self) -> None:
        assert is_loopback_host("localhost") is True

    def test_ipv6_mapped_ipv4_loopback(self) -> None:
        assert is_loopback_host("::ffff:127.0.0.1") is True

    def test_routable_address_is_not_loopback(self) -> None:
        assert is_loopback_host("10.0.0.5") is False

    def test_none_is_not_loopback(self) -> None:
        assert is_loopback_host(None) is False


class TestIsOwnerCaller:
    def test_localhost_is_always_owner(self) -> None:
        assert is_owner_caller(is_localhost=True, session_user_sub=None, owner_subject=None) is True

    def test_localhost_owner_even_without_subject_match(self) -> None:
        assert (
            is_owner_caller(
                is_localhost=True,
                session_user_sub="someone-else",
                owner_subject="owner-sub",
            )
            is True
        )

    def test_remote_matching_subject_is_owner(self) -> None:
        assert (
            is_owner_caller(
                is_localhost=False,
                session_user_sub="owner-sub",
                owner_subject="owner-sub",
            )
            is True
        )

    def test_remote_mismatched_subject_is_not_owner(self) -> None:
        assert (
            is_owner_caller(
                is_localhost=False,
                session_user_sub="intruder-sub",
                owner_subject="owner-sub",
            )
            is False
        )

    def test_remote_without_configured_subject_is_not_owner(self) -> None:
        assert (
            is_owner_caller(
                is_localhost=False,
                session_user_sub="any-sub",
                owner_subject=None,
            )
            is False
        )

    def test_remote_without_session_is_not_owner(self) -> None:
        assert (
            is_owner_caller(
                is_localhost=False,
                session_user_sub=None,
                owner_subject="owner-sub",
            )
            is False
        )
