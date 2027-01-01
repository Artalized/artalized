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

"""Turns the loopback connections of a test into connections from another computer."""

from artalized_server.api import WebSocketAPI
from artalized_server.auth import AllowedAccountsFilter


def treat_as_remote_accounts(api: WebSocketAPI, *emails: str) -> None:
    """Make every connection to *api* a remote one, where *emails* may sign in.

    With no owner configured these accounts are never the owner, so a test can check what
    the server refuses to a person it lets in but does not trust.
    """
    api._is_localhost_connection = lambda ws: False
    api._allowed_accounts = AllowedAccountsFilter(frozenset(emails))
