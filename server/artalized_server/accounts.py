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

"""Who may sign in to this server, and who is signed in or connected now.

Three sources decide about an account, in this order: the owner always may sign in; the
decision that the owner took with ``artalized people add`` or ``remove``, which is stored in
the database and takes effect at once; the ``allowed_accounts`` list the server started with.
"""

from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import timedelta
from enum import Enum


class AccountAccess(str, Enum):
    """What the owner decided about an account."""

    ALLOWED = "allowed"
    REMOVED = "removed"


# A stranger can fill neither the database nor the owner's list.
MAX_WAITING_REQUESTS = 50
REQUEST_LIFETIME = timedelta(days=30)

# Why the server closes a connection, for a client that shows it to the person.
CLOSE_ACCOUNT_REMOVED = 4001
CLOSE_ACCOUNT_SIGNED_OUT = 4002


@dataclass(frozen=True)
class AccountRequest:
    """An account that Google confirmed, that may not sign in, and that tried to."""

    email: str
    first_requested_at: str
    last_requested_at: str
    attempts: int


OWNER_ACCESS = "owner"
# Not on any list: a program on this computer, or an account that signed in from here.
LOCAL_ACCESS = "this computer"
_ACCESS_ORDER = (
    OWNER_ACCESS,
    AccountAccess.ALLOWED.value,
    LOCAL_ACCESS,
    AccountAccess.REMOVED.value,
)


@dataclass(frozen=True)
class AccountSignIns:
    """The saved sign-ins of one account that have not expired."""

    user_sub: str
    email: str | None
    count: int
    last_signed_in_at: str


@dataclass(frozen=True)
class AccountConnection:
    """One open, signed-in connection."""

    user_sub: str
    email: str | None
    connected_at: str
    is_remote: bool


@dataclass
class AccountRow:
    """What ``accounts_list`` reports about one account."""

    email: str | None
    subject: str | None
    access: str
    in_server_config: bool = False
    sign_ins: int = 0
    last_signed_in_at: str | None = None
    connections: int = 0
    remote_connections: int = 0
    connected_since: str | None = None


def normalized_email(email: str) -> str:
    """Return *email* in the one spelling that accounts are compared in."""
    return email.strip().lower()


def list_accounts(
    *,
    owner_subject: str | None,
    owner_email: str | None,
    configured: Iterable[str],
    decisions: dict[str, AccountAccess],
    sign_ins: Iterable[AccountSignIns],
    connections: Iterable[AccountConnection],
) -> list[dict]:
    """Return one entry per account that may sign in, is signed in or was removed."""
    configured_emails = {normalized_email(email) for email in configured}
    rows: dict[str | None, AccountRow] = {}

    def row_for(
        subject: str | None, email: str | None, *, is_configured_owner: bool = False
    ) -> AccountRow:
        address = normalized_email(email) if email else None
        # Without an address it is a program that got in as the owner on this computer. It has
        # a row of its own, so that the owner's row tells about the owner's devices.
        is_owner = is_configured_owner or (
            address is not None and owner_subject is not None and subject == owner_subject
        )
        key = OWNER_ACCESS if is_owner else address
        row = rows.get(key)
        if row is None:
            access = OWNER_ACCESS if is_owner else _access_of(address, configured_emails, decisions)
            row = AccountRow(address, None, access, address in configured_emails)
            rows[key] = row
        row.email = row.email or address
        if is_owner or address is not None:
            row.subject = row.subject or subject
        return row

    if owner_subject is not None:
        row_for(owner_subject, owner_email, is_configured_owner=True)
    for email in configured_emails | decisions.keys():
        row_for(None, email)
    for sign_in in sign_ins:
        row = row_for(sign_in.user_sub, sign_in.email)
        row.sign_ins += sign_in.count
        row.last_signed_in_at = max(row.last_signed_in_at or "", sign_in.last_signed_in_at)
    for connection in connections:
        row = row_for(connection.user_sub, connection.email)
        row.connections += 1
        row.remote_connections += connection.is_remote
        row.connected_since = min(
            row.connected_since or connection.connected_at, connection.connected_at
        )
    # The owner is on no list, but someone can have put their address on one.
    owner = rows.get(OWNER_ACCESS)
    if owner is not None and owner.email is not None:
        rows.pop(owner.email, None)
    ordered = sorted(
        rows.values(), key=lambda row: (_ACCESS_ORDER.index(row.access), row.email or "")
    )
    return [asdict(row) for row in ordered]


def _access_of(email: str | None, configured: set[str], decisions: dict[str, AccountAccess]) -> str:
    decision = decisions.get(email) if email is not None else None
    if decision is not None:
        access = decision.value
    elif email in configured:
        access = AccountAccess.ALLOWED.value
    else:
        access = LOCAL_ACCESS
    return access
